"""HLD14: where each query goes. Every write goes to the primary (the leader). Reads go where READS says:

    primary   every read on the primary (before we add replicas)
    replicas  the next replica in turn (round robin): spreads the reads, but a replica can be behind
    sticky    read-your-writes, by time: for STICKY_MS after your own write, your reads go to the primary
    lsn       read-your-writes, by position in the log: a replica, once it has replayed your write (it waits up to
              WAIT_MS for that, then reads from the primary)
    pinned    monotonic reads: each person always reads from the same replica, so what they see never goes back
"""
import itertools
import os
import queue
import threading
import time
import zlib
from contextlib import contextmanager

import psycopg

READS = os.environ.get("READS", "primary")
STICKY_MS = float(os.environ.get("STICKY_MS", "1000"))
WAIT_MS = float(os.environ.get("WAIT_MS", "1000"))
WRITE_COMMIT = os.environ.get("WRITE_COMMIT", "on")  # synchronous_commit for the writes (see PostgreSQL's docs)


class Node:
    """One Postgres server and a few open connections to it (a request waits for a free one)."""

    def __init__(self, name: str, size: int, commit: str = "on") -> None:
        self.name = name
        self.free: queue.Queue = queue.Queue()
        for _ in range(size):
            conn = psycopg.connect(host=name, dbname="booking", user="postgres", password=os.environ["PASSWORD"],
                                   autocommit=True)
            if commit != "on":
                conn.execute(f"SET synchronous_commit = {commit}")
            self.free.put(conn)

    @contextmanager
    def conn(self):
        c = self.free.get()
        try:
            yield c
        finally:
            self.free.put(c)

    def one(self, sql: str, args=()):
        with self.conn() as c:
            return c.execute(sql, args).fetchone()


POOL = int(os.environ.get("POOL", "4"))
PRIMARY = Node("primary", POOL, WRITE_COMMIT)
REPLICAS = [Node(n, POOL) for n in os.environ.get("REPLICAS", "").split(",") if n] if READS != "primary" else []
turn = itertools.cycle(REPLICAS)
turn_lock = threading.Lock()
waits: list[tuple[float, int, str]] = []   # lsn mode: (ms waited, checks, where the read went)


def any_replica() -> Node:
    """No guarantees: the next replica in turn."""
    with turn_lock:
        return next(turn)


def sticky(wrote_ms: float | None) -> Node:
    """Read your writes, by time: just after your write, read where you wrote."""
    if wrote_ms is not None and time.time() * 1000 - wrote_ms < STICKY_MS:
        return PRIMARY
    return any_replica()


def caught_up(lsn: str | None) -> Node:
    """Read your writes, by position: a replica that has replayed your write."""
    node = any_replica()
    if lsn is None:
        return node
    start, checks = time.monotonic(), 0
    while True:
        checks += 1
        if node.one("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (lsn,))[0]:
            break
        if time.monotonic() - start > WAIT_MS / 1000:
            node = PRIMARY  # still behind: read from the primary
            break
        time.sleep(0.001)
    waits.append(((time.monotonic() - start) * 1000, checks, node.name))
    return node


def pinned(person: str) -> Node:
    """Monotonic reads: a person always reads from the same replica."""
    return REPLICAS[zlib.crc32(person.encode()) % len(REPLICAS)]


def for_read(person: str | None = None, wrote_lsn: str | None = None,
             wrote_ms: float | None = None) -> Node:
    if READS == "primary" or not REPLICAS:
        return PRIMARY
    if READS == "sticky":
        return sticky(wrote_ms)
    if READS == "lsn":
        return caught_up(wrote_lsn)
    if READS == "pinned" and person:
        return pinned(person)
    return any_replica()
