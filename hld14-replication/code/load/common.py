"""Shared by HLD14's drivers: connections, booking slots that never overlap, and a background write load."""
import json
import os
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path

import psycopg

BASE = datetime(2030, 1, 1)
ROOMS = 98  # room-001 … room-098 (HLD04's office)


def connect(host: str, **kw) -> psycopg.Connection:
    return psycopg.connect(host=host, dbname="booking", user="postgres", password=os.environ["PASSWORD"],
                           autocommit=True, **kw)


def slot(lane: int, k: int) -> tuple[str, str, str]:
    """The k-th booking slot of a lane: a room and an hour no other (lane, k) ever gets, so bookings never clash."""
    n = lane * 10_000_000 + k
    start = BASE + timedelta(hours=n // ROOMS)
    return f"room-{1 + n % ROOMS:03d}", start.isoformat(timespec="minutes"), (start + timedelta(hours=1)).isoformat(
        timespec="minutes")


# Many bookings in one statement: rows k_from … k_to of a lane, the same rooms and hours slot() gives ("%%" is a
# plain % sign: psycopg reads % as the start of a parameter)
BATCH = """
INSERT INTO bookings (room_name, during, booked_by)
SELECT 'room-' || lpad((1 + n %% 98)::text, 3, '0'),
       tsrange(%(base)s::timestamp + make_interval(hours => (n / 98)::int),
               %(base)s::timestamp + make_interval(hours => (n / 98)::int + 1)),
       'load'
FROM generate_series(%(lane)s::bigint * 10000000 + %(k_from)s, %(lane)s::bigint * 10000000 + %(k_to)s) AS n
"""


class WriteLoad:
    """`writers` threads making bookings on the primary as fast as it takes them, `batch` per transaction: the busy
    office's write traffic (and its write-ahead log, which every replica has to replay)."""

    def __init__(self, writers: int, batch: int, lane: int) -> None:
        self.writers, self.batch, self.lane = writers, batch, lane
        self.stop = threading.Event()
        self.rows = 0
        self.txns = 0
        self.lock = threading.Lock()
        self.threads = [threading.Thread(target=self.run, args=(i,), daemon=True) for i in range(writers)]

    def run(self, i: int) -> None:
        db = connect("primary")
        k = 0
        lane = self.lane * 100 + i
        while not self.stop.is_set():
            db.execute(BATCH, {"base": BASE, "lane": lane, "k_from": k, "k_to": k + self.batch - 1})
            k += self.batch
            with self.lock:
                self.rows += self.batch
                self.txns += 1

    def __enter__(self):
        for t in self.threads:
            t.start()
        return self

    def __exit__(self, *exc) -> None:
        self.stop.set()
        for t in self.threads:
            t.join()
        if self.writers and not self.rows and exc[0] is None:   # a writer that fails dies quietly in its thread
            raise RuntimeError("the write load wrote nothing: see the writers' errors above")


def wal_lsn(db: psycopg.Connection) -> int:
    """Where the primary's log is now, in bytes from its start."""
    return int(db.execute("SELECT pg_current_wal_lsn() - '0/0'").fetchone()[0])


def save(name: str, data: dict) -> None:
    path = Path("/runs") / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, separators=(",", ":"), default=plain) + "\n", encoding="utf-8")


def plain(x):
    """Postgres answers byte gaps and extract(epoch …) as numeric (Python Decimal): save them as plain numbers."""
    return int(x) if x == int(x) else float(x)


def pct(values: list[float], p: float) -> float | None:
    """The p-th percentile by nearest rank."""
    if not values:
        return None
    v = sorted(values)
    return v[max(0, min(len(v) - 1, -(-len(v) * p // 100) - 1))]


def now() -> float:
    return time.time()
