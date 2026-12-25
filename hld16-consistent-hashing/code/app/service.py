"""HLD16: the booking service's day view, cached on a tier of Redis nodes. The app itself decides which node holds
each answer (client-side routing, as memcached clients and nginx's `hash` do): ROUTING=mod (hash % N) or ROUTING=ring
(a consistent-hash ring, VNODES points per node). See ring.py.

    GET  /day?date=2026-11-02&people=4   which rooms are free in each hour of that day (HLD04's query), cached
    POST /nodes  {"nodes": [...]}        the cache tier's new member list (an operator adds a node)
    POST /warm                           fill the cache: every answer stored on the node(s) the routing picks now
    POST /reset                          forget the counts and the log (the start of a measured run)
    GET  /stats                          counts, the routing, the live nodes, and what happened when (events)
    GET  /log                            every request since the last reset: when, which node, hit / miss / error
    GET  /placement?key=day:…            the node(s) the routing picks for one key, right now

REPLICAS=3 stores every answer on the next 3 distinct nodes clockwise, and reads try them in that order.
A watcher pings every member every 0.25 s; a node that doesn't answer is dropped from the routing (it died), the
way client libraries eject a dead server. Postgres: a pool of 10 connections. Python 3.14, psycopg, redis-py.
"""
import json
import os
import queue
import socket
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import psycopg
import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

import ring
import server  # HLD01's service as it is (its Handler: JSON replies, quiet logs)

ROUTING = os.environ.get("ROUTING", "ring")
VNODES = int(os.environ.get("VNODES", "100"))
REPLICAS = int(os.environ.get("REPLICAS", "1"))
TTL = int(os.environ.get("TTL", "3600"))                 # an answer is kept an hour: nothing expires during a run
MEMBERS = os.environ.get("NODES", "cache-1,cache-2,cache-3,cache-4").split(",")
SNAPSHOT = Path(os.environ.get("SNAPSHOT", "/snap/answers.json"))

# Which answers exist: the day view for each day of the next eight months, for groups of 1 to 10 people.
DAYS = [str(date(2026, 11, 2) + timedelta(d)) for d in range(240)]
PEOPLE = list(range(1, 11))
KEYS = [f"day:{d}:{p}" for d in DAYS for p in PEOPLE]   # 2,400 different answers

DAY = """
WITH hours AS (
    SELECT %(date)s::timestamp + make_interval(hours => hour) AS start
    FROM generate_series(9, 16) AS hour
)
SELECT to_char(h.start, 'HH24:MI'), array_agg(r.name ORDER BY r.name)
FROM hours AS h CROSS JOIN rooms AS r
WHERE r.capacity >= %(people)s
  AND NOT EXISTS (SELECT 1 FROM bookings AS b
                  WHERE b.room_name = r.name AND b.during && tsrange(h.start, h.start + interval '1 hour'))
GROUP BY h.start
ORDER BY h.start
"""  # HLD04's day view, as it was


class Pool:
    """A few open Postgres connections shared by every request; a request waits for a free one."""

    def __init__(self, url: str, size: int) -> None:
        self.free: queue.Queue = queue.Queue()
        for _ in range(size):
            self.free.put(psycopg.connect(url, autocommit=True))

    def day_view(self, day: str, people: int) -> bytes:
        conn = self.free.get()
        try:
            rows = conn.execute(DAY, {"date": day, "people": people}).fetchall()
        finally:
            self.free.put(conn)
        return json.dumps({hour: rooms for hour, rooms in rows}).encode()


def address(node: str) -> str:
    """A node's IP address, looked up once at start (a cache tier's server list is usually addresses). By name, every
    new connection to a dead node would first wait for the name lookup to fail, which the timeouts below don't cover:
    in our first try, 16 s per request (sources.md)."""
    for _ in range(40):
        try:
            return socket.gethostbyname(node)
        except OSError:
            time.sleep(0.25)
    raise SystemExit(f"can't find {node}")


def client(node: str) -> redis.Redis:
    """One Redis node. Short timeouts and no retries: a dead node must cost a request milliseconds, not seconds."""
    return redis.Redis(host=address(node), port=6379, socket_timeout=0.25, socket_connect_timeout=0.25,
                       retry=Retry(NoBackoff(), 0), max_connections=1000)


pool = Pool(os.environ["DATABASE_URL"], int(os.environ.get("DB_POOL", "10")))
clients = {n: client(n) for n in ["cache-1", "cache-2", "cache-3", "cache-4", "cache-5"]}
state_lock = threading.Lock()
members = list(MEMBERS)                     # the configured cache tier
alive = set(members)                        # the ones that answer the watcher's pings
router = ring.router(ROUTING, members, VNODES)
stats: Counter[str] = Counter()
LOG: list[tuple] = []                       # (start, key, node, outcome, route µs, cache ms, db ms), one per request
EVENTS: list[tuple[float, str]] = []        # (time, what happened)


def reroute(why: str) -> None:
    """Build the routing again from the members that are alive (in their configured order)."""
    global router
    live = [n for n in members if n in alive]
    router = ring.router(ROUTING, live, VNODES)   # one assignment: a request sees the old routing or the new one
    EVENTS.append((time.time(), f"{why}: {','.join(live)}"))


def watch() -> None:
    """Ping every member every 0.25 s. One that doesn't answer is dropped from the routing; one that comes back
    is added again."""
    while True:
        for n in list(members):
            try:
                ok = clients[n].ping()
            except redis.RedisError:
                ok = False
            with state_lock:
                if ok != (n in alive):
                    (alive.add if ok else alive.discard)(n)
                    reroute(f"{'back' if ok else 'dropped'} {n}")
        time.sleep(0.25)


def day_view(day: str, people: int) -> bytes:
    key = f"day:{day}:{people}"
    t0 = time.perf_counter()
    r = router                                           # this request's routing (it may change any moment)
    nodes = r.nodes_for(key, REPLICAS) if REPLICAS > 1 else [r.node_for(key)]
    t1 = time.perf_counter()
    outcome, value, node = "miss", None, nodes[0]
    for n in nodes:                                      # with replicas: the first node that answers
        try:
            value = clients[n].get(key)
            node = n
            break
        except redis.RedisError:
            outcome = "error"                            # that node is down: try the next copy, or the database
    t2 = time.perf_counter()
    db_ms = 0.0
    if value is not None:
        outcome = "hit" if outcome == "miss" else "hit after error"
    else:
        value = pool.day_view(day, people)               # a miss: ask Postgres, then store the answer
        db_ms = (time.perf_counter() - t2) * 1000
        for n in nodes:
            try:
                clients[n].set(key, value, ex=TTL)
            except redis.RedisError:
                pass
    with state_lock:
        stats[outcome] += 1
    LOG.append((time.time() - (time.perf_counter() - t0), key, node, outcome,
                round((t1 - t0) * 1e6, 1), round((t2 - t1) * 1000, 3), round(db_ms, 3)))
    return value


def warm() -> dict:
    """Store every answer on the node(s) the routing picks now. The answers are computed once (ten at a time, as fast
    as Postgres goes: that's its flat-out speed), saved to SNAPSHOT, and reused by the next runs."""
    out: dict = {"keys": len(KEYS)}
    if SNAPSHOT.exists():
        answers = json.loads(SNAPSHOT.read_text())
    else:
        t0 = time.time()
        with ThreadPoolExecutor(10) as ex:
            values = list(ex.map(lambda k: pool.day_view(k.split(":")[1], int(k.split(":")[2])), KEYS))
        answers = {k: v.decode() for k, v in zip(KEYS, values)}
        out["computeS"] = round(time.time() - t0, 3)
        SNAPSHOT.write_text(json.dumps(answers))
    r = router
    pipes = {n: clients[n].pipeline(transaction=False) for n in members}
    for k, v in answers.items():
        for n in (r.nodes_for(k, REPLICAS) if REPLICAS > 1 else [r.node_for(k)]):
            pipes[n].set(k, v, ex=TTL)
    for p in pipes.values():
        p.execute()
    out["bytes"] = sum(len(v) for v in answers.values())
    return out


class Handler(server.Handler):
    def do_GET(self) -> None:
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/day":
            data = day_view(q["date"], int(q.get("people", "1")))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            return self.wfile.write(data)
        if url.path == "/stats":
            return self.reply(200, {"routing": ROUTING, "vnodes": VNODES, "replicas": REPLICAS, "members": members,
                                    "alive": sorted(alive), "counts": dict(stats),
                                    "events": [[round(t, 4), w] for t, w in EVENTS]})
        if url.path == "/log":
            return self.reply(200, {"log": LOG})
        if url.path == "/placement":
            r, k = router, q["key"]
            return self.reply(200, {"key": k, "hash": ring.h(k), "at": ring.h(k) / ring.SPACE,
                                    "nodes": r.nodes_for(k, REPLICAS) if REPLICAS > 1 else [r.node_for(k)]})
        super().do_GET()

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
        if self.path == "/nodes":
            with state_lock:
                members[:] = body["nodes"]
                alive.update(body["nodes"])
                reroute("members")
            return self.reply(200, {"members": members})
        if self.path == "/warm":
            return self.reply(200, warm())
        if self.path == "/reset":
            stats.clear()
            LOG.clear()
            EVENTS.clear()
            return self.reply(200, {"ok": True})
        super().do_POST()


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 1024


if __name__ == "__main__":
    threading.Thread(target=watch, daemon=True).start()
    print(f"{server.NAME}: HLD16 day view on :8000, ROUTING={ROUTING} VNODES={VNODES} REPLICAS={REPLICAS} "
          f"NODES={','.join(MEMBERS)}", flush=True)
    Server(("", 8000), Handler).serve_forever()
