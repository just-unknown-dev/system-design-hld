"""HLD08: HLD04's day view and the rooms' prices, with a Redis cache in front of Postgres.

    GET  /day?date=2026-11-09&people=4   which of the office's rooms are free in each hour of one day (one Postgres query)
    GET  /week?start=2026-11-09&people=4 the same for five days from `start` (one query, about five times the work)
    POST /warm                           a cache warmer: every working day of November 2026, stored all at once
    GET  /price?room=room-001            a room's price an hour, and its version (how many times it has changed)
    POST /price  {"room": "room-001", "cents": 1500}   an admin changes a price
    GET  /stats                          hits, misses, waits... and how many database queries ran
    GET  /queries                        every day-view query: when it was asked for, started, ended, and its key
    GET  /events                         with EVENTS=1: every price read from Postgres, fill, save and delete

How the day view is read (READ, see patterns.py):
    none   Postgres alone, no cache         aside  cache-aside
    lock   cache-aside + single flight      stale  serve the old answer while one request rebuilds it
    early  probabilistic early refresh
    TTL=60 seconds an answer is kept; JITTER=0.2 spreads each TTL by ± 20 %; LOCAL_TTL=1 also keeps a copy in this
    process's memory for 1 s (for a hot key)
How a price change reaches the cache (WRITE): ttl (it doesn't: wait for PRICE_TTL), delete, write-through, lease
"""
import json
import os
import queue
import random
import threading
import time
from collections import Counter
from datetime import date, timedelta
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import psycopg
import redis

import patterns
import server  # HLD01's service as it is (its Handler: JSON replies, quiet logs)

READ = os.environ.get("READ", "aside")
TTL = float(os.environ.get("TTL", "60"))
JITTER = float(os.environ.get("JITTER", "0"))
LOCAL_TTL = float(os.environ.get("LOCAL_TTL", "0"))
WRITE = os.environ.get("WRITE", "ttl")
PRICE_TTL = float(os.environ.get("PRICE_TTL", "60"))
EVENTS = os.environ.get("EVENTS") == "1"
random.seed(8)  # the TTL jitter and the early-refresh dice (threads still take turns in their own order)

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
WEEK = """
WITH hours AS (
    SELECT d + make_interval(hours => hour) AS start
    FROM generate_series(%(start)s::timestamp, %(start)s::timestamp + interval '4 days', interval '1 day') AS d,
         generate_series(9, 16) AS hour
)
SELECT to_char(h.start, 'YYYY-MM-DD HH24:MI'), array_agg(r.name ORDER BY r.name)
FROM hours AS h CROSS JOIN rooms AS r
WHERE r.capacity >= %(people)s
  AND NOT EXISTS (SELECT 1 FROM bookings AS b
                  WHERE b.room_name = r.name AND b.during && tsrange(h.start, h.start + interval '1 hour'))
GROUP BY h.start
ORDER BY h.start
"""  # the day view for five days at once (Monday to Friday from `start`)
PRICE = "SELECT cents, version FROM prices WHERE room_name = %s"
SET_PRICE = "UPDATE prices SET cents = %s, version = version + 1 WHERE room_name = %s RETURNING version"


class Stats:
    def __init__(self) -> None:
        self.counts: Counter[str] = Counter()
        self.lock = threading.Lock()

    def add(self, what: str, n: int = 1) -> None:
        with self.lock:
            self.counts[what] += n


class Pool:
    """A few open Postgres connections shared by every request; a request waits for a free one."""

    def __init__(self, url: str, size: int) -> None:
        self.free: queue.Queue = queue.Queue()
        for _ in range(size):
            self.free.put(psycopg.connect(url, autocommit=True))

    def run(self, sql: str, args, key: str):
        asked = time.time()
        conn = self.free.get()
        try:
            start = timing.start = time.time()  # the query starts now (and with it, the snapshot it reads)
            rows = conn.execute(sql, args).fetchall()
            if key.startswith(("day:", "week:")):
                QUERIES.append((asked, start, time.time(), key))  # list.append is safe across threads
            stats.add("db " + key.split(":")[0])
            return rows
        finally:
            self.free.put(conn)


stats = Stats()
QUERIES: list[tuple[float, float, float, str]] = []
EVENT_LOG: list[tuple[float, int, str, str, int, int | None]] = []
timing = threading.local()  # when this thread's last query started
pool = Pool(os.environ["DATABASE_URL"], int(os.environ.get("DB_POOL", "10")))
cache = redis.Redis.from_url(os.environ["REDIS_URL"])
local: dict[str, tuple[float, object]] = {}  # LOCAL_TTL: this process's own copy of hot answers
READERS = {"aside": patterns.cache_aside, "lock": patterns.single_flight, "stale": patterns.serve_stale,
           "early": patterns.early_refresh}


def event(what: str, room: str, version: int, at: float | None = None, seq: int | None = None) -> None:
    """EVENTS=1: log a price event (time, thread, what, room, version, and for cache writes Redis's own order)."""
    if EVENTS:
        EVENT_LOG.append((at or time.time(), threading.get_ident(), what, room, version, seq))


writing = threading.local()  # set while a thread is saving a price (the admin), so its own cache write isn't a "fill"


def read(key: str, load) -> dict:
    """One cached answer, read the way READ says (and LOCAL_TTL: a copy in this process's memory first)."""
    if READ == "none":
        return load()
    if LOCAL_TTL:
        copy = local.get(key)
        if copy and copy[0] > time.monotonic():
            stats.add("local hit")
            return copy[1]
    value = READERS[READ](cache, key, load, patterns.jittered(TTL, JITTER), stats)
    if LOCAL_TTL:
        local[key] = (time.monotonic() + LOCAL_TTL, value)
    return value


def day_view(day: str, people: int) -> dict:
    key = f"day:{day}:{people}"
    return read(key, lambda: {hour: rooms for hour, rooms in pool.run(DAY, {"date": day, "people": people}, key)})


def week_view(start: str, people: int) -> dict:
    key = f"week:{start}:{people}"
    return read(key, lambda: {hour: rooms for hour, rooms in pool.run(WEEK, {"start": start, "people": people}, key)})


def warm(people: int = 4) -> int:
    """A cache warmer, as a deploy might run one: build the 20 weekdays of November 2026 that the day view is asked
    for (2 to 27 November), then store them all at the same moment, each with the TTL (± JITTER). They'll all expire
    together too, unless JITTER spreads them."""
    days = [d for d in (date(2026, 11, 2) + timedelta(n) for n in range(26)) if d.weekday() < 5]
    answers = {}
    for d in days:
        key = f"day:{d}:{people}"
        answers[key] = {hour: rooms for hour, rooms in pool.run(DAY, {"date": str(d), "people": people}, key)}
    with cache.pipeline(transaction=False) as p:
        for key, value in answers.items():
            p.set(key, json.dumps(value), px=int(patterns.jittered(TTL, JITTER) * 1000))
        p.execute()
    return len(answers)


def get_price(room: str) -> dict:
    key = f"price:{room}"

    def load() -> dict:
        cents, version = pool.run(PRICE, (room,), key)[0]
        event("read", room, version, at=timing.start)  # the time the query started: what it read was true then
        return {"room": room, "cents": cents, "version": version}

    if WRITE == "lease":
        value = patterns.fill_with_lease(cache, key, load, PRICE_TTL, stats)
    else:
        value = patterns.cache_aside(cache, key, load, PRICE_TTL, stats)
    return value


def set_price(room: str, cents: int) -> dict:
    key = f"price:{room}"
    version = pool.run(SET_PRICE, (cents, room), key)[0][0]  # committed (autocommit) when this returns
    event("saved", room, version)
    value = {"room": room, "cents": cents, "version": version}
    writing.now = True
    if WRITE == "delete":
        patterns.invalidate(cache, key)
    elif WRITE == "write-through":
        patterns.write_through(cache, key, value, PRICE_TTL)
    elif WRITE == "lease":
        patterns.invalidate_lease(cache, key)
    writing.now = False
    if WRITE != "ttl":
        event("wrote" if WRITE == "write-through" else "deleted", room, version, seq=getattr(writing, "seq", None))
    return value


class Recorder:
    """Wraps the Redis client for EVENTS=1 (the race test only). Every write to a price key goes to Redis in one
    MULTI/EXEC transaction with an INCR of a counter, so each write comes back with its place in the order Redis itself
    applied them (seq). A reader's fill that Redis applied after the writer's delete of a newer price is a stale set:
    no clock guesses. The patterns in patterns.py don't change; only this wrapper adds the counter."""

    def __init__(self, inner) -> None:
        self.inner = inner

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def _in_order(self, add):
        """Run `add(pipe)`'s commands and INCR events:seq as one transaction: (their results, the seq)."""
        pipe = self.inner.pipeline(transaction=True)
        add(pipe)
        pipe.incr("events:seq")
        *results, seq = pipe.execute()
        return results, seq

    def set(self, key, value, **kw):
        if not key.startswith("price:"):
            return self.inner.set(key, value, **kw)
        (result,), seq = self._in_order(lambda p: p.set(key, value, **kw))
        if getattr(writing, "now", False):
            writing.seq = seq                                   # the writer's write-through
        else:
            v = json.loads(value)
            event("stored", v["room"], v["version"], seq=seq)  # a reader's fill
        return result

    def delete(self, *keys):
        if not any(k.startswith("price:") for k in keys):
            return self.inner.delete(*keys)
        (result,), writing.seq = self._in_order(lambda p: p.delete(*keys))
        return result

    def pipeline(self, transaction=True):
        return OrderedPipeline(self.inner.pipeline(transaction=transaction))

    def eval(self, script, n, *args):  # Redis EVAL: a Lua script that runs inside Redis, all at once
        if not (args and str(args[0]).startswith("price:")):
            return self.inner.eval(script, n, *args)
        (result,), seq = self._in_order(lambda p: p.eval(script, n, *args))
        v = json.loads(args[2])
        event("stored" if result else "refused", v["room"], v["version"], seq=seq)
        return result


class OrderedPipeline:
    """The writer's lease delete (DEL + INCR deletes:…) with the same events:seq INCR added to its transaction."""

    def __init__(self, inner) -> None:
        self.inner = inner

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return self.inner.__exit__(*exc)

    def execute(self):
        self.inner.incr("events:seq")
        *results, writing.seq = self.inner.execute()
        return results


if EVENTS:
    cache = Recorder(cache)


class Handler(server.Handler):
    def do_GET(self) -> None:
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/day":
            return self.reply(200, {"free": day_view(q["date"], int(q.get("people", "1")))})
        if url.path == "/week":
            return self.reply(200, {"free": week_view(q["start"], int(q.get("people", "1")))})
        if url.path == "/price":
            return self.reply(200, get_price(q["room"]))
        if url.path == "/stats":
            return self.reply(200, {"read": READ, "write": WRITE, "ttl": TTL, "counts": dict(stats.counts)})
        if url.path == "/queries":
            return self.reply(200, {"queries": [[round(a, 4), round(s, 4), round(e, 4), k] for a, s, e, k in QUERIES]})
        if url.path == "/events":
            return self.reply(200, {"events": [[round(t, 5), tid, w, room, v, seq] for t, tid, w, room, v, seq in EVENT_LOG]})
        super().do_GET()

    def do_POST(self) -> None:
        if self.path == "/warm":
            return self.reply(200, {"warmed": warm()})
        if self.path != "/price":
            return super().do_POST()
        req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.reply(200, set_price(req["room"], int(req["cents"])))


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 1024


if __name__ == "__main__":
    print(f"{server.NAME}: HLD08 cache service on :8000, READ={READ} TTL={TTL} JITTER={JITTER} "
          f"LOCAL_TTL={LOCAL_TTL} WRITE={WRITE} PRICE_TTL={PRICE_TTL}", flush=True)
    Server(("", 8000), Handler).serve_forever()
