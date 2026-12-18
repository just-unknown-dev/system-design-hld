"""HLD08: the caching patterns, one small function each. `load` is the slow way to get an answer (a Postgres query);
`r` is a Redis client. Every cached value is JSON.

Reading:
    cache_aside       look in the cache; on a miss, ask the database and keep the answer for a while (TTL)
    single_flight     cache-aside, but on a miss only one request rebuilds the answer; the others wait for it
    serve_stale       cache-aside, but while one request rebuilds an expired answer, the others get the old one
    early_refresh     readers sometimes rebuild an answer a little before it expires (probabilistic early expiration)
Writing (a price changed in the database, which has already committed it):
    invalidate        delete the cached copy; the next reader fills it again
    write_through     put the new value in the cache
    invalidate_lease  delete the cached copy and bump its delete counter (the lease); see fill_with_lease
"""
import json
import math
import random
import secrets
import time
from typing import Any, Callable

Load = Callable[[], Any]

# Two small Lua scripts, run inside Redis with EVAL (each runs all at once: nothing else happens in between).
# Release a lock only if it's still ours (it may have expired and been taken by someone else).
UNLOCK = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""
# Fill the cache only if nobody deleted the key since this reader's miss (its lease is still valid).
FILL_IF_NO_DELETE = """
if (redis.call('GET', KEYS[2]) or '0') == ARGV[2] then
    redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
    return 1
end
return 0
"""


def cache_aside(r, key: str, load: Load, ttl: float, stats) -> Any:
    cached = r.get(key)
    if cached is not None:
        stats.add("hit")
        return json.loads(cached)
    stats.add("miss")
    value = load()                                        # a miss: ask the database
    r.set(key, json.dumps(value), px=int(ttl * 1000))     # keep it for ttl seconds
    return value


def single_flight(r, key: str, load: Load, ttl: float, stats, lock_ms: int = 3000) -> Any:
    token = secrets.token_hex(8)
    while True:
        cached = r.get(key)
        if cached is not None:
            stats.add("hit")
            return json.loads(cached)
        if r.set(f"lock:{key}", token, nx=True, px=lock_ms):   # only if nobody holds it; it ends by itself
            stats.add("miss")
            try:
                value = load()
                r.set(key, json.dumps(value), px=int(ttl * 1000))
                return value
            finally:
                r.eval(UNLOCK, 1, f"lock:{key}", token)
        stats.add("wait")
        time.sleep(0.005)                                      # someone else is rebuilding it: look again in 5 ms


def serve_stale(r, key: str, load: Load, ttl: float, stats, lock_ms: int = 3000) -> Any:
    def fresh() -> dict:
        value = load()
        return {"value": value, "fresh_until": time.time() + ttl}   # kept for 2 x ttl, fresh for ttl

    cached = r.get(key)
    if cached is None:                                        # nothing at all yet (a cold start): one builds, the rest wait
        return single_flight(r, key, fresh, 2 * ttl, stats, lock_ms)["value"]
    entry = json.loads(cached)
    if time.time() < entry["fresh_until"]:
        stats.add("hit")
        return entry["value"]
    token = secrets.token_hex(8)
    if not r.set(f"lock:{key}", token, nx=True, px=lock_ms):  # someone is already rebuilding it
        stats.add("stale")
        return entry["value"]                                 # so hand out the old answer
    stats.add("miss")
    try:
        entry = fresh()
        r.set(key, json.dumps(entry), px=int(2 * ttl * 1000))
        return entry["value"]
    finally:
        r.eval(UNLOCK, 1, f"lock:{key}", token)


def early_refresh(r, key: str, load: Load, ttl: float, stats, beta: float = 1.0) -> Any:
    # Vattani, Chierichetti and Lowenstein, "Optimal Probabilistic Cache Stampede Prevention", VLDB 2015 (XFetch)
    cached = r.get(key)
    if cached is not None:
        entry = json.loads(cached)
        gap = -entry["delta"] * beta * math.log(1.0 - random.random())   # random, usually about one rebuild long
        if time.time() + gap < entry["expiry"]:
            stats.add("hit")
            return entry["value"]
        stats.add("early")                                    # close to expiry: this reader refreshes it early
    else:
        stats.add("miss")
    start = time.time()
    value = load()
    delta = time.time() - start                               # how long a rebuild takes
    entry = {"value": value, "delta": delta, "expiry": time.time() + ttl}
    r.set(key, json.dumps(entry), px=int(ttl * 1000))
    return value


def invalidate(r, key: str) -> None:
    r.delete(key)                                             # the next reader misses and reads the new value


def write_through(r, key: str, value: Any, ttl: float) -> None:
    r.set(key, json.dumps(value), px=int(ttl * 1000))         # the new value goes straight into the cache


def invalidate_lease(r, key: str) -> None:
    with r.pipeline(transaction=True) as p:                   # both at once (MULTI ... EXEC)
        p.delete(key)
        p.incr(f"deletes:{key}")                              # any reader that missed before this can't fill
        p.execute()


def fill_with_lease(r, key: str, load: Load, ttl: float, stats) -> Any:
    cached = r.get(key)
    if cached is not None:
        stats.add("hit")
        return json.loads(cached)
    stats.add("miss")
    lease = r.get(f"deletes:{key}") or b"0"                   # the delete counter when we missed
    value = load()
    filled = r.eval(FILL_IF_NO_DELETE, 2, key, f"deletes:{key}", json.dumps(value), lease, int(ttl * 1000))
    if not filled:
        stats.add("fill refused")                             # a delete came in between: our value may be old
    return value


def jittered(ttl: float, jitter: float) -> float:
    """A TTL spread by ± jitter (0.2 = ± 20 %), so keys cached together don't all expire together."""
    return ttl * (1 + random.uniform(-jitter, jitter))
