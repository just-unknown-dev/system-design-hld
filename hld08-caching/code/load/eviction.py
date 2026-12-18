"""HLD08: Redis with less memory than the data. Which answers does it keep?

KEYS different answers (1 KB each); a few are asked for all the time and most rarely (a Zipf shape, seeded). Each
request does what cache-aside does: GET, and on a miss SET the answer. Redis gets MAXMEMORY, less than all the
answers need, so it must evict some: allkeys-lru (the least recently used) or allkeys-lfu (the least frequently
used). With --scan, every 5th request is a one-off answer that's never asked for again (a report reading every
booking once). The hit rate is Redis's own count (INFO stats), after a warm-up.
    python eviction.py --name eviction/lru-1 --policy allkeys-lru --seed 1 [--scan]
"""
import argparse
import bisect
import itertools
import json
import os
import random
import time
from pathlib import Path

import redis

KEYS, ZIPF_S = 10_000, 0.9
SCAN_EVERY = 5                  # --scan: every 5th request is a one-off
WARMUP, MEASURED = 20_000, 100_000
MAXMEMORY = os.environ.get("MAXMEMORY", "4mb")
VALUE = b"x" * 1024


def zipf_cdf(n: int, s: float) -> list[float]:
    """Key k (1 = the most popular) is asked for in proportion to 1 / k^s."""
    weights = [1 / k ** s for k in range(1, n + 1)]
    total = sum(weights)
    return list(itertools.accumulate(w / total for w in weights))


def stats(r) -> dict:
    i = r.info("stats")
    return {k: i[k] for k in ("keyspace_hits", "keyspace_misses", "evicted_keys")}


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--name", required=True)
    a.add_argument("--policy", required=True)
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--scan", action="store_true")
    args = a.parse_args()
    r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://redis:6379/0"))
    r.config_set("maxmemory", 0)
    r.flushall()
    r.config_set("maxmemory-policy", args.policy)
    r.config_set("maxmemory", MAXMEMORY)
    rng = random.Random(args.seed)
    cdf = zipf_cdf(KEYS, ZIPF_S)
    scan = itertools.count()

    def request(i: int) -> tuple[bool, bool]:
        """(was it a hit, was it one of the ordinary requests)"""
        one_off = args.scan and i % SCAN_EVERY == SCAN_EVERY - 1
        if one_off:
            key = f"report:{next(scan)}"                      # a one-off: never asked for again
        else:
            key = f"answer:{bisect.bisect_left(cdf, rng.random()) + 1}"
        if r.get(key) is not None:
            return True, not one_off
        r.set(key, VALUE)                                     # a miss: store the answer (Redis evicts to make room)
        return False, not one_off

    for i in range(WARMUP):
        request(i)
    r.config_resetstat()
    start = time.time()
    results = [request(WARMUP + i) for i in range(MEASURED)]
    hits = sum(hit for hit, _ in results)
    ordinary = [hit for hit, usual in results if usual]
    s = stats(r)
    mem = r.info("memory")
    out = {"policy": args.policy, "seed": args.seed, "scan": args.scan, "scanEvery": SCAN_EVERY, "keys": KEYS, "zipfS": ZIPF_S,
           "warmup": WARMUP, "requests": MEASURED, "hits": hits, "hitPct": round(100 * hits / MEASURED, 2),
           "ordinary": len(ordinary), "ordinaryHitPct": round(100 * sum(ordinary) / len(ordinary), 2),
           "redis": s, "redisHitPct": round(100 * s["keyspace_hits"] / (s["keyspace_hits"] + s["keyspace_misses"]), 2),
           "maxmemory": int(r.config_get("maxmemory")["maxmemory"]), "usedMemory": mem["used_memory"],
           "keysKept": r.dbsize(), "seconds": round(time.time() - start, 1)}
    r.config_set("maxmemory", 0)
    r.flushall()
    path = Path("/runs") / f"{args.name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")
    print(f"{args.name}: hit rate {out['redisHitPct']} % (client {out['hitPct']} %; ordinary requests {out['ordinaryHitPct']} %), {out['keysKept']} keys kept, "
          f"{s['evicted_keys']} evicted, {out['seconds']} s")
