"""HLD12: what each algorithm keeps in Redis, per API key, when the key is at its limit.

    python memory.py <out.json>

For each algorithm: an empty Redis, then `KEYS` API keys each sent `limit` requests (all let through, 100 ms
apart, through the real Lua script), then Redis's own numbers: MEMORY USAGE of one key (SAMPLES 0: every
element counted) and INFO's used_memory before and after, divided by the number of keys.
"""
import json
import sys

import redis

from limiters import ALGORITHMS, LUA

CASES = [(algo, 100, 2000) for algo in ALGORITHMS] + [("sliding_log", 1000, 200)]   # (algorithm, limit, keys)
WINDOW_MS, NOW0 = 60_000, 1_766_000_041_000.0   # 1 s into a clock minute


def used(r: redis.Redis) -> int:
    return int(r.info("memory")["used_memory"])


def main(out: str) -> None:
    r = redis.Redis.from_url("redis://redis:6379/0")
    result = []
    for algo, limit, keys in CASES:
        r.flushall()
        sha = r.script_load((LUA / f"{algo}.lua").read_text())
        before = used(r)
        for k in range(keys):
            key = f"rl:{algo}:user-{1_000_000 + k}"
            p = r.pipeline(transaction=False)
            for i in range(limit):   # all inside half a window; members like the service's: nanoseconds-thread id
                p.evalsha(sha, 1, key, limit, WINDOW_MS, NOW0 + i * WINDOW_MS // (2 * limit), f"{1766000000000000000 + i * 100_000_000}-{140212345678912 + k}")
            allowed = sum(x[0] for x in p.execute())
            assert allowed == limit, (algo, allowed)
        after = used(r)
        one = f"rl:{algo}:user-1000000"
        row = {"algorithm": algo, "limit": limit, "keys": keys, "usedBefore": before, "usedAfter": after,
               "bytesPerKey": round((after - before) / keys, 1),
               "memoryUsage": r.memory_usage(one, samples=0), "type": r.type(one).decode(),
               "encoding": r.object("encoding", one).decode(), "elements": r.hlen(one) if r.type(one) == b"hash" else r.zcard(one)}
        print(row, flush=True)
        result.append(row)
    r.flushall()
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        json.dump({"windowMs": WINDOW_MS, "cases": result}, f, indent=1)


if __name__ == "__main__":
    main(sys.argv[1])
