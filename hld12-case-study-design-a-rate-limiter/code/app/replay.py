"""HLD12: one recorded trace, replayed through all five algorithms (Lua scripts in the real Redis, at the
recorded times), and through their in-memory twins as a check.

    python replay.py <recorded.json> <out.json>

recorded.json: the requests as nginx saw them arrive ({seq, arrivalMs, kind}, ms from the trace's start).
Each algorithm gets its own fresh key and the same requests in the same order, each checked "at" its arrival time.
"""
import json
import sys

import redis

from limiters import ALGORITHMS, IN_MEMORY, RedisLimiter

LIMIT, WINDOW_MS = 100, 60_000
BASE_MS = 600_000   # the trace's 0 s, as a clock reading: a whole number of minutes, so windows start at 0, 60, 120 s


def main(recorded: str, out: str) -> None:
    rows = sorted(json.load(open(recorded))["requests"], key=lambda x: (x["arrivalMs"], x["seq"]))
    r = redis.Redis.from_url("redis://redis:6379/0")
    result = {"limit": LIMIT, "windowMs": WINDOW_MS, "baseMs": BASE_MS, "algorithms": {}}
    for algo in ALGORITHMS:
        key = f"replay:{algo}"
        r.delete(key)
        lua, mem = RedisLimiter(r, algo), IN_MEMORY[algo]()
        decisions, differ = [], 0
        for x in rows:
            now = BASE_MS + x["arrivalMs"]
            d = lua.check(key, LIMIT, WINDOW_MS, now, member=str(x["seq"]))
            m = mem.check(key, LIMIT, WINDOW_MS, now)
            differ += (d.allowed, d.delay_ms) != (m.allowed, m.delay_ms)
            decisions.append({"seq": x["seq"], "allowed": d.allowed, "delayMs": d.delay_ms,
                              "retryAfterMs": d.retry_after_ms, "remaining": d.remaining})
        result["algorithms"][algo] = {"decisions": decisions, "luaVsPythonDiffer": differ,
                                      "allowed": sum(d["allowed"] for d in decisions)}
        print(f"{algo:24s} allowed {result['algorithms'][algo]['allowed']:4d} of {len(rows)}; "
              f"Lua vs Python: {differ} decisions differ", flush=True)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=0)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
