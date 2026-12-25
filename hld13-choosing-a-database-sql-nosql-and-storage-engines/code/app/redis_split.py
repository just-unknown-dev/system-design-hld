"""Where Redis's search time goes. The search run timed FT.SEARCH from our client at about 9 ms for the 1,001
bookings, slower than Postgres's GIN index: this splits it. The same query three ways (every match with its title,
every match's key only, the count only), 3 interleaved rounds of 40 calls; for each, the time our client saw and the
time Redis itself spent (INFO commandstats, usec_per_call), so the rest is the trip and the client reading the reply.

    python redis_split.py --out /runs/search          # writes redis-split.json
"""
import argparse
import json
import statistics
import time
from pathlib import Path

from search import REDIS_FT, WORD, redis_setup
from stores import connect

CALLS = 40
VARIANTS = {
    "titles": ["FT.SEARCH", "bookings_title", f"@title:{WORD}", "LIMIT", "0", "10000", "RETURN", "1", "title"],
    "keys": ["FT.SEARCH", "bookings_title", f"@title:{WORD}", "NOCONTENT", "LIMIT", "0", "10000"],
    "count": ["FT.SEARCH", "bookings_title", f"@title:{WORD}", "LIMIT", "0", "0"],
}


def server_usec(r) -> float | None:
    for k, v in r.info("commandstats").items():
        if "ft.search" in k.lower():
            return float(v["usec_per_call"])
    return None


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--out", default="/runs/search")
    args = a.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    _, _, r = connect()
    try:                                            # after a full run the search run's index is still there
        r.execute_command("FT.DROPINDEX", "bookings_title")
    except Exception:
        pass
    result = {"calls": CALLS, "variants": {k: " ".join(v) for k, v in VARIANTS.items()},
              "protocol": r.connection_pool.connection_kwargs.get("protocol"), "setup": redis_setup(r), "rounds": []}
    for v in VARIANTS.values():                     # warm-up
        for _ in range(5):
            r.execute_command(*v)
    names = list(VARIANTS)
    for rnd in range(1, args.rounds + 1):
        k = (rnd - 1) % len(names)
        for name in names[k:] + names[:k]:
            r.config_resetstat()
            ms = []
            for _ in range(CALLS):
                t0 = time.perf_counter_ns()
                r.execute_command(*VARIANTS[name])
                ms.append((time.perf_counter_ns() - t0) / 1e6)
            srv = server_usec(r)
            result["rounds"].append({"round": rnd, "variant": name, "clientMedMs": round(statistics.median(ms), 3),
                                     "clientMinMs": round(min(ms), 3), "serverMsPerCall": round(srv / 1000, 3) if srv else None})
            print(f"round {rnd} {name:7}: client median {statistics.median(ms):7.3f} ms, "
                  f"Redis itself {srv / 1000 if srv else float('nan'):7.3f} ms a call", flush=True)
    (out / "redis-split.json").write_text(json.dumps(result, indent=1) + "\n")
