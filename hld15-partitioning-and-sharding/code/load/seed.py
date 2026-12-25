"""Empties the four shards and loads the same 200,000 bookings into them, each on the shard the router picks.

    python seed.py --strategy hash --traffic base
Prints (and with --name saves) how many rows each shard got.
"""
import argparse
import json
import time
from concurrent.futures import ThreadPoolExecutor

from router import SHARDS, Router
from shards import connect
from traffic import during, history


def load(shard: int, rows: list[tuple]) -> int:
    with connect(shard) as conn:
        conn.execute("TRUNCATE bookings")
        with conn.cursor() as cur, cur.copy("COPY bookings (id, customer, room, during, booked_by) FROM STDIN") as copy:
            for booking_id, customer, room, day, slot, person in rows:
                start, end = during(day, slot)
                copy.write_row((booking_id, customer, room, f"[{start:%Y-%m-%d %H:%M},{end:%Y-%m-%d %H:%M})", person))
        conn.execute("VACUUM ANALYZE bookings")   # settle the table and its statistics before any run
        return conn.execute("SELECT count(*) FROM bookings").fetchone()[0]


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--strategy", required=True)
    a.add_argument("--traffic", default="base", choices=["base", "skew"])
    a.add_argument("--count", type=int, default=200_000)
    a.add_argument("--name")
    args = a.parse_args()
    t0 = time.time()
    router = Router(args.strategy)
    per_shard: list[list[tuple]] = [[] for _ in range(SHARDS)]
    for b in history(args.traffic, args.count):
        booking_id, customer, room, day = b[:4]
        per_shard[router.for_booking(customer, room, day, booking_id)].append(b)
    with ThreadPoolExecutor(SHARDS) as pool:
        counts = list(pool.map(load, range(SHARDS), per_shard))
    out = {"strategy": args.strategy, "traffic": args.traffic, "rows": counts, "total": sum(counts),
           "seconds": round(time.time() - t0, 2)}
    if args.name:
        with open(f"/runs/{args.name}.json", "w", encoding="utf-8", newline="\n") as f:
            json.dump(out, f, indent=1)
    print(json.dumps(out))
