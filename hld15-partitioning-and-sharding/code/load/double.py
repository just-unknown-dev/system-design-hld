"""Can the database still stop a double booking? HLD01's rule (no two bookings of one room may overlap) is checked by
each shard, on the rows that shard holds.

    python double.py --strategy hash --pairs 100 --seed 1 --name double/hash-1
For each pair: two bookings of the same room that overlap by 20 minutes, sent one after the other through the router
(each with its own new booking ID). Counts the pairs a shard rejected (ExclusionViolation) and the pairs where both
were booked: a double booking. Then checks every shard for the pairs' rows, to be sure.
"""
import argparse
import json
from datetime import date, datetime, timedelta

import psycopg

from router import SHARDS, Router
from shards import connect
from traffic import Traffic

INSERT = ("INSERT INTO bookings (id, customer, room, during, booked_by) VALUES (%s, %s, %s, tsrange(%s, %s), %s)")
FIRST_DAY = date(2026, 12, 1)      # days no other booking uses (the history ends on 29 November)

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--strategy", required=True)
    a.add_argument("--pairs", type=int, default=100)
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--name", required=True)
    args = a.parse_args()
    router, t = Router(args.strategy), Traffic("base", 7000 + args.seed)
    conns = [connect(s) for s in range(SHARDS)]
    next_id = 5_000_000_000 + args.seed * 1_000_000
    pairs = []
    for p in range(args.pairs):
        c = t.customer()
        room, day = t.room(c), FIRST_DAY + timedelta(p % 28)
        start = datetime.combine(day, datetime.min.time()) + timedelta(hours=8 + p // 28)  # no two pairs share a time
        pair = {"customer": c, "room": room, "day": str(day), "bookings": []}
        for offset in (0, 20):                       # e.g. 08:00-08:30, then 08:20-08:50: they overlap
            next_id += 1
            s = start + timedelta(minutes=offset)
            shard = router.for_booking(c, room, day, next_id)
            try:
                conns[shard].execute(INSERT, (next_id, c, room, s, s + timedelta(minutes=30), t.person(c)))
                result = "booked"
            except psycopg.errors.ExclusionViolation:
                result = "rejected"
            pair["bookings"].append({"id": next_id, "shard": shard + 1, "result": result})
        pairs.append(pair)
    # the check: where did each pair's rows end up? (every shard asked)
    ids = [b["id"] for p in pairs for b in p["bookings"]]
    found = {}
    for s, conn in enumerate(conns):
        for (booking_id,) in conn.execute("SELECT id FROM bookings WHERE id = ANY(%s)", (ids,)):
            found[booking_id] = s + 1
    same = sum(1 for p in pairs if p["bookings"][0]["shard"] == p["bookings"][1]["shard"])
    double = sum(1 for p in pairs if all(b["id"] in found for b in p["bookings"]))
    out = {"strategy": args.strategy, "seed": args.seed, "pairs": args.pairs, "sameShard": same,
           "differentShards": args.pairs - same,
           "rejected": sum(1 for p in pairs if p["bookings"][1]["result"] == "rejected"),
           "doubleBooked": double, "rowsFound": len(found), "examples": pairs[:6]}
    with open(f"/runs/{args.name}.json", "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "examples"}))
