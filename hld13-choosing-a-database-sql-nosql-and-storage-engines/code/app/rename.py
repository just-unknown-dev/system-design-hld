"""Rename one room in each store. Postgres keeps the name in one row; MongoDB also keeps a copy inside each of the
room's bookings (that's what makes "my bookings" one read), so a rename rewrites all of them; Redis keeps the name in
the two keys we made for it. Three interleaved rounds (rename, then rename back); the renames are timed.

    python rename.py --rounds 3 --out /runs/rename
"""
import argparse
import json
import time
from pathlib import Path

from stores import connect, mongo_rename_room, pg_rename_room, redis_rename_room

ROOM = 17


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--out", default="/runs/rename")
    args = a.parse_args()
    pg, db, r = connect()
    old = pg.execute("SELECT name FROM rooms WHERE id = %s", (ROOM,)).fetchone()[0]
    new = old + " (quiet room)"
    stores = {"postgres": lambda n: pg_rename_room(pg, ROOM, n), "mongo": lambda n: mongo_rename_room(db, ROOM, n),
              "redis": lambda n: redis_rename_room(r, ROOM, n)}
    runs = []
    for rnd in range(1, args.rounds + 1):
        order = list(stores)
        k = (rnd - 1) % len(order)
        for store in order[k:] + order[:k]:
            t0 = time.perf_counter_ns()
            changed = stores[store](new)
            ms = (time.perf_counter_ns() - t0) / 1e6
            stores[store](old)                                # back as it was (not timed)
            runs.append({"round": rnd, "store": store, "ms": round(ms, 3), "changed": changed})
            print(runs[-1], flush=True)
    out = {"room": ROOM, "name": old, "newName": new,
           "roomBookings": pg.execute("SELECT count(*) FROM bookings WHERE room_id = %s", (ROOM,)).fetchone()[0],
           "runs": runs}
    Path(args.out).mkdir(parents=True, exist_ok=True)
    (Path(args.out) / "rename.json").write_text(json.dumps(out, indent=1) + "\n")
