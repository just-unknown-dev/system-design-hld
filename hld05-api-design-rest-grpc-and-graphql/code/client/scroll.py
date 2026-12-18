"""HLD05: scrolling a feed while other people book and cancel.

The feed: every booking, newest first, 20 to a page. A reader scrolls PAGES pages. Between two pages the office keeps
working (a seeded plan, the same in both modes): 0 to 4 new bookings (they appear at the top of the feed), and one
time in four a cancellation of one of the 600 newest bookings (it may be one the reader has already passed).
    offset   GET /v1/bookings?limit=20&offset=0, then 20, 40, …
    cursor   GET /v1/bookings?limit=20, then ?cursor=<the next_cursor it returned>
Counted for each mode: rows shown twice (duplicates), and rows skipped: rows that were there before the scroll and
still there after it, inside the part of the feed the reader went through, but never shown.
After each mode the database is put back exactly as it was, so both modes start from the same feed.
    python scroll.py --seed 1 --pages 25
"""
import argparse
import json
import random
from datetime import datetime, timedelta

from common import call, db, now, save

ap = argparse.ArgumentParser()
ap.add_argument("--seed", type=int, default=1)
ap.add_argument("--pages", type=int, default=25)
args = ap.parse_args()
PAGE, WINDOW = 20, 600

with db() as d:
    since = d.execute("SELECT max(id) FROM bookings").fetchone()[0]
    before = d.execute("SELECT id, room_name, during, booked_by, title, created_at FROM bookings"
                       " ORDER BY created_at DESC, id DESC LIMIT %s", (WINDOW * 2,)).fetchall()
    rooms = [r[0] for r in d.execute("SELECT name FROM rooms ORDER BY name")]
snapshot = [r[0] for r in before]  # the feed's order before the scroll, newest first

# The office's plan between pages: (new bookings, a cancellation or None). Seeded: the same in both modes.
rng = random.Random(f"scroll-{args.seed}")
plan, cancelled = [], set()
for _ in range(args.pages - 1):
    new = rng.randint(0, 4)
    target = snapshot[rng.randrange(WINDOW)] if rng.random() < 0.25 else None
    if target in cancelled:
        target = None
    cancelled.add(target)
    plan.append((new, target))
free = datetime(2027, 9, 1)  # new bookings go into slots nobody has booked


def scroll(mode: str) -> dict:
    shown, pages, made, gone = [], [], 0, []
    cursor = None
    for p in range(args.pages):
        writes = {"new": 0, "cancelled": None}
        if p > 0:  # the office works while the reader reads
            new, target = plan[p - 1]
            for _ in range(new):
                start = free + timedelta(hours=made // len(rooms))
                status, _, _ = call("POST", f"/v1/rooms/{rooms[made % len(rooms)]}/bookings", {
                    "start": start.isoformat(), "end": (start + timedelta(hours=1)).isoformat(),
                    "title": "Just booked", "booked_by": "office"})
                assert status == 201, status
                made += 1
            if target is not None:
                status, _, _ = call("DELETE", f"/v1/bookings/{target}")
                assert status == 204, status
                gone.append(target)
            writes = {"new": new, "cancelled": target, "cancelledWasPassed": target in shown if target else False}
        path = f"/v1/bookings?limit={PAGE}" + (f"&offset={p * PAGE}" if mode == "offset" else f"&cursor={cursor}" if cursor else "")
        status, _, raw = call("GET", path)
        assert status == 200, status
        body = json.loads(raw)
        ids = [b["id"] for b in body["bookings"]]
        cursor = body["next_cursor"]
        repeat = [i in shown for i in ids]
        pages.append({"page": p + 1, **writes, "ids": ids, "repeat": repeat, "repeats": sum(repeat)})
        shown += ids
    seen = set(shown)
    deepest = max(snapshot.index(i) for i in seen if i in snapshot)  # how far down the old feed the reader got
    skipped = [i for i in snapshot[:deepest + 1] if i not in seen and i not in gone]
    return {"mode": mode, "pages": args.pages, "rowsShown": len(shown), "uniqueRows": len(seen),
            "duplicates": len(shown) - len(seen), "skipped": len(skipped), "skippedIds": skipped,
            "newBookings": made, "cancelled": len(gone), "cancelledPassed": sum(p.get("cancelledWasPassed", False) for p in pages),
            "newRowsShown": sum(1 for i in seen if i > since), "deepestOldRow": deepest + 1, "perPage": pages}


def restore(gone_rows: list) -> None:
    """Undo the office's writes: remove the new bookings, put the cancelled ones back as they were."""
    with db() as d:
        d.execute("DELETE FROM bookings WHERE id > %s", (since,))
        for row in gone_rows:
            d.execute("INSERT INTO bookings (id, room_name, during, booked_by, title, created_at) VALUES (%s, %s, %s, %s, %s, %s)", row)


out = {"when": now(), "seed": args.seed, "pageSize": PAGE, "pages": args.pages, "plan": plan}
for mode in ("offset", "cursor"):
    r = scroll(mode)
    restore([row for row in before if row[0] in set(t for _, t in plan if t)])
    with db() as d:  # the feed is back to the same rows
        assert [x[0] for x in d.execute("SELECT id FROM bookings ORDER BY created_at DESC, id DESC LIMIT %s",
                                         (WINDOW * 2,))] == snapshot
    out[mode] = r
    print(mode, json.dumps({k: v for k, v in r.items() if k not in ("perPage", "skippedIds")}), flush=True)
save(f"scroll/seed-{args.seed}.json", out)
