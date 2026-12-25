"""One real booking as each store holds it, read back from the running stores (for the "three shapes" picture):
Postgres's rows (the booking, its room, its user), MongoDB's documents, Redis's keys (the booking's hash, the user's
sorted set, the room's hash, one of the busy-room sets it is in). The booking: the most recent one before "today" of
the first user patterns.py asks about.

    python sample.py --out /runs/sample
"""
import argparse
import json
from pathlib import Path

from data import slots
from patterns import TODAY, params
from stores import connect, pg_user_bookings


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--out", default="/runs/sample")
    args = a.parse_args()
    pg, db, r = connect()
    n = pg.execute("SELECT max(id) FROM bookings").fetchone()[0]
    user_id = params(n)["user"][0]
    booking_id = pg_user_bookings(pg, user_id, TODAY)[0][0]
    row = lambda sql, x: dict(zip([c.name for c in pg.execute(sql, (x,)).description], pg.execute(sql, (x,)).fetchone()))
    b = row("SELECT id, room_id, user_id, during::text AS during, title FROM bookings WHERE id = %s", booking_id)
    out = {"bookingId": booking_id, "userId": user_id, "postgres": {
        "bookings": b,
        "rooms": row("SELECT * FROM rooms WHERE id = %s", b["room_id"]),
        "users": row("SELECT * FROM users WHERE id = %s", user_id)}}
    doc = db.bookings.find_one({"_id": booking_id})
    out["mongo"] = {"bookings": doc, "rooms": db.rooms.find_one({"_id": b["room_id"]}),
                    "users": db.users.find_one({"_id": user_id})}
    start = doc["start"]
    first_slot = slots(doc["start"], doc["end"])[0]
    busy = f"busy:{first_slot}"
    out["redis"] = {
        f"booking:{booking_id}": {"type": r.type(f"booking:{booking_id}"), "value": r.hgetall(f"booking:{booking_id}")},
        f"user:{user_id}:bookings": {"type": r.type(f"user:{user_id}:bookings"), "size": r.zcard(f"user:{user_id}:bookings"),
                                     "first3": r.zrevrangebyscore(f"user:{user_id}:bookings", "+inf", "-inf",
                                                                  start=0, num=3, withscores=True)},
        f"room:{b['room_id']}": {"type": r.type(f"room:{b['room_id']}"), "value": r.hgetall(f"room:{b['room_id']}")},
        busy: {"type": r.type(busy), "size": r.scard(busy), "hasRoom": r.sismember(busy, b["room_id"])},
        "room:names": {"type": r.type("room:names"), "size": r.hlen("room:names")},
        "rooms": {"type": r.type("rooms"), "size": r.scard("rooms")},
    }
    Path(args.out).mkdir(parents=True, exist_ok=True)
    (Path(args.out) / "sample.json").write_text(json.dumps(out, indent=1, default=str) + "\n")
    print(json.dumps(out, default=str)[:2000], flush=True)
