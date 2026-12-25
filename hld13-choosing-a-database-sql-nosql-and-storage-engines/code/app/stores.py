"""The same three questions, asked of three databases that hold the same million bookings: the code the video shows.

  1. This booking, by its id.
  2. A user's last 20 bookings, with each room's name and floor.
  3. The rooms that are free in a time window (tomorrow, 10 to 11).

Postgres keeps tables and joins them; MongoDB keeps a booking as one document with its room inside; Redis keeps
keys we design ourselves, so every question needs keys we built for it, and every write has to keep them right.
"""
import os
from datetime import datetime, timedelta, timezone

import psycopg
import pymongo
import redis

from data import MAX_SLOTS, SLOT, slots

MAX_LENGTH = MAX_SLOTS * SLOT        # no booking is longer than 2 hours (the free-rooms query in MongoDB needs this)


def connect():
    """One connection to each store, the way the service would hold them."""
    pg = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
    mongo = pymongo.MongoClient(os.environ["MONGO_URL"])["booking"]
    r = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True,
                             connection_class=CountingConnection)
    return pg, mongo, r


class CountingConnection(redis.Connection):
    """A Redis connection that counts its round trips (each command, or each pipeline, is one send)."""
    sends = 0

    def send_packed_command(self, command, check_health=True):
        CountingConnection.sends += 1
        return super().send_packed_command(command, check_health)


def epoch(t: datetime) -> float:
    return t.replace(tzinfo=timezone.utc).timestamp()


# ------------------------------------------------------------------ Postgres: tables, a join, a range index
def pg_booking(pg, booking_id):
    return pg.execute("SELECT id, room_id, user_id, lower(during), upper(during), title "
                      "FROM bookings WHERE id = %s", (booking_id,)).fetchone()


def pg_user_bookings(pg, user_id, before):
    return pg.execute("""
        SELECT b.id, lower(b.during), b.title, r.name, r.floor
        FROM bookings b JOIN rooms r ON r.id = b.room_id
        WHERE b.user_id = %s AND lower(b.during) < %s
        ORDER BY lower(b.during) DESC LIMIT 20""", (user_id, before)).fetchall()


def pg_free_rooms(pg, start, end):
    return pg.execute("""
        SELECT r.id, r.name FROM rooms r
        WHERE NOT EXISTS (SELECT 1 FROM bookings b
                          WHERE b.room_id = r.id AND b.during && tsrange(%s, %s))
        ORDER BY r.id""", (start, end)).fetchall()


def pg_book(pg, b) -> bool:
    """A booking. The database itself refuses an overlap (the EXCLUDE rule in schema.sql)."""
    try:
        pg.execute("INSERT INTO bookings (id, room_id, user_id, during, title) VALUES (%s, %s, %s, tsrange(%s, %s), %s)",
                   (b["id"], b["room_id"], b["user_id"], b["start"], b["end"], b["title"]))
        return True
    except psycopg.errors.ExclusionViolation:
        return False


def pg_cancel(pg, booking_id):
    pg.execute("DELETE FROM bookings WHERE id = %s", (booking_id,))


def pg_rename_room(pg, room_id, name):              # the name lives in one row
    return pg.execute("UPDATE rooms SET name = %s WHERE id = %s", (name, room_id)).rowcount


# ------------------------------------------------------------------ MongoDB: one document per booking, room inside
def mongo_booking(db, booking_id):
    return db.bookings.find_one({"_id": booking_id})


def mongo_user_bookings(db, user_id, before):           # the room is already inside each booking
    return list(db.bookings.find({"user_id": user_id, "start": {"$lt": before}})
                .sort("start", -1).limit(20))


def mongo_user_bookings_lookup(db, user_id, before):    # the same bookings, the room looked up instead (a join)
    return list(db.bookings.aggregate([
        {"$match": {"user_id": user_id, "start": {"$lt": before}}},
        {"$sort": {"start": -1}}, {"$limit": 20}, {"$project": {"room": 0}},
        {"$lookup": {"from": "rooms", "localField": "room_id", "foreignField": "_id", "as": "room"}}]))


def mongo_free_rooms(db, start, end):
    busy = db.bookings.distinct("room_id", {"start": {"$lt": end, "$gte": start - MAX_LENGTH},
                                            "end": {"$gt": start}})
    return list(db.rooms.find({"_id": {"$nin": busy}}, {"name": 1}).sort("_id", 1))


def mongo_free_rooms_naive(db, start, end):             # the obvious filter, without the 2-hour bound
    busy = db.bookings.distinct("room_id", {"start": {"$lt": end}, "end": {"$gt": start}})
    return list(db.rooms.find({"_id": {"$nin": busy}}, {"name": 1}).sort("_id", 1))


def mongo_book(db, b, room):
    db.bookings.insert_one({"_id": b["id"], "room_id": b["room_id"], "user_id": b["user_id"], "start": b["start"],
                            "end": b["end"], "title": b["title"], "room": {"name": room["name"], "floor": room["floor"]}})


def mongo_cancel(db, booking_id):
    db.bookings.delete_one({"_id": booking_id})


def mongo_rename_room(db, room_id, name):           # the room, and its copy inside every one of its bookings
    db.rooms.update_one({"_id": room_id}, {"$set": {"name": name}})
    return db.bookings.update_many({"room_id": room_id}, {"$set": {"room.name": name}}).modified_count


# ------------------------------------------------------------------ Redis: keys we design, indexes we keep ourselves
def redis_booking(r, booking_id):
    return r.hgetall(f"booking:{booking_id}")


def redis_user_bookings(r, user_id, before):
    ids = r.zrevrangebyscore(f"user:{user_id}:bookings", f"({epoch(before)}", "-inf", start=0, num=20)
    p = r.pipeline(transaction=False)
    for i in ids:
        p.hgetall(f"booking:{i}")
    bookings = p.execute()
    for b in bookings:
        p.hmget(f"room:{b['room_id']}", "name", "floor")
    return list(zip(ids, bookings, p.execute()))


def redis_free_rooms(r, start, end):
    free = sorted(int(i) for i in r.sdiff("rooms", *(f"busy:{s}" for s in slots(start, end))))
    return list(zip(free, r.hmget("room:names", free))) if free else []


def redis_book(r, b) -> bool:
    """A booking, and every key that answers a question about it: the booking itself, the user's list, and each
    half-hour slot it covers. The overlap rule is ours too: WATCH the slots, check them, then write all at once."""
    keys = [f"busy:{s}" for s in slots(b["start"], b["end"])]
    with r.pipeline() as p:
        while True:
            try:
                p.watch(*keys)
                if any(p.sismember(k, b["room_id"]) for k in keys):
                    return False                      # the room is taken in one of those slots
                p.multi()
                p.hset(f"booking:{b['id']}", mapping={"room_id": b["room_id"], "user_id": b["user_id"],
                       "start": b["start"].isoformat(), "end": b["end"].isoformat(), "title": b["title"]})
                p.zadd(f"user:{b['user_id']}:bookings", {b["id"]: epoch(b["start"])})
                for k in keys:
                    p.sadd(k, b["room_id"])
                p.execute()
                return True
            except redis.WatchError:
                continue                              # someone changed one of the slots meanwhile: try again


def redis_rename_room(r, room_id, name):           # the room's hash, and the names list we keep for free rooms
    p = r.pipeline()
    p.hset(f"room:{room_id}", "name", name)
    p.hset("room:names", room_id, name)
    return len(p.execute())                           # writes made


def redis_cancel(r, booking_id):
    """Cancel: delete the booking and take it out of every key that mentions it."""
    b = r.hgetall(f"booking:{booking_id}")
    start, end = datetime.fromisoformat(b["start"]), datetime.fromisoformat(b["end"])
    p = r.pipeline()                                  # MULTI ... EXEC
    p.delete(f"booking:{booking_id}")
    p.zrem(f"user:{b['user_id']}:bookings", booking_id)
    for s in slots(start, end):
        p.srem(f"busy:{s}", b["room_id"])
    p.execute()


# ------------------------------------------------------------------ one answer per question, the same shape for all
def same_booking(store, x, booking_id):
    if store == "postgres":
        return (x[0], x[1], x[2], x[3].isoformat(), x[4].isoformat(), x[5])
    if store == "mongo":
        return (x["_id"], x["room_id"], x["user_id"], x["start"].isoformat(), x["end"].isoformat(), x["title"])
    return (booking_id, int(x["room_id"]), int(x["user_id"]), x["start"], x["end"], x["title"])


def same_user_list(store, rows):
    if store == "postgres":
        return [(i, s.isoformat(), t, name, floor) for i, s, t, name, floor in rows]
    if store == "mongo":
        return [(d["_id"], d["start"].isoformat(), d["title"], d["room"]["name"], d["room"]["floor"]) for d in rows]
    if store == "mongo-lookup":
        return [(d["_id"], d["start"].isoformat(), d["title"], d["room"][0]["name"], d["room"][0]["floor"]) for d in rows]
    return [(int(i), b["start"], b["title"], room[0], int(room[1])) for i, b, room in rows]


def same_free(store, rows):
    if store == "postgres":
        return [(i, n) for i, n in rows]
    if store.startswith("mongo"):
        return [(d["_id"], d["name"]) for d in rows]
    return [(i, n) for i, n in rows]
