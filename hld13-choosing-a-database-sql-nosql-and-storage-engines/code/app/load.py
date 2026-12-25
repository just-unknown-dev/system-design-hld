"""Loads the same rooms, users and bookings (data.py) into Postgres, MongoDB and Redis, each in its own shape, and
prints what each one holds and how much space it takes.

    python load.py            # all three (skips a store that's already loaded)
    python load.py --sizes    # only the sizes
"""
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

import pymongo

from data import bookings, rooms, slots, users
from stores import connect, epoch

SCHEMA = Path(os.environ.get("SCHEMA", "/db/schema.sql"))     # db/schema.sql, mounted by compose.yaml


def load_postgres(pg) -> dict:
    before, after = SCHEMA.read_text().split("-- ---- after the rows are in ----")
    pg.execute(before)
    t0 = time.perf_counter()
    with pg.cursor() as cur:
        with cur.copy("COPY rooms (id, name, floor, capacity) FROM STDIN") as c:
            for r in rooms():
                c.write_row((r["id"], r["name"], r["floor"], r["capacity"]))
        with cur.copy("COPY users (id, name, team) FROM STDIN") as c:
            for u in users():
                c.write_row((u["id"], u["name"], u["team"]))
        with cur.copy("COPY bookings (id, room_id, user_id, during, title) FROM STDIN") as c:
            for b in bookings():
                c.write_row((b["id"], b["room_id"], b["user_id"], f"[{b['start']},{b['end']})", b["title"]))
    t1 = time.perf_counter()
    pg.execute(after)                       # the overlap rule (a GiST index) and the user index, built once
    pg.execute("VACUUM ANALYZE")
    return {"rowsS": round(t1 - t0, 1), "indexesS": round(time.perf_counter() - t1, 1)}


def load_mongo(db) -> dict:
    t0 = time.perf_counter()
    db.rooms.insert_many([{"_id": r["id"], "name": r["name"], "floor": r["floor"], "capacity": r["capacity"]}
                          for r in rooms()])
    db.users.insert_many([{"_id": u["id"], "name": u["name"], "team": u["team"]} for u in users()])
    room = {r["id"]: r for r in rooms()}
    batch = []
    for b in bookings():
        r = room[b["room_id"]]
        batch.append({"_id": b["id"], "room_id": b["room_id"], "user_id": b["user_id"], "start": b["start"],
                      "end": b["end"], "title": b["title"], "room": {"name": r["name"], "floor": r["floor"]}})
        if len(batch) == 10_000:
            db.bookings.insert_many(batch, ordered=False)
            batch = []
    if batch:
        db.bookings.insert_many(batch, ordered=False)
    t1 = time.perf_counter()
    db.bookings.create_index([("user_id", 1), ("start", -1)], name="user_start")
    db.bookings.create_index([("start", 1), ("end", 1)], name="start_end")
    db.bookings.create_index([("room_id", 1), ("start", 1)], name="room_start")      # a room's calendar
    # payments must hold a whole number of cents: MongoDB checks a document's shape only if you ask it to
    db.create_collection("payments", validator={"$jsonSchema": {
        "bsonType": "object", "required": ["booking_id", "cents"],
        "properties": {"cents": {"bsonType": "int", "minimum": 1}}}})
    return {"rowsS": round(t1 - t0, 1), "indexesS": round(time.perf_counter() - t1, 1)}


def load_redis(r) -> dict:
    t0 = time.perf_counter()
    p = r.pipeline(transaction=False)
    for room in rooms():
        p.hset(f"room:{room['id']}", mapping={"name": room["name"], "floor": room["floor"],
                                             "capacity": room["capacity"]})
        p.hset("room:names", room["id"], room["name"])
        p.sadd("rooms", room["id"])
    for u in users():
        p.hset(f"user:{u['id']}", mapping={"name": u["name"], "team": u["team"]})
    p.execute()
    n = 0
    for b in bookings():                    # the same keys redis_book() writes, without its checks (a bulk load)
        p.hset(f"booking:{b['id']}", mapping={"room_id": b["room_id"], "user_id": b["user_id"],
               "start": b["start"].isoformat(), "end": b["end"].isoformat(), "title": b["title"]})
        p.zadd(f"user:{b['user_id']}:bookings", {b["id"]: epoch(b["start"])})
        for s in slots(b["start"], b["end"]):
            p.sadd(f"busy:{s}", b["room_id"])
        n += 1
        if n % 5_000 == 0:
            p.execute()
    p.execute()
    return {"rowsS": round(time.perf_counter() - t0, 1)}


def redis_kinds(r) -> dict:
    """How many keys of each kind Redis holds: booking:<id>, user:<id>:bookings, busy:<slot>, room:<id>, ..."""
    kinds = Counter()
    for key in r.scan_iter(count=10_000):
        parts = key.split(":")
        if parts[0] == "user" and len(parts) == 3:
            kinds["user:*:bookings"] += 1
        elif key in ("rooms", "room:names"):
            kinds[key] += 1
        else:
            kinds[parts[0] + ":*"] += 1
    return dict(kinds)


def sizes(pg, db, r) -> dict:
    """What each store holds for the same data, by its own count."""
    q = lambda sql: pg.execute(sql).fetchone()[0]
    pg_tables = {t: {"rows": q(f"SELECT count(*) FROM {t}"),
                     "tableBytes": q(f"SELECT pg_table_size('{t}')"),
                     "indexBytes": q(f"SELECT pg_indexes_size('{t}')")} for t in ("rooms", "users", "bookings")}
    stats = db.command("dbStats")
    coll = {c: db.command("collStats", c) for c in ("rooms", "users", "bookings")}
    info = r.info("memory")
    return {
        "postgres": {"tables": pg_tables,
                     "totalBytes": sum(t["tableBytes"] + t["indexBytes"] for t in pg_tables.values()),
                     "databaseBytes": q("SELECT pg_database_size(current_database())")},
        "mongo": {"collections": {c: {"count": s["count"], "dataBytes": s["size"], "storageBytes": s["storageSize"],
                                      "indexBytes": s["totalIndexSize"]} for c, s in coll.items()},
                  "dataBytes": stats["dataSize"], "storageBytes": stats["storageSize"], "indexBytes": stats["indexSize"]},
        "redis": {"keys": r.dbsize(), "usedMemoryBytes": info["used_memory"],
                  "datasetBytes": r.memory_stats().get("dataset.bytes"), "keysByKind": redis_kinds(r)},
    }


if __name__ == "__main__":
    pg, db, r = connect()
    out = {}
    if "--sizes" not in sys.argv:
        if pg.execute("SELECT to_regclass('bookings')").fetchone()[0] is None:
            out["postgres"] = load_postgres(pg)
        if "bookings" not in db.list_collection_names():
            out["mongo"] = load_mongo(db)
        if not r.exists("rooms"):
            out["redis"] = load_redis(r)
    out["sizes"] = sizes(pg, db, r)
    print(json.dumps(out, default=str))
