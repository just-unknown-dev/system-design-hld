"""A booking and its payment, written together, where the payment write fails (a bug sends the amount as "25.00",
not a whole number of cents). Is the booking left behind without its payment?

  Postgres, one transaction           the payment's INSERT fails: the whole transaction rolls back
  Postgres, two separate writes       the booking stays
  MongoDB, one transaction            (needs a replica set) the payment fails its schema check: the transaction aborts
  MongoDB, two separate writes        the booking stays
  MongoDB, the payment inside the booking document: one write, all or nothing
  Redis, MULTI ... EXEC               EXEC runs every command; the failed one returns an error, the booking stays

    python acid.py --out /runs/acid
"""
import argparse
import json
from datetime import datetime
from pathlib import Path

import psycopg
import pymongo.errors
import redis

from stores import connect

BAD_AMOUNT = "25.00"                         # the bug: a decimal string where a whole number of cents belongs
START, END = datetime(2027, 1, 4, 10), datetime(2027, 1, 4, 11)     # a free slot (the data ends in 2026)


def booking(i: int) -> dict:
    return {"id": 9_000_000 + i, "room_id": 1, "user_id": 1, "start": START.replace(hour=9 + i),
            "end": END.replace(hour=10 + i), "title": f"ACID test {i}"}


# ------------------------------------------------------------------ Postgres
def pg_book_and_pay(pg, b, cents):
    with pg.transaction():                   # BEGIN ... COMMIT, or ROLLBACK if anything inside fails
        pg.execute("INSERT INTO bookings (id, room_id, user_id, during, title) VALUES (%s, %s, %s, tsrange(%s, %s), %s)",
                   (b["id"], b["room_id"], b["user_id"], b["start"], b["end"], b["title"]))
        pg.execute("INSERT INTO payments (booking_id, cents) VALUES (%s, %s)", (b["id"], cents))


def pg_book_then_pay(pg, b, cents):          # two separate writes (autocommit: each one commits by itself)
    pg.execute("INSERT INTO bookings (id, room_id, user_id, during, title) VALUES (%s, %s, %s, tsrange(%s, %s), %s)",
               (b["id"], b["room_id"], b["user_id"], b["start"], b["end"], b["title"]))
    pg.execute("INSERT INTO payments (booking_id, cents) VALUES (%s, %s)", (b["id"], cents))


# ------------------------------------------------------------------ MongoDB
def mongo_book_and_pay(client, db, b, cents):
    with client.start_session() as s:
        with s.start_transaction():          # commits at the end of the block, aborts if anything inside fails
            db.bookings.insert_one({"_id": b["id"], "room_id": b["room_id"], "user_id": b["user_id"],
                                    "start": b["start"], "end": b["end"], "title": b["title"]}, session=s)
            db.payments.insert_one({"booking_id": b["id"], "cents": cents}, session=s)


def mongo_book_then_pay(db, b, cents):
    db.bookings.insert_one({"_id": b["id"], "room_id": b["room_id"], "user_id": b["user_id"],
                            "start": b["start"], "end": b["end"], "title": b["title"]})
    db.payments.insert_one({"booking_id": b["id"], "cents": cents})


def mongo_book_with_payment_inside(db, b, cents):     # one document: written whole, or not at all
    db.bookings.insert_one({"_id": b["id"], "room_id": b["room_id"], "user_id": b["user_id"], "start": b["start"],
                            "end": b["end"], "title": b["title"], "payment": {"cents": cents}})


# ------------------------------------------------------------------ Redis
def redis_book_and_pay(r, b, cents):
    p = r.pipeline()                          # MULTI ... EXEC
    p.hset(f"booking:{b['id']}", mapping={"room_id": b["room_id"], "user_id": b["user_id"],
           "start": b["start"].isoformat(), "end": b["end"].isoformat(), "title": b["title"]})
    p.hincrby(f"payment:{b['id']}", "cents", cents)
    return p.execute(raise_on_error=False)


def outcome(error, booking_saved: bool, payment_saved: bool, replies=None) -> dict:
    return {"error": None if error is None else f"{type(error).__name__}: {str(error).splitlines()[0]}",
            "bookingSaved": booking_saved, "paymentSaved": payment_saved, "halfDone": booking_saved and not payment_saved,
            **({"replies": [repr(x) for x in replies]} if replies is not None else {})}


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--out", default="/runs/acid")
    args = a.parse_args()
    pg, db, r = connect()
    client = db.client
    out = {"badAmount": BAD_AMOUNT}
    pg_saved = lambda i: pg.execute("SELECT count(*) FROM bookings WHERE id = %s", (i,)).fetchone()[0] == 1
    pg_paid = lambda i: pg.execute("SELECT count(*) FROM payments WHERE booking_id = %s", (i,)).fetchone()[0] == 1
    for name, f, i in (("postgres-transaction", pg_book_and_pay, 0), ("postgres-separate", pg_book_then_pay, 1)):
        b, err = booking(i), None
        try:
            f(pg, b, BAD_AMOUNT)
        except psycopg.Error as e:
            err = e
        out[name] = outcome(err, pg_saved(b["id"]), pg_paid(b["id"]))
    for name, f, i in (("mongo-transaction", lambda b, c: mongo_book_and_pay(client, db, b, c), 2),
                       ("mongo-separate", lambda b, c: mongo_book_then_pay(db, b, c), 3)):
        b, err = booking(i), None
        try:
            f(b, BAD_AMOUNT)
        except pymongo.errors.PyMongoError as e:
            err = e
        out[name] = outcome(err, db.bookings.count_documents({"_id": b["id"]}) == 1,
                            db.payments.count_documents({"booking_id": b["id"]}) == 1)
    b = booking(4)
    mongo_book_with_payment_inside(db, b, 2500)
    out["mongo-one-document"] = {"saved": db.bookings.find_one({"_id": b["id"]}, {"_id": 0, "title": 1, "payment": 1})}
    b, err = booking(5), None
    replies = redis_book_and_pay(r, b, BAD_AMOUNT)
    err = next((x for x in replies if isinstance(x, Exception)), None)
    out["redis-multi"] = outcome(err, r.exists(f"booking:{b['id']}") == 1, r.exists(f"payment:{b['id']}") == 1, replies)
    # clean up: the data stays exactly as loaded
    pg.execute("DELETE FROM payments WHERE booking_id >= 9000000")
    pg.execute("DELETE FROM bookings WHERE id >= 9000000")
    db.bookings.delete_many({"_id": {"$gte": 9_000_000}})
    db.payments.delete_many({"booking_id": {"$gte": 9_000_000}})
    r.delete(*[f"booking:{9_000_000 + i}" for i in range(6)], *[f"payment:{9_000_000 + i}" for i in range(6)])
    Path(args.out).mkdir(parents=True, exist_ok=True)
    (Path(args.out) / "acid.json").write_text(json.dumps(out, indent=1, default=str) + "\n")
    print(json.dumps(out, indent=1, default=str))
