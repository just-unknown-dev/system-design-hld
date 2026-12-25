"""The change request, "Booking a room now also takes a deposit", orchestrated by the bookings service.
Two services, two databases: the booking is ours (Postgres A), the deposit is the deposits service's (HTTP, Postgres B).

    python saga.py none       --requests N   book, then ask for the deposit; if it's declined, too bad
    python saga.py compensate --requests N   ... if it's declined, cancel the booking (the compensation), in memory
    python saga.py saga       --requests N   ... with a saga log in our database: after a crash, the next start
                                              finishes every saga it finds half done (recover)

It works through booking requests 1..N (request_seq) until they're all asked; chaos.py kills it at random moments.
"""
import argparse
import http.client
import json

import psycopg

from common import BOOKINGS_DB, DEPOSIT_CENTS, DEPOSITS_API, say, slot

api = http.client.HTTPConnection(DEPOSITS_API.removeprefix("http://"), timeout=10)


def take_deposit(n: int, caller: str) -> str:
    """T2, in the deposits service: 'taken' or 'declined'. Its idempotency key makes a retry safe."""
    body = json.dumps({"booking_id": n, "amount_cents": DEPOSIT_CENTS, "key": f"deposit/{n}", "caller": caller})
    api.request("POST", "/deposits", body, {"Content-Type": "application/json"})
    return json.loads(api.getresponse().read())["status"]


def book(db: psycopg.Connection, n: int, status: str) -> None:
    """T1, in our database: hold the room."""
    room, start, end = slot(n)
    db.execute("INSERT INTO bookings (id, room_name, during, booked_by, status) VALUES (%s, %s, tsrange(%s, %s), %s, %s)",
               (n, room, start, end, "saga", status))


def set_status(db: psycopg.Connection, n: int, status: str) -> None:
    db.execute("UPDATE bookings SET status = %s WHERE id = %s", (status, n))


def without_compensation(db: psycopg.Connection, n: int) -> None:
    with db.transaction():
        book(db, n, "confirmed")
    take_deposit(n, "none")                  # declined? the booking stays anyway


def with_compensation(db: psycopg.Connection, n: int) -> None:
    with db.transaction():
        book(db, n, "pending")
    if take_deposit(n, "compensate") == "taken":
        with db.transaction():
            set_status(db, n, "confirmed")
    else:
        with db.transaction():
            set_status(db, n, "cancelled")   # the compensation: undo T1
    # Nothing remembers where we were: a crash in the middle leaves it half done


def saga_start(db: psycopg.Connection, n: int) -> None:
    with db.transaction():                   # the booking and the saga's first log entry: one local transaction
        book(db, n, "pending")
        db.execute("INSERT INTO sagas (booking_id, state) VALUES (%s, 'deposit')", (n,))
    saga_finish(db, n)


def saga_finish(db: psycopg.Connection, n: int) -> None:
    result = take_deposit(n, "saga")         # safe to repeat after a crash: same key, same answer
    with db.transaction():
        if result == "taken":
            set_status(db, n, "confirmed")
            db.execute("UPDATE sagas SET state = 'done', updated_at = clock_timestamp() WHERE booking_id = %s", (n,))
        else:
            set_status(db, n, "cancelled")   # the compensation
            db.execute("UPDATE sagas SET state = 'cancelled', updated_at = clock_timestamp() WHERE booking_id = %s", (n,))


def recover(db: psycopg.Connection) -> int:
    """On every start: finish the sagas a crash left in the middle, from the log."""
    stuck = [r[0] for r in db.execute("SELECT booking_id FROM sagas WHERE state = 'deposit' ORDER BY booking_id")]
    for n in stuck:
        saga_finish(db, n)
    return len(stuck)


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("mode", choices=["none", "compensate", "saga"])
    a.add_argument("--requests", type=int, required=True)
    args = a.parse_args()
    db = psycopg.connect(BOOKINGS_DB, autocommit=True)
    api.request("GET", "/health")
    api.getresponse().read()
    say("ready")
    if args.mode == "saga":
        say("recovered", recover(db))
    step = {"none": without_compensation, "compensate": with_compensation, "saga": saga_start}[args.mode]
    while (n := db.execute("SELECT nextval('request_seq')").fetchone()[0]) <= args.requests:
        step(db, n)
    say("finished")
