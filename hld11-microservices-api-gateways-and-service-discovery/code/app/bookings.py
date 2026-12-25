"""The bookings module: rooms and bookings. It owns the bookings schema and needs two collaborators:
    payments       quote(price, hours), charge(booking, amount, key), receipt(booking)
    notifications  send(user, booking, text), for_booking(booking)
In the monolith (monolith.py) they are the payments and notifications modules: plain function calls, one process.
As services (service.py) they are HTTP clients with the same methods (clients.py): every call is a network call.
"""
from concurrent.futures import ThreadPoolExecutor

import db
from clients import Unavailable
from web import App, HttpError

payments = None          # wired by monolith.py or service.py
notifications = None
FALLBACK = False         # if payments can't answer in time: keep the booking, payment pending (202)
fan_out = ThreadPoolExecutor(16, thread_name_prefix="fan-out")


def wire(payments_, notifications_, fallback: bool = False) -> None:
    global payments, notifications, FALLBACK
    payments, notifications, FALLBACK = payments_, notifications_, fallback


def rooms() -> list[dict]:
    return [{"name": n, "seats": s, "price": p}
            for n, s, p in db.rows("SELECT name, seats, price_cents FROM bookings.rooms ORDER BY name")]


def book(room: str, start: str, hours: int, user: str) -> tuple[int, dict]:
    found = db.one("SELECT price_cents FROM bookings.rooms WHERE name = %s", (room,))
    if found is None:
        raise HttpError(404, f"no room {room}")
    booking = db.one("INSERT INTO bookings.bookings (room, starts_at, hours, booked_by, status) "
                     "VALUES (%s, %s, %s, %s, 'new') RETURNING id", (room, start, hours, user))[0]
    try:
        price = payments.quote(found[0], hours)
        payments.charge(booking, price["total"], key=f"booking-{booking}")
    except Unavailable as e:
        if not FALLBACK:
            set_status(booking, "failed")
            raise HttpError(503, f"payments unavailable: {e}")
        set_status(booking, "payment_pending")        # the fallback: hold the room, settle the payment later
        notifications.send(user, booking, f"{room} is held for you; payment pending")
        return 202, {"id": booking, "status": "payment_pending"}
    set_status(booking, "confirmed")
    notifications.send(user, booking, f"{room} is booked")
    return 201, {"id": booking, "status": "confirmed", "total": price["total"]}


def set_status(booking: int, status: str) -> None:
    db.one("UPDATE bookings.bookings SET status = %s WHERE id = %s RETURNING id", (status, booking))


def own_part(booking: int) -> dict:
    row = db.one("SELECT id, room, starts_at, hours, booked_by, status FROM bookings.bookings WHERE id = %s",
                 (booking,))
    if row is None:
        raise HttpError(404, f"no booking {booking}")
    return {"id": row[0], "room": row[1], "start": row[2].isoformat(), "hours": row[3], "user": row[4],
            "status": row[5]}


def page(booking: int, parallel: bool) -> dict:
    """A booking's page: the booking, its payment and its messages, from three owners."""
    if parallel:                                     # all three at once: as slow as the slowest
        parts = [fan_out.submit(own_part, booking), fan_out.submit(payments.receipt, booking),
                 fan_out.submit(notifications.for_booking, booking)]
        b, receipt, messages = (p.result() for p in parts)
    else:                                            # one after another: the times add up
        b = own_part(booking)
        receipt = payments.receipt(booking)
        messages = notifications.for_booking(booking)
    return {**b, "payment": receipt, "messages": messages}


def routes(app: App) -> None:
    @app.route("GET", r"/rooms")
    def _rooms(req):
        return 200, rooms()

    @app.route("POST", r"/bookings")
    def _book(req):
        b = req.json()
        return book(b["room"], b["start"], int(b["hours"]), req.headers.get("x-user") or b["user"])

    @app.route("GET", r"/bookings/(?P<bid>\d+)/page")
    def _page(req, bid):
        return 200, page(int(bid), req.query.get("fanout") == "par")
