"""The notifications module: the messages we send people about their bookings. It owns the notifications schema.

send()         stores a message for a user (a real one would also send the email or the push)
for_booking()  a booking's messages
for_user()     a user's latest messages
"""
import db
from web import App, HttpError


def send(user: str, booking_id: int, text: str) -> dict:
    row = db.one("INSERT INTO notifications.notifications (booking_id, user_name, text) VALUES (%s, %s, %s) "
                 "RETURNING id", (booking_id, user, text))
    return {"id": row[0]}


def for_booking(booking_id: int) -> list[dict]:
    return [{"id": i, "text": t} for i, t in db.rows(
        "SELECT id, text FROM notifications.notifications WHERE booking_id = %s ORDER BY id", (booking_id,))]


def for_user(user: str) -> list[dict]:
    return [{"id": i, "booking": b, "text": t} for i, b, t in db.rows(
        "SELECT id, booking_id, text FROM notifications.notifications WHERE user_name = %s ORDER BY id DESC LIMIT 10",
        (user,))]


def routes(app: App) -> None:
    @app.route("POST", r"/notifications")
    def _send(req):
        b = req.json()
        return 201, send(b["user"], int(b["booking"]), b["text"])

    @app.route("GET", r"/notifications")
    def _list(req):
        if "booking" in req.query:
            return 200, for_booking(int(req.query["booking"]))
        if "user" in req.query:
            return 200, for_user(req.query["user"])
        raise HttpError(400, "ask for ?booking= or ?user=")
