"""The payments module: what a booking costs, and charging for it. It owns the payments schema and nothing else.

quote()    what a booking will cost, with tax: plain arithmetic, no database. The cheapest call in the app, so
           when we time it over the network, what we time is the trip, not the work
charge()   records one charge per idempotency key (a retried charge is never charged twice: episode 5)
receipt()  a booking's payment
SLOW_S     fault injection for the experiments: every charge first waits this long (a slow payment provider),
           switched with POST /admin/slow {"seconds": 5}
"""
import time

import db
from web import App, HttpError, lifecycle

TAX_PCT = 18
SLOW_S = 0.0


def quote(price_cents: int, hours: int) -> dict:
    amount = price_cents * hours
    tax = amount * TAX_PCT // 100
    return {"amount": amount, "tax": tax, "total": amount + tax}


def charge(booking_id: int, amount: int, key: str) -> dict:
    if SLOW_S:
        time.sleep(SLOW_S)   # the payment provider is slow today
    row = db.one("INSERT INTO payments.payments (booking_id, amount_cents, idem_key, status) "
                 "VALUES (%s, %s, %s, 'paid') ON CONFLICT (idem_key) DO NOTHING RETURNING id, status",
                 (booking_id, amount, key))
    if row is None:          # charged before with this key: the same answer again, no second charge
        row = db.one("SELECT id, status FROM payments.payments WHERE idem_key = %s", (key,))
    return {"id": row[0], "status": row[1]}


def receipt(booking_id: int) -> dict | None:
    row = db.one("SELECT id, amount_cents, status FROM payments.payments WHERE booking_id = %s ORDER BY id LIMIT 1",
                 (booking_id,))
    return {"id": row[0], "amount": row[1], "status": row[2]} if row else None


def routes(app: App) -> None:
    @app.route("GET", r"/payments/quote")
    def _quote(req):
        return 200, quote(int(req.query["price"]), int(req.query["hours"]))

    @app.route("POST", r"/payments/charges")
    def _charge(req):
        b = req.json()
        return 201, charge(int(b["booking"]), int(b["amount"]), b["key"])

    @app.route("GET", r"/payments/(?P<bid>\d+)")
    def _receipt(req, bid):
        r = receipt(int(bid))
        if r is None:
            raise HttpError(404, f"no payment for booking {bid}")
        return 200, r

    @app.route("POST", r"/admin/slow", inline=True)
    def _slow(req):
        global SLOW_S
        SLOW_S = float(req.json()["seconds"])
        lifecycle("slow", seconds=SLOW_S)
        return 200, {"slowSeconds": SLOW_S}
