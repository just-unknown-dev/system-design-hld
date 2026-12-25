"""HLD11: the same code as three services. SERVICE picks the module this process runs.

bookings       gets HTTP clients for payments and notifications, with the same methods as the modules (clients.py).
               PAYMENTS_TIMEOUT: seconds it waits for payments (unset: forever, Python's default);
               FALLBACK=pending: if payments doesn't answer in time, keep the booking with its payment pending.
payments       REGISTRY (an etcd address) makes it register itself for service discovery (registry.py), with a lease
               of LEASE_TTL seconds; a graceful stop leaves the registry first.
notifications  nothing to wire.
"""
import os

import bookings
import notifications
import payments
import web
from clients import NotificationsClient, PaymentsClient

SERVICE = os.environ["SERVICE"]
app = web.App(SERVICE)

if SERVICE == "bookings":
    timeout = float(os.environ["PAYMENTS_TIMEOUT"]) if os.environ.get("PAYMENTS_TIMEOUT") else None
    bookings.wire(PaymentsClient(os.environ["PAYMENTS_URL"], timeout=timeout),
                  NotificationsClient(os.environ["NOTIFICATIONS_URL"]),
                  fallback=os.environ.get("FALLBACK") == "pending")
    bookings.routes(app)
    app.gauges["onPayments"] = lambda: bookings.payments.in_flight     # workers waiting on payments right now
elif SERVICE == "payments":
    payments.routes(app)
    if os.environ.get("REGISTRY"):
        import registry
        me = registry.Registration(os.environ["REGISTRY"], "payments", web.NAME, f"http://{web.NAME}:8000",
                                   ttl=int(os.environ.get("LEASE_TTL", "10")))
        app.on_start.append(me.join)        # once the port is open: "I'm here"
        app.before_stop.append(me.leave)    # a graceful stop: "I'm leaving" (a crash never says it)
elif SERVICE == "notifications":
    notifications.routes(app)
else:
    raise SystemExit(f"unknown SERVICE {SERVICE}")

web.run(app)
