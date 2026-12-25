"""HLD11: the booking app as one process, a monolith. Bookings, payments and notifications are modules, and
bookings calls the other two with plain function calls. One process to start, test, deploy and restart.
"""
import bookings
import notifications
import payments
import web

bookings.wire(payments, notifications)    # in-process: the modules themselves
app = web.App("monolith")
for module in (bookings, payments, notifications):
    module.routes(app)
web.run(app)
