"""HLD10: the booking service, and the confirmation email it now has to send.

    POST /bookings  {"room": "room-007", "start": "2027-01-04T09:00", "end": "2027-01-04T10:00",
                     "person": "Ana", "email": "ana@example.com"}
    GET  /health

How the email goes (EMAIL):
    none   save the booking and answer: no email at all (the baseline)
    sync   save the booking and send the email inside the request: the answer waits for the mail service, and if the
           email can't be sent, the booking is rolled back and the user gets 503
    kafka  save the booking, publish a "booking created" event to Kafka (and wait until the broker has it), answer.
           An email worker (worker.py) sends the email later
The bookings table is HLD01's (Postgres refuses overlapping bookings of a room); a small pool of DB_POOL connections.
"""
import json
import os
import queue
import threading
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from http.server import ThreadingHTTPServer

import psycopg
from confluent_kafka import Producer

import server  # HLD01's service as it is (its Handler: JSON replies, quiet logs)

EMAIL = os.environ.get("EMAIL", "kafka")
TOPIC = os.environ.get("TOPIC", "bookings")
MAIL_URL = os.environ.get("MAIL_URL", "http://mail:8025/send")
INSERT = """INSERT INTO bookings (room_name, during, booked_by) VALUES (%s, tsrange(%s, %s), %s) RETURNING id"""

pool: queue.Queue = queue.Queue()
for _ in range(int(os.environ.get("DB_POOL", "10"))):
    pool.put(psycopg.connect(os.environ["DATABASE_URL"]))


@contextmanager
def connection():
    conn = pool.get()
    try:
        yield conn
    finally:
        pool.put(conn)


# ---------------------------------------------------------------- the two ways to send the email
def send_email(event: dict, sender: str = "booking") -> None:
    """Call the mail service and wait for its answer. Raises if it fails."""
    body = json.dumps({"to": event["email"], "subject": f"Booked: {event['room']}",
                       "booking_id": event["booking_id"], "booked_at": event["created"]}).encode()
    req = urllib.request.Request(MAIL_URL, data=body, method="POST",
                                 headers={"Content-Type": "application/json", "X-Sender": sender})
    urllib.request.urlopen(req, timeout=10).read()


producer = Producer({"bootstrap.servers": "kafka:9092",
                     "acks": "all",                 # the broker has written it before we call it sent
                     "enable.idempotence": True,    # the producer's own retries never write it twice
                     "linger.ms": 1})               # wait at most 1 ms to batch events together


def publish(event: dict) -> None:
    """Hand the event to Kafka and wait until the broker confirms it (a few milliseconds). Raises if it can't."""
    done, result = threading.Event(), []
    producer.produce(TOPIC, key=event["room"], value=json.dumps(event),
                     on_delivery=lambda err, msg: (result.append(err), done.set()))
    if not done.wait(10) or result[0] is not None:
        raise RuntimeError(f"not published: {result}")


def deliveries() -> None:
    while True:
        producer.poll(0.05)      # runs the on_delivery callbacks as the broker's acks arrive


# ---------------------------------------------------------------- the request
def book(req: dict) -> tuple[int, dict]:
    with connection() as conn:
        try:
            with conn.transaction():
                booking_id = conn.execute(INSERT, (req["room"], req["start"], req["end"], req["person"])).fetchone()[0]
                event = {"booking_id": booking_id, "room": req["room"], "start": req["start"], "email": req["email"],
                         "created": time.time()}
                if EMAIL == "sync":
                    send_email(event)          # inside the transaction: if this fails, the booking is rolled back
        except psycopg.errors.ExclusionViolation:
            return 409, {"error": "room already booked"}
        except (urllib.error.URLError, OSError) as e:
            return 503, {"error": f"could not send the confirmation email: {e}"}
    if EMAIL == "kafka":
        publish(event)                         # the booking is saved; the email is now Kafka's job
    return 201, {"id": booking_id, "room": req["room"]}


class Handler(server.Handler):
    def do_GET(self) -> None:
        if self.path == "/health":
            return self.reply(200, {"ok": True, "email": EMAIL, "topic": TOPIC})
        self.reply(404, {"error": "not found"})

    def do_POST(self) -> None:
        if self.path != "/bookings":
            return self.reply(404, {"error": "not found"})
        req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.reply(*book(req))


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 1024


if __name__ == "__main__":
    threading.Thread(target=deliveries, daemon=True).start()
    print(f"booking service on :8000, email={EMAIL}, topic={TOPIC}", flush=True)
    Server(("", 8000), Handler).serve_forever()
