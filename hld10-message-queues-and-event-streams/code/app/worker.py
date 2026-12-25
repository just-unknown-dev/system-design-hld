"""HLD10: the email worker. It reads "booking created" events from Kafka and sends each confirmation email.

Each worker is one consumer in the consumer group GROUP. Kafka gives each partition of TOPIC to exactly one consumer
in the group, so more workers share the work, up to one worker per partition.

It reads up to BATCH events at a time (50), sends them SENDERS at once (10 threads), then reads the next batch.
    COMMIT=after   send the whole batch, then commit (save "done up to here" in Kafka): if the worker dies mid-batch,
                   the batch is read again, so some emails go twice: at-least-once
    COMMIT=before  commit first, then send: if the worker dies mid-batch, the rest of the batch is never sent:
                   at-most-once
    KEYS=1         send each email with an Idempotency-Key (the booking id): the mail service ignores repeats
    DLQ=1          a send the mail service keeps refusing (a 4xx: it will never work) is tried TRIES times, then
                   parked in the dead-letter topic TOPIC.dlq, and the worker moves on. DLQ=0: it retries forever
A 503 or a connection error means "try again later": retried with a growing wait (0.2 s, doubling, at most 2 s).
Every batch is logged to LOG_DIR/<worker>.jsonl (for the measurements).
"""
import json
import os
import socket
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from confluent_kafka import Consumer, KafkaException, Producer

TOPIC = os.environ.get("TOPIC", "bookings")
GROUP = os.environ.get("GROUP", "emails")
COMMIT = os.environ.get("COMMIT", "after")
KEYS = os.environ.get("KEYS") == "1"
DLQ = os.environ.get("DLQ") == "1"
TRIES = int(os.environ.get("TRIES", "3"))
BATCH = int(os.environ.get("BATCH", "50"))
SENDERS = int(os.environ.get("SENDERS", "10"))
MAIL_URL = os.environ.get("MAIL_URL", "http://mail:8025/send")
NAME = os.environ.get("NAME") or socket.gethostname()
LOG_DIR = os.environ.get("LOG_DIR", "")

consumer = Consumer({
    "bootstrap.servers": "kafka:9092",
    "group.id": GROUP,
    "group.instance.id": NAME,          # static membership: a restarted worker gets its partitions straight back
    "enable.auto.commit": False,        # we commit ourselves: before or after sending (COMMIT)
    "auto.offset.reset": "earliest",    # a new group starts from the oldest event in the topic
    "session.timeout.ms": 10000,
})
dead_letters = Producer({"bootstrap.servers": "kafka:9092", "acks": "all"})
log_file = open(os.path.join(LOG_DIR, f"{NAME}.jsonl"), "a", encoding="utf-8") if LOG_DIR else None


def log(**entry) -> None:
    if log_file:
        log_file.write(json.dumps({"t": round(time.time(), 4), "worker": NAME, **entry}) + "\n")
        log_file.flush()


def park(msg, error: str, tries: int) -> None:
    """Move a message that can't be processed to the dead-letter topic, with why, and wait until Kafka has it."""
    dead_letters.produce(f"{TOPIC}.dlq", key=msg.key(), value=msg.value(),
                         headers={"error": error, "tries": str(tries), "from": f"{msg.topic()}/{msg.partition()}/{msg.offset()}"})
    dead_letters.flush(10)


def send(msg) -> dict:
    """Send one confirmation email. Returns how it went: tries, and whether it was parked."""
    event = json.loads(msg.value())
    body = json.dumps({"to": event["email"], "subject": f"Booked: {event['room']}",
                       "booking_id": event["booking_id"], "booked_at": event["created"]}).encode()
    headers = {"Content-Type": "application/json", "X-Sender": NAME}
    if KEYS:
        headers["Idempotency-Key"] = f"booking-{event['booking_id']}"
    tries, wait = 0, 0.2
    while True:
        tries += 1
        try:
            urllib.request.urlopen(urllib.request.Request(MAIL_URL, data=body, headers=headers), timeout=10).read()
            return {"tries": tries, "parked": False}
        except urllib.error.HTTPError as e:
            if 400 <= e.code < 500 and DLQ and tries >= TRIES:    # it will never work: park it, move on
                park(msg, f"HTTP {e.code}: {e.read().decode()}", tries)
                return {"tries": tries, "parked": True}
        except (urllib.error.URLError, OSError):
            pass                                                  # the mail service is down: try again later
        time.sleep(wait)
        wait = min(2.0, wait * 2)


def commit() -> str:
    try:
        consumer.commit(asynchronous=False)
        return "ok"
    except KafkaException as e:            # e.g. the group is rebalancing: the next owner reads the batch again
        return str(e.args[0])


def assigned(c, partitions) -> None:
    log(what="assigned", partitions=sorted(p.partition for p in partitions))


def revoked(c, partitions) -> None:
    log(what="revoked", partitions=sorted(p.partition for p in partitions))


def main() -> None:
    consumer.subscribe([TOPIC], on_assign=assigned, on_revoke=revoked)
    log(what="started", commit=COMMIT, keys=KEYS, dlq=DLQ, batch=BATCH, senders=SENDERS)
    with ThreadPoolExecutor(SENDERS) as pool:
        while True:
            batch = [m for m in consumer.consume(num_messages=BATCH, timeout=0.5) if not m.error()]
            if not batch:
                continue
            t0 = time.time()
            log(what="batch", n=len(batch), offsets=[[m.partition(), m.offset()] for m in batch])
            before = commit() if COMMIT == "before" else None
            results = list(pool.map(send, batch))      # SENDERS emails at a time, until the whole batch is done
            after = commit() if COMMIT == "after" else None
            log(what="done", n=len(batch), ms=round((time.time() - t0) * 1000, 1),
                tries=sum(r["tries"] for r in results), parked=sum(r["parked"] for r in results),
                commit=before or after)


if __name__ == "__main__":
    main()
