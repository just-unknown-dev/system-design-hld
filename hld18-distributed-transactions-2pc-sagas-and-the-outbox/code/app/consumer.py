"""Consumers. Kafka delivers at least once (episode ten), so each one decides what a second copy of an event does.

    python consumer.py deposits --variant naive      --topic T --name N   take a deposit for every booking.created
    python consumer.py deposits --variant idempotent --topic T --name N   ... but skip an event it has already handled
        [--answer-topic T2]   and answer with deposit.taken / deposit.declined through the deposits outbox
    python consumer.py bookings --topic T2 --name N    confirm or cancel the booking (the choreographed saga's last step)

Offsets are committed after the work is saved, one message at a time: a crash in between means the event comes again.
One partition per topic, assigned by hand (no group rebalances to wait for between kills).
"""
import argparse
import json
import signal

import psycopg
from confluent_kafka import Consumer, TopicPartition
from psycopg.types.json import Jsonb

from common import BOOKINGS_DB, DEPOSITS_DB, KAFKA, declined, say

INSERT_DEPOSIT = ("INSERT INTO deposits (booking_id, amount_cents, status, event_id, kafka_offset, taken_by)"
                  " VALUES (%s, %s, %s, %s, %s, %s)")
stopping = False


def take_deposit_naive(db: psycopg.Connection, event: dict, offset: int, me: str) -> bool:
    status = "declined" if declined(event["booking_id"]) else "taken"
    with db.transaction():
        db.execute(INSERT_DEPOSIT, (event["booking_id"], event["deposit_cents"], status, event["event_id"], offset, me))
    return True


def take_deposit_idempotent(db: psycopg.Connection, event: dict, offset: int, me: str,
                            answer_topic: str | None = None) -> bool:
    status = "declined" if declined(event["booking_id"]) else "taken"
    with db.transaction():   # the memory of this event and its effect: saved together, or not at all
        first_time = db.execute("INSERT INTO processed_events (consumer, event_id) VALUES (%s, %s)"
                                " ON CONFLICT DO NOTHING", (me, event["event_id"])).rowcount == 1
        if not first_time:
            return False     # handled before: a duplicate, skip it
        db.execute(INSERT_DEPOSIT, (event["booking_id"], event["deposit_cents"], status, event["event_id"], offset, me))
        if answer_topic:     # the choreographed saga: tell the bookings service, through our own outbox
            answer_id = f"deposit.{status}/{event['booking_id']}"
            db.execute("INSERT INTO outbox (event_id, topic, key, payload) VALUES (%s, %s, %s, %s)",
                       (answer_id, answer_topic, str(event["booking_id"]),
                        Jsonb({"event_id": answer_id, "type": f"deposit.{status}", "booking_id": event["booking_id"]})))
    return True


def settle_booking(db: psycopg.Connection, event: dict) -> bool:
    """The bookings service hears the answer: confirm the booking, or cancel it (the compensation).
    Idempotent by its WHERE: only a pending booking changes, so a second copy changes nothing."""
    new = "confirmed" if event["type"] == "deposit.taken" else "cancelled"
    with db.transaction():
        return db.execute("UPDATE bookings SET status = %s WHERE id = %s AND status = 'pending'",
                          (new, event["booking_id"])).rowcount == 1


def stop(*_):
    global stopping
    stopping = True


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("role", choices=["deposits", "bookings"])
    a.add_argument("--variant", choices=["naive", "idempotent"], default="idempotent")
    a.add_argument("--topic", required=True)
    a.add_argument("--name", required=True, help="the consumer group, and the name on its deposits")
    a.add_argument("--answer-topic")
    args = a.parse_args()
    signal.signal(signal.SIGTERM, stop)
    db = psycopg.connect(DEPOSITS_DB if args.role == "deposits" else BOOKINGS_DB, autocommit=True)
    kafka = Consumer({"bootstrap.servers": KAFKA, "group.id": args.name, "enable.auto.commit": False,
                      "auto.offset.reset": "earliest"})
    kafka.assign([TopicPartition(args.topic, 0)])   # from the group's committed offset (or the start)
    say("ready")
    while not stopping:
        msg = kafka.poll(0.1)
        if msg is None or msg.error():
            continue
        event = json.loads(msg.value())
        if args.role == "bookings":
            settle_booking(db, event)
        elif args.variant == "naive":
            take_deposit_naive(db, event, msg.offset(), args.name)
        else:
            take_deposit_idempotent(db, event, msg.offset(), args.name, args.answer_topic)
        # A crash here: the deposit is saved, the offset isn't: Kafka sends this event again
        kafka.commit(message=msg, asynchronous=False)
    kafka.close()
