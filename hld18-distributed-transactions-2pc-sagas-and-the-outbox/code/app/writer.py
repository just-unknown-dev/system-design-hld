"""The bookings service's write path, three ways. It takes booking requests one after another, as fast as it can,
until it's killed (chaos.py kills it at random moments, with SIGKILL: no warning, no cleanup):

    python writer.py db-first    --topic T   save the booking, then publish booking.created to Kafka  (a dual write)
    python writer.py kafka-first --topic T   publish first, then save the booking                     (a dual write)
    python writer.py outbox      --topic T   save the booking and its event in one transaction; relay.py publishes

Every booking starts 'pending': it waits for its deposit (the deposits service reacts to booking.created).
"""
import argparse

import psycopg
from confluent_kafka import KafkaException, Producer
from psycopg.types.json import Jsonb

from common import BOOKINGS_DB, booking_event, producer_config, say, slot, to_json

INSERT_BOOKING = ("INSERT INTO bookings (id, room_name, during, booked_by, status)"
                  " VALUES (%s, %s, tsrange(%s, %s), 'writer', 'pending')")
INSERT_EVENT = "INSERT INTO outbox (event_id, topic, key, payload) VALUES (%s, %s, %s, %s)"


def publish(kafka: Producer, topic: str, key: str, event: dict) -> None:
    """Send one event and wait until Kafka has it (or raise)."""
    def delivered(err, msg):
        if err:
            raise KafkaException(err)
    kafka.produce(topic, key=key, value=to_json(event), on_delivery=delivered)
    kafka.flush()


def save_then_publish(db: psycopg.Connection, kafka: Producer, topic: str, n: int) -> None:
    room, start, end = slot(n)
    event_id, event = booking_event(n, room, start)
    with db.transaction():
        db.execute(INSERT_BOOKING, (n, room, start, end))
    # A crash here: the booking is saved, and its event is never sent
    publish(kafka, topic, str(n), event)


def publish_then_save(db: psycopg.Connection, kafka: Producer, topic: str, n: int) -> None:
    room, start, end = slot(n)
    event_id, event = booking_event(n, room, start)
    publish(kafka, topic, str(n), event)
    # A crash here: the event is out, for a booking that's never saved
    with db.transaction():
        db.execute(INSERT_BOOKING, (n, room, start, end))


def save_with_outbox(db: psycopg.Connection, topic: str, n: int) -> None:
    room, start, end = slot(n)
    event_id, event = booking_event(n, room, start)
    with db.transaction():   # one local transaction: both rows, or neither
        db.execute(INSERT_BOOKING, (n, room, start, end))
        db.execute(INSERT_EVENT, (event_id, topic, str(n), Jsonb(event)))


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("mode", choices=["db-first", "kafka-first", "outbox"])
    a.add_argument("--topic", required=True)
    args = a.parse_args()
    db = psycopg.connect(BOOKINGS_DB, autocommit=True)   # transactions are explicit: `with db.transaction()`
    kafka = None
    if args.mode != "outbox":
        kafka = Producer(producer_config())
        kafka.list_topics(args.topic, timeout=10)         # connected to Kafka before we say we're ready
    say("ready")
    while True:
        n = db.execute("SELECT nextval('request_seq')").fetchone()[0]   # the next booking request
        if args.mode == "db-first":
            save_then_publish(db, kafka, args.topic, n)
        elif args.mode == "kafka-first":
            publish_then_save(db, kafka, args.topic, n)
        else:
            save_with_outbox(db, args.topic, n)
