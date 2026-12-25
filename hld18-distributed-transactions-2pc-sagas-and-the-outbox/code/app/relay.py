"""The outbox relay: publishes a database's unsent outbox rows to Kafka, then marks them sent.

    python relay.py --db bookings    (or --db deposits: the deposits service's own outbox, in the choreographed saga)

It polls (a few times a second when there's nothing to do). Debezium does the same job by reading the database's
write-ahead log instead of polling (change data capture). Either way, a relay that dies after Kafka has the events,
but before it marks them sent, sends them again when it restarts: at least once, never zero times.
"""
import argparse
import signal
import time

import psycopg
from confluent_kafka import KafkaException, Producer

from common import BOOKINGS_DB, DEPOSITS_DB, producer_config, say, to_json

BATCH = 100        # rows per round trip
IDLE_S = 0.02      # how long to wait when the outbox is empty
stopping = False


def relay_once(db: psycopg.Connection, kafka: Producer) -> int:
    def delivered(err, msg):
        if err:
            raise KafkaException(err)
    with db.transaction():
        rows = db.execute("SELECT id, topic, key, payload FROM outbox WHERE sent_at IS NULL"
                          " ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED", (BATCH,)).fetchall()
        if not rows:
            return 0
        for _id, topic, key, payload in rows:
            kafka.produce(topic, key=key, value=to_json(payload), on_delivery=delivered)
        kafka.flush()      # Kafka has every one of them now
        # A crash here: Kafka has the events, but the outbox still says unsent: they'll be sent again
        db.execute("UPDATE outbox SET sent_at = clock_timestamp() WHERE id = ANY(%s)", ([r[0] for r in rows],))
    return len(rows)


def stop(*_):
    global stopping
    stopping = True


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--db", choices=["bookings", "deposits"], default="bookings")
    args = a.parse_args()
    signal.signal(signal.SIGTERM, stop)   # a polite stop (the drain at the end of a run); a crash is SIGKILL
    db = psycopg.connect(BOOKINGS_DB if args.db == "bookings" else DEPOSITS_DB, autocommit=True)
    kafka = Producer(producer_config())
    kafka.list_topics(timeout=10)
    say("ready")
    while not stopping:
        if relay_once(db, kafka) == 0:
            time.sleep(IDLE_S)
