"""Writes booking events straight into a Kafka topic, the same events the booking service publishes (for the runs
that don't need the HTTP side: the crash tests, the poison message, the replay, retention).

    python produce.py --topic bookings-x --count 600 [--rate 0] [--poison 40] [--first-id 1]
--rate 0 writes them as fast as Kafka takes them; --poison N gives event N a broken address (no "@").
Every event is keyed by its room, like the booking service's.
"""
import argparse
import json
import time

from confluent_kafka import Producer

a = argparse.ArgumentParser()
a.add_argument("--topic", required=True)
a.add_argument("--count", type=int, required=True)
a.add_argument("--rate", type=float, default=0)
a.add_argument("--poison", type=int, nargs="*", default=[])
a.add_argument("--first-id", type=int, default=1)
args = a.parse_args()

producer = Producer({"bootstrap.servers": "kafka:9092", "acks": "all", "enable.idempotence": True})
t0 = time.time()
for i in range(args.count):
    booking_id = args.first_id + i
    room = f"room-{i % 100 + 1:03d}"
    event = {"booking_id": booking_id, "room": room, "start": f"2027-01-04T{i // 100 % 24:02d}:00",
             "email": "no-at-sign.example.com" if i in args.poison else f"guest-{booking_id}@example.com",
             "created": time.time()}
    producer.produce(args.topic, key=room, value=json.dumps(event))
    producer.poll(0)
    if args.rate:
        time.sleep(max(0.0, t0 + (i + 1) / args.rate - time.time()))
left = producer.flush(30)
print(json.dumps({"topic": args.topic, "produced": args.count, "notDelivered": left,
                  "seconds": round(time.time() - t0, 3)}))
