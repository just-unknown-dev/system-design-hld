"""A queue vs a log: what's left for a second reader after the first one has taken everything?

    python queue_vs_log.py --topic bookings-x --out /runs/replay/replay.json
The queue: the topic's events pushed onto a Redis list (a plain queue: LPUSH in, BRPOP out). The email worker pops
them all; then analytics looks: the list is empty, the events are gone.
The log: the same events in Kafka, already read by the email workers' group. A new group, analytics, starts at
offset 0 and reads every one of them again: reading doesn't delete anything; each group keeps its own place.
"""
import argparse
import json
import time

import redis
from confluent_kafka import Consumer, TopicPartition

a = argparse.ArgumentParser()
a.add_argument("--topic", required=True)
a.add_argument("--out", required=True)
args = a.parse_args()

# ---------------------------------------------------------------- the log: a new group reads from the start
analytics = Consumer({"bootstrap.servers": "kafka:9092", "group.id": f"analytics-{args.topic}",
                      "auto.offset.reset": "earliest", "enable.auto.commit": False})
meta = analytics.list_topics(args.topic, timeout=10).topics[args.topic]
offsets = {p: analytics.get_watermark_offsets(TopicPartition(args.topic, p), timeout=5) for p in meta.partitions}
total = sum(hi for lo, hi in offsets.values())
analytics.subscribe([args.topic])
events, first_offsets, t0 = [], {}, time.time()
while len(events) < total and time.time() - t0 < 60:
    for m in analytics.consume(num_messages=500, timeout=0.5):
        if not m.error():
            events.append(json.loads(m.value()))
            first_offsets.setdefault(m.partition(), m.offset())
analytics.close()
log = {"partitions": {str(p): {"first": lo, "end": hi} for p, (lo, hi) in sorted(offsets.items())},
       "inTopic": total, "readAgain": len(events), "firstOffsetRead": {str(k): v for k, v in sorted(first_offsets.items())},
       "seconds": round(time.time() - t0, 3)}

# ---------------------------------------------------------------- the queue: the same events through a Redis list
r = redis.Redis(host="redis")
r.delete("emails")
for e in events:
    r.lpush("emails", json.dumps(e))
pushed = r.llen("emails")
popped = 0
while r.brpop("emails", timeout=1):               # the email worker takes each one: BRPOP removes it
    popped += 1
left = r.llen("emails")
second = 0
while r.brpop("emails", timeout=1):               # analytics comes later: nothing left to read
    second += 1
queue = {"pushed": pushed, "workerTook": popped, "leftAfter": left, "analyticsGot": second}

out = {"log": log, "queue": queue}
with open(args.out, "w", encoding="utf-8") as f:
    json.dump(out, f, indent=1)
print(json.dumps(out))
