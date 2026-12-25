"""Back-pressure, the hard way: producers faster than the consumer, for long, on a topic that keeps events only for a
while (retention). Lag grows; past the retention time, Kafka deletes events nobody has read yet.

    python retention.py --topic slow-x --group slow-x --out /runs/retention/retention.json
The topic (one partition) is made by run_experiments.py with retention.ms (the run's --retention-s) and small segments
(Kafka deletes whole segment files, once their newest event is older than retention.ms). A producer writes --rate
events a second for --seconds; one consumer handles them one at a time, --work seconds each (so --consumer-rate at
most). Every --every seconds it samples: the log's first offset (what retention hasn't deleted), its end, and the
consumer's position. A jump in the offsets the consumer reads = events deleted before anyone read them.
"""
import argparse
import json
import threading
import time

from confluent_kafka import Consumer, Producer, TopicPartition

a = argparse.ArgumentParser()
a.add_argument("--topic", required=True)
a.add_argument("--group", required=True)
a.add_argument("--out", required=True)
a.add_argument("--rate", type=float, default=40)
a.add_argument("--seconds", type=float, default=60)
a.add_argument("--work", type=float, default=0.05)
a.add_argument("--retention-s", type=float, default=20)
a.add_argument("--every", type=float, default=0.5)
args = a.parse_args()
TP = TopicPartition(args.topic, 0)
total = int(args.rate * args.seconds)
read: list[int] = []
failed: list[str] = []
done = threading.Event()


def produce() -> None:
    p = Producer({"bootstrap.servers": "kafka:9092", "acks": "all", "linger.ms": 5})
    t0 = time.time()
    for i in range(total):
        p.produce(args.topic, key=f"room-{i % 100 + 1:03d}", value=json.dumps({"booking_id": i + 1}))
        p.poll(0)
        time.sleep(max(0.0, t0 + (i + 1) / args.rate - time.time()))
    p.flush(30)


def consume() -> None:
    try:
        read_events()
    except BaseException as e:                       # a dead consumer thread must not look like a slow one
        failed.append(repr(e))
        raise


def read_events() -> None:
    # The client fetches ahead into a local queue; kept tiny here, so "read" means read from the broker just now,
    # not minutes ago into memory (a big read-ahead would hide what retention deletes). With a queue that small,
    # librdkafka waits fetch.queue.backoff.ms (1 s by default) before fetching again, which halved this consumer's
    # speed in our first run; 10 ms lets it read at its own pace (--work).
    c = Consumer({"bootstrap.servers": "kafka:9092", "group.id": args.group, "auto.offset.reset": "earliest",
                  "enable.auto.commit": True, "queued.min.messages": 1, "queued.max.messages.kbytes": 1,
                  "max.partition.fetch.bytes": 1024, "fetch.queue.backoff.ms": 10})
    c.subscribe([args.topic])
    while not done.is_set():
        m = c.poll(0.2)
        if m is None or m.error():
            continue
        time.sleep(args.work)                        # the work: one event at a time
        read.append(m.offset())
    c.close()


producer, consumer = threading.Thread(target=produce), threading.Thread(target=consume)
t_start = time.time()
consumer.start()
producer.start()
watch = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "retention-watch"})
samples = []
while True:
    t = time.time() - t_start
    lo, hi = watch.get_watermark_offsets(TP, timeout=5, cached=False)
    pos = (read[-1] + 1) if read else 0
    samples.append({"t": round(t, 2), "first": lo, "end": hi, "position": pos, "lag": hi - max(pos, lo),
                    "read": len(read)})
    # done once every event has been written, and each one has been read or deleted
    finished = (not producer.is_alive() and hi >= total and max(pos, lo) >= hi) or failed
    if finished or t > args.seconds * 4:
        break
    time.sleep(args.every)
done.set()
producer.join()
consumer.join()

if failed or not read:
    raise SystemExit(f"the consumer failed: {failed or 'read nothing'}")
jumps = [(read[i - 1], read[i]) for i in range(1, len(read)) if read[i] != read[i - 1] + 1]
skipped = total - len(set(read))                  # written, never read: deleted first
out = {"rate": args.rate, "seconds": args.seconds, "work": args.work, "consumerRate": round(1 / args.work, 1),
       "retentionS": args.retention_s, "produced": total, "read": len(read), "deletedUnread": skipped,
       "jumps": [{"from": a, "to": b} for a, b in jumps], "firstJumpAtS": None, "samples": samples}
for s in samples:                                   # when the log's start first passed the consumer's position
    if s["first"] > s["position"]:
        out["firstJumpAtS"] = s["t"]
        break
with open(args.out, "w", encoding="utf-8") as f:
    json.dump(out, f, indent=1)
print(json.dumps({k: v for k, v in out.items() if k != "samples"}))
