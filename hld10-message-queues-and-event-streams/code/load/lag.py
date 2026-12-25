"""Samples a consumer group's lag every EVERY seconds (0.25): for each partition, the log's end offset (how many events
it holds) minus the group's committed offset (how far the group says it is done). That's Kafka's own definition of
lag, the LAG column of kafka-consumer-groups.sh. Also how many members the group has, and their partitions.

    python lag.py --topic bookings-x --group emails-x --out /runs/burst/x-lag.csv [--expect 2000] [--seconds 120]
Stops after --seconds, or once the topic holds --expect events and the lag has been 0 for --settle seconds.
"""
import argparse
import csv
import time

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient

a = argparse.ArgumentParser()
a.add_argument("--topic", required=True)
a.add_argument("--group", required=True)
a.add_argument("--out", required=True)
a.add_argument("--every", type=float, default=0.25)
a.add_argument("--seconds", type=float, default=300)
a.add_argument("--expect", type=int, default=0)
a.add_argument("--settle", type=float, default=2.0)
args = a.parse_args()

admin = AdminClient({"bootstrap.servers": "kafka:9092"})
ends = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "lag-sampler"})   # never subscribes: only asks
partitions = sorted(admin.list_topics(args.topic, timeout=10).topics[args.topic].partitions)
# On a fresh broker, the topic where groups keep their offsets (__consumer_offsets) is only made when a group first
# asks for its coordinator; asking for our own (never-used) group's offsets first makes sure it's there and ready.
for _ in range(60):
    try:
        ends.committed([TopicPartition(args.topic, p) for p in partitions], timeout=5)
        break
    except KafkaException:
        time.sleep(0.5)


def committed() -> dict[int, int]:
    req = ConsumerGroupTopicPartitions(args.group, [TopicPartition(args.topic, p) for p in partitions])
    got = admin.list_consumer_group_offsets([req])[args.group].result(10)
    return {tp.partition: tp.offset for tp in got.topic_partitions}


def members() -> tuple[int, str]:
    d = admin.describe_consumer_groups([args.group])[args.group].result(10)
    parts = sorted("".join(str(tp.partition) for tp in sorted(m.assignment.topic_partitions, key=lambda x: x.partition))
                   or "-" for m in d.members)
    return len(d.members), " ".join(parts)


with open(args.out, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f, lineterminator="\n")
    w.writerow(["t", *(f"end{p}" for p in partitions), *(f"done{p}" for p in partitions), "lag", "members",
                "assignment"])
    t_start, zero_since, i = time.time(), None, 0
    n, assignment = 0, ""
    while True:
        t = time.time()
        try:
            end = {p: ends.get_watermark_offsets(TopicPartition(args.topic, p), timeout=5, cached=False)[1]
                   for p in partitions}
            done = committed()
            if i % 4 == 0:                                                # the members once a second
                n, assignment = members()
        except KafkaException as e:     # e.g. the group's coordinator is moving: skip this sample
            print(f"skipped a sample: {e}", flush=True)
            if t - t_start >= args.seconds:
                break
            time.sleep(args.every)
            continue
        # a partition the group has never committed counts from its first event (offset 0 here)
        lag = sum(end[p] - max(0, done.get(p, -1)) for p in partitions)
        w.writerow([f"{t:.3f}", *(end[p] for p in partitions), *(done.get(p, -1) for p in partitions), lag, n,
                    assignment])
        f.flush()
        i += 1
        if args.expect and sum(end.values()) >= args.expect and lag == 0:
            zero_since = zero_since or t
            if t - zero_since >= args.settle:
                break
        else:
            zero_since = None
        if t - t_start >= args.seconds:
            break
        time.sleep(max(0.0, args.every - (time.time() - t)))
