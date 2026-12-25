"""Ordering: does each room's history come out in the order it went in?

--rooms rooms each get --events events, in order (1 = booked, then changes, the last = cancelled), each room's
events one after another, into a topic with 3 partitions: with the room as the key (--keyed), or with no key (Kafka's
client then picks a partition at random for each event; sticky partitioning off, see below). Then --consumers
consumers in one group read them all. Each handles its events one at a time, a few milliseconds of work each (seeded),
or --threads at a time.
Counts, for each room, the pairs of its events that were handled in the wrong order.

    python ordering.py --topic rooms-x --group calendar-x --keyed --out /runs/ordering/keyed-1.json
"""
import argparse
import json
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from confluent_kafka import Consumer, Producer

a = argparse.ArgumentParser()
a.add_argument("--topic", required=True)
a.add_argument("--group", required=True)
a.add_argument("--out", required=True)
a.add_argument("--keyed", action="store_true")
a.add_argument("--rooms", type=int, default=50)
a.add_argument("--events", type=int, default=10)
a.add_argument("--consumers", type=int, default=3)
a.add_argument("--threads", type=int, default=1)
a.add_argument("--seed", type=int, default=1)
args = a.parse_args()
TOTAL = args.rooms * args.events

# ---------------------------------------------------------------- read them with a group of consumers
handled, lock, stop = [], threading.Lock(), threading.Event()
owned: dict[str, list] = {}                          # each consumer's partitions right now


def handle(event: dict, msg, name: str, rng: random.Random) -> None:
    time.sleep(rng.uniform(0.001, 0.004))          # the work: a few milliseconds
    with lock:
        handled.append({"t": time.time(), "room": event["room"], "seq": event["seq"], "consumer": name,
                        "partition": msg.partition(), "offset": msg.offset()})
        if len(handled) >= TOTAL:
            stop.set()


def consume(i: int) -> None:
    name, rng = f"consumer-{i + 1}", random.Random(args.seed * 100 + i)
    c = Consumer({"bootstrap.servers": "kafka:9092", "group.id": args.group, "auto.offset.reset": "earliest"})
    c.subscribe([args.topic], on_assign=lambda _, ps: owned.__setitem__(name, [p.partition for p in ps]),
                on_revoke=lambda _, ps: owned.__setitem__(name, []))
    pool = ThreadPoolExecutor(args.threads) if args.threads > 1 else None
    while not stop.is_set():
        batch = [m for m in c.consume(num_messages=50, timeout=0.2) if not m.error()]
        if pool:                                      # several at a time: they finish in any order
            list(pool.map(lambda m: handle(json.loads(m.value()), m, name, rng), batch))
        else:                                         # one at a time, in the order the partition gave them
            for m in batch:
                handle(json.loads(m.value()), m, name, rng)
    c.close()


threads = [threading.Thread(target=consume, args=(i,)) for i in range(args.consumers)]
for t in threads:
    t.start()
# the group settles first (every partition has its consumer), then the events arrive
while sorted(p for ps in owned.values() for p in ps) != [0, 1, 2] or len(owned) < min(3, args.consumers):
    time.sleep(0.1)
time.sleep(1)

# ---------------------------------------------------------------- write every room's history, in order
# In real life a room's events are written at different moments (booked today, changed tomorrow); here they're
# written in one go, so the client's "sticky" partitioning (events with no key go to one partition for a few ms) is
# switched off: with no key, each event goes to a partition picked at random, as it would over days.
producer = Producer({"bootstrap.servers": "kafka:9092", "acks": "all", "enable.idempotence": True,
                     "sticky.partitioning.linger.ms": 0})
for r in range(1, args.rooms + 1):              # room by room: each room's history in a row (a busy room's morning)
    for seq in range(1, args.events + 1):
        room = f"room-{r:03d}"
        what = "booked" if seq == 1 else "cancelled" if seq == args.events else "changed"
        producer.produce(args.topic, key=room if args.keyed else None,
                         value=json.dumps({"room": room, "seq": seq, "what": what}))
        producer.poll(0)
producer.flush(30)
stop.wait(120)
stop.set()
for t in threads:
    t.join()

# ---------------------------------------------------------------- count what came out of order
by_room: dict[str, list] = {}
for h in sorted(handled, key=lambda h: h["t"]):
    by_room.setdefault(h["room"], []).append(h)
pairs = after_newer = 0
rooms_hit = set()
for room, hs in by_room.items():
    seqs = [h["seq"] for h in hs]
    for i in range(len(seqs)):
        later = sum(1 for j in range(i + 1, len(seqs)) if seqs[j] < seqs[i])
        pairs += later
        if any(seqs[k] > seqs[i] for k in range(i)):
            after_newer += 1                           # handled after a newer event of the same room
        if later:
            rooms_hit.add(room)
partitions_per_room = {room: len({h["partition"] for h in hs}) for room, hs in by_room.items()}
sample = sorted(by_room, key=lambda r: -sum(1 for i, h in enumerate(by_room[r])
                                            for k in by_room[r][i + 1:] if k["seq"] < h["seq"]))[0]
out = {"keyed": args.keyed, "rooms": args.rooms, "events": args.events, "total": TOTAL, "handled": len(handled),
       "consumers": args.consumers, "threads": args.threads, "seed": args.seed,
       "pairsOutOfOrder": pairs, "pairsPossible": args.rooms * args.events * (args.events - 1) // 2,
       "eventsAfterNewer": after_newer, "roomsOutOfOrder": len(rooms_hit),
       "roomsInOnePartition": sum(1 for v in partitions_per_room.values() if v == 1),
       "sampleRoom": sample,
       "sample": [{k: h[k] for k in ("seq", "partition", "offset", "consumer")} for h in by_room[sample]],
       "firstRoom": [{k: h[k] for k in ("seq", "partition", "offset", "consumer")} for h in by_room.get("room-001", [])]}
with open(args.out, "w", encoding="utf-8") as f:
    json.dump(out, f, indent=1)
print(json.dumps({k: v for k, v in out.items() if k not in ("sample", "firstRoom")}))
