"""The lab: runs HLD18's processes and kills them at random moments, the way a crash would (SIGKILL: no warning, no
cleanup), then counts what was left inconsistent. Runs inside the `lab` container (see run_experiments.py):

    python chaos.py dual   --mode db-first --seed 1 --kills 100 --out F   the dual write (or --mode kafka-first)
    python chaos.py outbox --seed 1 --kills 100 --out F   the outbox: writer and relay killed; then two consumers
                                                         (naive, idempotent) of the same topic, killed too
    python chaos.py saga   --mode saga --seed 1 --requests 1000 --out F   the orchestrated saga (none / compensate / saga)
    python chaos.py choreo --seed 1 --kills 60 --out F    the choreographed saga: five processes, all killed

Each process is started again after every kill (as a supervisor would restart it). Kill moments are random but seeded.
"""
import argparse
import json
import os
import queue
import random
import signal
import subprocess
import sys
import threading
import time
from collections import Counter, defaultdict
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from common import BOOKINGS_DB, DEPOSITS_DB, KAFKA, declined

APP = Path(__file__).resolve().parent
MAX_LIFE_S = 0.5     # after it says "ready", a process works for a random 0–0.5 s before it's killed


class Victim:
    """One process, started over and over. Each life: start it, wait for its 'ready' line, let it work for a random
    moment, then SIGKILL it. Every life is recorded (how long it took to get ready, how long it worked)."""

    def __init__(self, name: str, args: list[str], seed: int) -> None:
        self.name, self.args, self.max_life = name, args, MAX_LIFE_S
        self.rng = random.Random(f"{seed}:{name}")
        self.lives: list[dict] = []
        self.finished = False
        self.recovered: list[int] = []     # the saga's "recovered N" line, one per life that printed it

    def life(self, kill: bool, until=None) -> dict:
        t = time.time()
        p = subprocess.Popen([sys.executable, "-u", *self.args], cwd=APP, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True)
        lines: queue.Queue = queue.Queue()
        tail: list[str] = []

        def read():
            for line in p.stdout:
                tail.append(line.rstrip())
                del tail[:-5]
                if line.startswith("recovered "):
                    self.recovered.append(int(line.split()[1]))
                lines.put(line.strip())
            lines.put(None)
        reader = threading.Thread(target=read, daemon=True)
        reader.start()
        ready = None
        while ready is None:
            line = lines.get(timeout=60)
            if line == "ready":
                ready = time.time()
            elif line is None:
                break
        rec = {"readyS": round(ready - t, 3) if ready else None, "killed": False}
        if ready and kill:
            work = self.rng.uniform(0, self.max_life)
            rec["planS"] = round(work, 3)
            end = ready + work
            while time.time() < end and p.poll() is None:
                time.sleep(min(0.005, max(0.0, end - time.time())))
            if p.poll() is None:
                os.kill(p.pid, signal.SIGKILL)   # a crash: no goodbye
                rec["killed"] = True
        elif ready:
            while p.poll() is None and not (until and until()):
                time.sleep(0.1)
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)     # a polite stop at the end of the run
        p.wait()
        reader.join(timeout=10)                   # every line it printed has been read
        rec["exit"], rec["workedS"] = p.returncode, round(time.time() - (ready or t), 3)
        if "finished" in tail:
            self.finished = True
        if p.returncode not in (0, -9, -15):
            rec["tail"] = tail
        self.lives.append(rec)
        return rec

    def chaos(self, kills: int) -> None:
        for _ in range(kills):
            self.life(kill=True)
            if self.finished:
                break

    def summary(self) -> dict:
        ready = sorted(x["readyS"] for x in self.lives if x["readyS"])
        return {"lives": len(self.lives), "kills": sum(1 for x in self.lives if x["killed"]),
                "readyMedS": ready[len(ready) // 2] if ready else None,
                "workedS": round(sum(x["workedS"] for x in self.lives), 2),
                "errors": [x for x in self.lives if "tail" in x][:3],
                "recovered": self.recovered,
                # every life: seconds to get ready, seconds it worked, killed or not (for a strip of its lives)
                "detail": [[x["readyS"], x["workedS"], int(x["killed"])] for x in self.lives]}


def when(check, every: float = 0.5) -> threading.Event:
    """An event that's set once check() is true (checked every `every` seconds by one thread)."""
    done = threading.Event()

    def watch():
        while not check():
            time.sleep(every)
        done.set()
    threading.Thread(target=watch, daemon=True).start()
    return done


def run_together(victims: list[Victim], kills: int) -> None:
    threads = [threading.Thread(target=v.chaos, args=(kills,)) for v in victims]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def make_topics(*names: str) -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA})
    for f in admin.create_topics([NewTopic(n, num_partitions=1, replication_factor=1) for n in names]).values():
        try:
            f.result()
        except Exception as e:  # already there
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise
    while True:   # until every broker knows them (here: the one)
        topics = admin.list_topics(timeout=10).topics
        if all(n in topics and topics[n].error is None for n in names):
            return
        time.sleep(0.2)


def read_topic(topic: str) -> list[dict]:
    """Every event in the topic, from the first offset to the last."""
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"check-{time.time_ns()}", "enable.auto.commit": False})
    low, high = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    c.assign([TopicPartition(topic, 0, low)])
    out = []
    while out[-1]["offset"] < high - 1 if out else high > low:
        msg = c.poll(1.0)
        if msg is not None and not msg.error():
            out.append({"offset": msg.offset(), **json.loads(msg.value())})
    c.close()
    return out


def caught_up(group: str, topic: str) -> bool:
    """Has this consumer group committed every event in the topic?"""
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": group, "enable.auto.commit": False})
    try:
        _, high = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
        done = c.committed([TopicPartition(topic, 0)], timeout=10)[0].offset
        return done >= high
    finally:
        c.close()


def one(url: str, query: str, args=()):
    with psycopg.connect(url) as c:
        return c.execute(query, args).fetchall()


def unsent(url: str) -> int:
    return one(url, "SELECT count(*) FROM outbox WHERE sent_at IS NULL")[0][0]


def topic_vs_bookings(topic: str) -> dict:
    events = read_topic(topic)
    ids = [e["booking_id"] for e in events]
    saved = {r[0] for r in one(BOOKINGS_DB, "SELECT id FROM bookings")}
    counts = Counter(ids)
    lost = sorted(saved - set(ids))
    ghosts = sorted(set(ids) - saved)
    dup_offsets = [e["offset"] for e in events if counts[e["booking_id"]] > 1]
    # duplicates come in runs (a relay re-sends a whole batch after a restart): count the runs too
    seen, runs, in_run = set(), 0, False
    for e in events:
        again = e["booking_id"] in seen
        if again and not in_run:
            runs += 1
        in_run = again
        seen.add(e["booking_id"])
    return {"bookings": len(saved), "events": len(events), "distinctEvents": len(counts),
            "lost": len(lost), "lostIds": lost[:50], "ghosts": len(ghosts), "ghostIds": ghosts[:50],
            "duplicates": len(ids) - len(counts), "duplicateRuns": runs, "duplicateOffsetsSample": dup_offsets[:20]}


def outcomes(taken_by: str) -> dict:
    """Every booking's end state against its deposits (taken ones only count as money taken)."""
    status = dict(one(BOOKINGS_DB, "SELECT id, status FROM bookings"))
    taken = Counter(r[0] for r in one(DEPOSITS_DB, "SELECT booking_id FROM deposits WHERE status = 'taken'"
                                                   " AND taken_by = %s", (taken_by,)))
    c = Counter()
    for n in set(status) | set(taken):
        s, t = status.get(n, "missing"), taken.get(n, 0)
        if t >= 2:
            c["doubleDeposit"] += 1
        elif s == "confirmed" and t == 1:
            c["confirmedWithDeposit"] += 1
        elif s == "cancelled" and t == 0:
            c["cancelledNoDeposit"] += 1
        elif s in ("pending", "confirmed") and t == 0:
            c["heldWithoutDeposit"] += 1
            c["heldDeclined" if declined(n) else "heldNotDeclined"] += 1   # a declined card, or a crash
        elif s == "pending" and t == 1:
            c["pendingWithDeposit"] += 1
        else:
            c["depositWithoutBooking"] += 1
    c["pending"] = sum(1 for s in status.values() if s == "pending")
    bad = ("doubleDeposit", "heldWithoutDeposit", "pendingWithDeposit", "depositWithoutBooking")
    return {**{k: c.get(k, 0) for k in ("confirmedWithDeposit", "cancelledNoDeposit", *bad, "pending",
                                        "heldDeclined", "heldNotDeclined")},
            "halfDone": sum(c.get(k, 0) for k in bad), "bookings": len(status),
            "declinedByRule": sum(1 for n in status if declined(n))}


# ------------------------------------------------------------------------------------------------- experiments
def dual(mode: str, seed: int, kills: int) -> dict:
    topic = f"dual-{mode}-{seed}"
    make_topics(topic)
    w = Victim("writer", ["writer.py", mode, "--topic", topic], seed)
    t = time.time()
    w.chaos(kills)
    return {"mode": mode, "seed": seed, "topic": topic, "seconds": round(time.time() - t, 1),
            "writer": w.summary(), **topic_vs_bookings(topic)}


def deposits_check(name: str, topic_events: list[dict]) -> dict:
    rows = one(DEPOSITS_DB, "SELECT booking_id, event_id, kafka_offset, status FROM deposits WHERE taken_by = %s",
               (name,))
    per_booking = defaultdict(list)
    for b, e, off, s in rows:
        per_booking[b].append((off, s))
    doubles = {b: v for b, v in per_booking.items() if len(v) > 1}
    redelivered = sum(1 for v in doubles.values() if len({o for o, _ in v}) < len(v))   # one offset handled twice
    from_topic = sum(1 for v in doubles.values() if len({o for o, _ in v}) > 1)            # two copies in the topic
    events = {e["booking_id"] for e in topic_events}
    return {"rows": len(rows), "bookingsHandled": len(per_booking), "bookingsInTopic": len(events),
            "missed": len(events - set(per_booking)),
            "doubleBookings": len(doubles), "doubleTaken": sum(1 for v in doubles.values()
                                                               if sum(1 for _, s in v if s == "taken") > 1),
            "extraRows": len(rows) - len(per_booking),
            "doublesFromRedelivery": redelivered, "doublesFromTopicDuplicates": from_topic}


def outbox(seed: int, kills: int) -> dict:
    topic = f"outbox-{seed}"
    make_topics(topic)
    writer = Victim("writer", ["writer.py", "outbox", "--topic", topic], seed)
    relay = Victim("relay", ["relay.py", "--db", "bookings"], seed)
    t = time.time()
    run_together([writer, relay], kills)
    chaos_s = time.time() - t
    left = unsent(BOOKINGS_DB)
    relay.life(kill=False, until=when(lambda: unsent(BOOKINGS_DB) == 0).is_set)   # drain: the relay, unharmed
    check = topic_vs_bookings(topic)
    events = read_topic(topic)
    # Two consumers of the same topic, each with its own group and killed at random too
    names = {"naive": f"deposits-naive-{seed}", "idempotent": f"deposits-idempotent-{seed}"}
    cons = {v: Victim(f"consumer-{v}", ["consumer.py", "deposits", "--variant", v, "--topic", topic,
                                        "--name", names[v]], seed) for v in names}
    t2 = time.time()
    run_together(list(cons.values()), kills)
    for v, c in cons.items():
        c.life(kill=False, until=when(lambda g=names[v]: caught_up(g, topic)).is_set)
    return {"seed": seed, "topic": topic, "chaosS": round(chaos_s, 1), "unsentAfterChaos": left,
            "writer": writer.summary(), "relay": relay.summary(), **check,
            "consumersS": round(time.time() - t2, 1),
            "consumers": {v: {**cons[v].summary(), **deposits_check(names[v], events)} for v in names}}


def saga(mode: str, seed: int, requests: int) -> dict:
    s = Victim("saga", ["saga.py", mode, "--requests", str(requests)], seed)
    t = time.time()
    while not s.finished:
        s.life(kill=True)
    before = outcomes(mode)
    s.finished = False
    s.life(kill=False)                     # one more start, unharmed: the saga's recovery runs here
    return {"mode": mode, "seed": seed, "requests": requests, "seconds": round(time.time() - t, 1),
            "process": s.summary(), "beforeRecovery": before, "after": outcomes(mode)}


def choreo(seed: int, kills: int) -> dict:
    bookings_topic, deposits_topic = f"choreo-bookings-{seed}", f"choreo-deposits-{seed}"
    make_topics(bookings_topic, deposits_topic)
    group_d, group_b = f"choreo-deposits-{seed}", f"choreo-bookings-{seed}"
    vs = [Victim("writer", ["writer.py", "outbox", "--topic", bookings_topic], seed),
          Victim("relay-bookings", ["relay.py", "--db", "bookings"], seed),
          Victim("deposits", ["consumer.py", "deposits", "--variant", "idempotent", "--topic", bookings_topic,
                              "--name", group_d, "--answer-topic", deposits_topic], seed),
          Victim("relay-deposits", ["relay.py", "--db", "deposits"], seed),
          Victim("bookings", ["consumer.py", "bookings", "--topic", deposits_topic, "--name", group_b], seed)]
    t = time.time()
    run_together(vs, kills)
    chaos_s = time.time() - t
    mid = outcomes(group_d)                # the moment the chaos stops: still settling
    # drain: everyone but the writer runs, unharmed, until all is said and done
    def settled():
        return (unsent(BOOKINGS_DB) == 0 and unsent(DEPOSITS_DB) == 0 and caught_up(group_d, bookings_topic)
                and caught_up(group_b, deposits_topic))
    done = when(settled)
    drains = [threading.Thread(target=v.life, kwargs={"kill": False, "until": done.is_set}) for v in vs[1:]]
    for d in drains:
        d.start()
    for d in drains:
        d.join()
    return {"seed": seed, "chaosS": round(chaos_s, 1), "settleS": round(time.time() - t - chaos_s, 1),
            "processes": {v.name: v.summary() for v in vs}, "atChaosEnd": mid, "after": outcomes(group_d),
            "bookingsTopic": topic_vs_bookings(bookings_topic),
            "depositsTopicEvents": len(read_topic(deposits_topic))}


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("what", choices=["dual", "outbox", "saga", "choreo"])
    a.add_argument("--mode")
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--kills", type=int, default=100)
    a.add_argument("--requests", type=int, default=1000)
    a.add_argument("--max-life", type=float, default=MAX_LIFE_S, help="seconds a process may work before its kill")
    a.add_argument("--out", required=True)
    args = a.parse_args()
    MAX_LIFE_S = args.max_life
    result = {"dual": lambda: dual(args.mode, args.seed, args.kills),
              "outbox": lambda: outbox(args.seed, args.kills),
              "saga": lambda: saga(args.mode, args.seed, args.requests),
              "choreo": lambda: choreo(args.seed, args.kills)}[args.what]()
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    print(json.dumps({k: v for k, v in result.items() if not isinstance(v, (dict, list))}), flush=True)
