"""Turns HLD10's saved runs into the video's data file, so no scene retypes a number.

    python make_hld10_data.py
writes remotion/src/episodes/hld10/hld10Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import csv
import json
import math
import statistics
import sys
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld10" / "hld10Data.ts"
sys.path.insert(0, str(HERE))
from run_experiments import (BURST_RATE, BURST_SECONDS, BURST_WORKERS, DELIVERY_EVENTS, DELIVERY_KILLS,  # noqa: E402
                             DELIVERY_MODES, DLQ_CUT_S, DLQ_EVENTS, DLQ_POISON, LATENCY_MODES, LATENCY_RATE,
                             LATENCY_SECONDS, MAIL_ENV, ORDER_EVENTS, ORDER_MODES, ORDER_ROOMS, ORDER_SEEDS,
                             OUTAGE_DOWN_AT, OUTAGE_DOWN_FOR, OUTAGE_RATE, OUTAGE_SECONDS, PARTITIONS, REPLAY_EVENTS,
                             RETENTION_RATE, RETENTION_S, RETENTION_SECONDS, RETENTION_WORK, ROUNDS, SCALE_EVERY,
                             WORKER_ENV)

TRIES = 3   # worker.py's TRIES (the default): a refused send is tried this many times before it's parked


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def lines(name: str) -> list[str]:
    return [l.rstrip() for l in text(RUNS / name).splitlines() if l.strip() and not l.startswith("Option --")]


def pct(sorted_values: list[float], p: float) -> float:
    """The p-th percentile by nearest rank."""
    k = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[k - 1]


def unix(iso: str) -> float:
    """Docker's ISO 8601 time (nanoseconds, Z) → unix seconds."""
    head, _, frac = iso.rstrip("Z").partition(".")
    return datetime.fromisoformat(head + "+00:00").timestamp() + float("0." + (frac or "0"))


def k6(name: str) -> dict:
    """k6's own summary of a run (the numbers it printed), plus its key text lines, verbatim."""
    m = load(f"{name}.json")["metrics"]
    d = m["http_req_duration"]
    out = text(RUNS / f"{name}.txt").splitlines()
    pick = lambda key: next((l.strip() for l in out if l.strip().startswith(key)), "")
    return {"requests": m["http_reqs"]["count"], "failed": m["http_req_failed"]["passes"],
            "dropped": m.get("dropped_iterations", {}).get("count", 0),
            "avgMs": round(d["avg"], 2), "medMs": round(d["med"], 2), "p95Ms": round(d["p(95)"], 2),
            "p99Ms": round(d["p(99)"], 2), "p999Ms": round(d["p(99.9)"], 2), "maxMs": round(d["max"], 2),
            "text": {k: pick(k) for k in ("http_req_duration..", "http_reqs", "http_req_failed")}}


def requests(name: str) -> list[tuple[float, float, int]]:
    with open(RUNS / f"{name}-requests.csv", newline="", encoding="utf-8") as f:
        return [(float(r["start_unix"]), float(r["ms"]), int(r["status"])) for r in csv.DictReader(f)]


def inbox(name: str) -> list[dict]:
    with open(RUNS / f"{name}-inbox.csv", newline="", encoding="utf-8") as f:
        return [{"what": r["what"], "booking": int(r["booking"]) if r["booking"] else None, "sender": r["sender"],
                 "t0": float(r["t0"]), "t": float(r["t"]),
                 "bookedAt": float(r["booked_at"]) if r["booked_at"] else None} for r in csv.DictReader(f)]


def lag_rows(name: str) -> list[dict]:
    with open(RUNS / f"{name}-lag.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    parts = sorted(int(k[3:]) for k in rows[0] if k.startswith("end"))
    return [{"t": float(r["t"]), "lag": int(r["lag"]), "members": int(r["members"]), "assignment": r["assignment"],
             "end": [int(r[f"end{p}"]) for p in parts], "done": [int(r[f"done{p}"]) for p in parts]} for r in rows]


def part_lag(r: dict) -> list[int]:
    """Each partition's lag in one sample (a partition the group never committed counts from offset 0)."""
    return [e - max(0, d) for e, d in zip(r["end"], r["done"])]


def worker_log(name: str) -> list[dict]:
    path = RUNS / f"{name}-workers.jsonl"
    return [json.loads(l) for l in text(path).splitlines() if l.strip()] if path.exists() else []


def statuses(reqs) -> dict:
    out: dict[str, int] = {}
    for _, _, st in reqs:
        out[str(st)] = out.get(str(st), 0) + 1
    return dict(sorted(out.items()))


def histogram(ms: list[float], edges: list[float]) -> list[dict]:
    return [{"fromMs": a, "toMs": b, "count": sum(1 for x in ms if a <= x < b)} for a, b in zip(edges, edges[1:])]


LAT_EDGES = [0, 2, 5, 10, 20, 50, 100, 150, 200, 300, 500, 750, 1000, 1500, 2000, 3000, 5000, 10000, 60000]


def delivered_stats(rows: list[dict], events: int) -> dict:
    """From the mail service's log: emails delivered, bookings that got one, lost, sent twice (or more), repeats
    ignored thanks to an idempotency key, and the refusals."""
    got: dict[int, int] = {}
    for r in rows:
        if r["what"] == "delivered":
            got[r["booking"]] = got.get(r["booking"], 0) + 1
    count = lambda what: sum(1 for r in rows if r["what"] == what)
    return {"delivered": sum(got.values()), "uniqueBookings": len(got), "lost": events - len(got),
            "duplicates": sum(c - 1 for c in got.values()), "bookingsTwice": sum(1 for c in got.values() if c > 1),
            "replayed": count("replayed"), "failed503": count("failed"), "down503": count("down"),
            "rejected400": count("rejected")}


# ---------------------------------------------------------------- the mail stand-in, as measured
def mail_measured() -> dict:
    """Every send the stand-in timed in the latency runs (all rounds, email inside and through Kafka)."""
    sends = [r for n in range(1, ROUNDS + 1) for mode in ("sync", "kafka")
             for r in inbox(f"latency/round-{n}/{mode}") if r["what"] in ("delivered", "failed")]
    ms = sorted((r["t"] - r["t0"]) * 1000 for r in sends)
    failed = sum(1 for r in sends if r["what"] == "failed")
    over = sum(1 for x in ms if x >= 1000)
    return {"settings": {"medianMs": float(MAIL_ENV["MEDIAN_MS"]), "sigma": float(MAIL_ENV["SIGMA"]),
                         "failEvery": int(MAIL_ENV["FAIL_EVERY"]), "seed": int(MAIL_ENV["SEED"])},
            "sends": len(ms), "medMs": round(pct(ms, 50), 1), "p90Ms": round(pct(ms, 90), 1),
            "p99Ms": round(pct(ms, 99), 1), "maxMs": round(ms[-1], 1), "over1s": over,
            "over1sPct": round(100 * over / len(ms), 2), "failed": failed, "failedPct": round(100 * failed / len(ms), 2),
            "histogram": histogram(ms, [0, 50, 100, 150, 200, 250, 300, 400, 500, 750, 1000, 1500, 2000, 3000, 5000])}


# ---------------------------------------------------------------- sync vs async
def latency_run(n: int, mode: str) -> dict:
    name = f"latency/round-{n}/{mode}"
    reqs = requests(name)
    rows = inbox(name)
    booked = sum(1 for _, _, st in reqs if st == 201)
    out = {"round": n, **k6(name), "statuses": statuses(reqs), "booked": booked,
           "histogram": histogram([ms for _, ms, _ in reqs], LAT_EDGES), "emails": delivered_stats(rows, booked)}
    waits = sorted((r["t"] - r["bookedAt"]) * 1000 for r in rows if r["what"] == "delivered" and r["bookedAt"])
    if waits and mode == "kafka":            # booking saved → email delivered, through Kafka and a worker
        out["emailAfter"] = {"medMs": round(pct(waits, 50), 1), "p99Ms": round(pct(waits, 99), 1),
                             "maxMs": round(waits[-1], 1)}
    return out


def latency() -> dict:
    out = {"rate": LATENCY_RATE, "seconds": LATENCY_SECONDS, "rounds": ROUNDS, "workers": 3, "modes": {}}
    for mode in LATENCY_MODES:
        runs = [latency_run(n, mode) for n in range(1, ROUNDS + 1)]
        best = min(runs, key=lambda r: r["p99Ms"])      # the fastest round by p99: a pause only ever adds delay
        keep = ("round", "medMs", "p99Ms", "maxMs", "failed", "requests")
        out["modes"][mode] = {**best, "every": [{k: r[k] for k in keep} for r in runs],
                              "failedAllRounds": sum(r["failed"] for r in runs),
                              "requestsAllRounds": sum(r["requests"] for r in runs),
                              "emailsAllRounds": sum(r["emails"]["uniqueBookings"] for r in runs),
                              "bookedAllRounds": sum(r["booked"] for r in runs)}
    m = out["modes"]
    out["computed"] = {"syncMedTimes": round(m["sync"]["medMs"] / m["none"]["medMs"], 1),
                       "kafkaAddedMedMs": round(m["kafka"]["medMs"] - m["none"]["medMs"], 2),
                       "syncFailedPct": round(100 * m["sync"]["failedAllRounds"] / m["sync"]["requestsAllRounds"], 2),
                       "syncOverKafkaMed": round(m["sync"]["medMs"] / m["kafka"]["medMs"], 1)}
    return out


# ---------------------------------------------------------------- the mail service goes down
def outage_run(mode: str) -> dict:
    name = f"outage/{mode}"
    reqs = requests(name)
    ev = load(f"{name}-events.json")
    t0 = reqs[0][0]
    down, up = ev["downFrom"] - t0, ev["downUntil"] - t0
    secs = [{"t": s, "ok": 0, "failed": 0} for s in range(OUTAGE_SECONDS + 5)]
    for s, ms, st in reqs:
        i = int(s - t0)
        if 0 <= i < len(secs):
            secs[i]["ok" if 200 <= st < 300 else "failed"] += 1
    while secs and secs[-1]["ok"] + secs[-1]["failed"] == 0:
        secs.pop()
    rows = inbox(name)
    booked = sum(1 for _, _, st in reqs if st == 201)
    out = {**k6(name), "downAtS": round(down, 2), "upAtS": round(up, 2), "perSecond": secs, "booked": booked,
           "failedBookings": sum(1 for _, _, st in reqs if not 200 <= st < 300), "statuses": statuses(reqs),
           "failedWhileDown": sum(1 for s, _, st in reqs if down <= s - t0 < up and not 200 <= st < 300),
           "requestsWhileDown": sum(1 for s, _, _ in reqs if down <= s - t0 < up),
           "bookingsInDb": ev["bookings"], "emails": delivered_stats(rows, booked)}
    if mode == "kafka":
        lag = lag_rows(name)
        out["lag"] = [{"t": round(r["t"] - t0, 2), "lag": r["lag"]} for r in lag]
        out["maxLag"] = max(r["lag"] for r in lag)
        # Caught up = the lag back to its usual size: no more than the most it reached in the 20 s before the
        # outage (with bookings still arriving, events always wait a little for the next batch, so it rarely hits 0
        # until the load stops).
        out["usualLag"] = max(r["lag"] for r in lag if down - 20 <= r["t"] - t0 < down)
        back = [r for r in lag if r["t"] - t0 > up and r["lag"] <= out["usualLag"]]
        out["caughtUpAtS"] = round(back[0]["t"] - t0, 2) if back else None
        out["caughtUpAfterS"] = round(back[0]["t"] - t0 - up, 2) if back else None
        empty = [r for r in lag if r["t"] - t0 > up and r["lag"] == 0]
        out["emptyAtS"] = round(empty[0]["t"] - t0, 2) if empty else None
        waits = sorted((r["t"] - r["bookedAt"]) for r in rows if r["what"] == "delivered" and r["bookedAt"])
        out["longestEmailWaitS"] = round(waits[-1], 2)
    return out


def outage() -> dict:
    return {"rate": OUTAGE_RATE, "seconds": OUTAGE_SECONDS, "plannedDownAtS": OUTAGE_DOWN_AT,
            "downForS": OUTAGE_DOWN_FOR, "sync": outage_run("sync"), "kafka": outage_run("kafka")}


# ---------------------------------------------------------------- the morning burst and the consumer group
def burst_run(name: str) -> dict:
    reqs = requests(name)
    total = sum(1 for _, _, st in reqs if st == 201)
    t0 = reqs[0][0]
    lag = lag_rows(name)
    done = next((r for r in lag if sum(r["end"]) >= total and r["lag"] == 0), None)
    rows = inbox(name)
    per_worker: dict[str, int] = {}
    for r in rows:
        if r["what"] == "delivered":
            per_worker[r["sender"]] = per_worker.get(r["sender"], 0) + 1
    end = lag[-1]["end"]
    # The busiest worker (the most emails) decides the drain time. Its batches: how long they took in all, how much of
    # that its sends account for (their total time ÷ senders working at once), and the rest: mostly the wait for the
    # slowest send of each batch, since a batch is committed only once its last email is done.
    log = worker_log(name)
    top = max(per_worker, key=per_worker.get)
    busy = sum(e["ms"] for e in log if e["worker"] == top and e["what"] == "done") / 1000
    sends = sum(r["t"] - r["t0"] for r in rows if r["sender"] == top and r["what"] in ("delivered", "failed"))
    senders = int(WORKER_ENV["SENDERS"])
    busiest = {"worker": top, "emails": per_worker[top], "batches": sum(1 for e in log if e["worker"] == top and
                                                                         e["what"] == "done"),
               "batchSeconds": round(busy, 2), "sendSeconds": round(sends / senders, 2),
               "waitSeconds": round(busy - sends / senders, 2)}
    return {**k6(name), "total": total, "drainS": round(done["t"] - t0, 2) if done else None,
            "peakLag": max(r["lag"] for r in lag), "burstS": round(max(s + ms / 1000 for s, ms, _ in reqs) - t0, 2),
            "lag": [{"t": round(r["t"] - t0, 2), "lag": r["lag"], "members": r["members"],
                     "partitions": part_lag(r)} for r in lag if r["t"] - t0 >= -0.5],
            "partitionEvents": end, "partitionSharePct": [round(100 * e / sum(end), 1) for e in end],
            "emails": delivered_stats(rows, total), "perWorker": dict(sorted(per_worker.items())),
            "sendingWorkers": len(per_worker), "busiest": busiest}


def burst() -> dict:
    out = {"rate": BURST_RATE, "seconds": BURST_SECONDS, "rounds": ROUNDS, "partitions": PARTITIONS,
           "batch": int(WORKER_ENV["BATCH"]), "senders": int(WORKER_ENV["SENDERS"]), "workers": {}}
    for w in BURST_WORKERS:
        runs = [{"round": n, **burst_run(f"burst/round-{n}/workers-{w}")} for n in range(1, ROUNDS + 1)]
        best = min(runs, key=lambda r: r["drainS"])       # the fastest round by drain time
        out["workers"][str(w)] = {**best, "emailsPerSecond": round(best["total"] / best["drainS"], 1),
                                  "every": [{**{k: r[k] for k in ("round", "drainS", "peakLag", "medMs", "p99Ms", "total",
                                                                 "sendingWorkers")}, "busiest": r["busiest"]}
                                            for r in runs]}
    one = out["workers"]["1"]["drainS"]
    out["computed"] = {f"speedup{w}": round(one / out["workers"][str(w)]["drainS"], 2) for w in BURST_WORKERS}
    out["computed"]["perWorkerEmailsPerSecond"] = out["workers"]["1"]["emailsPerSecond"]
    return out


def scaleout() -> dict:
    name = "scaleout/scaleout"
    r = burst_run(name)
    t0 = requests(name)[0][0]
    joined = [round(t - t0, 2) for t in load(f"{name}-joined.json")["joinedAt"]]
    rows = inbox(name)
    end = max(x["t"] for x in rows if x["what"] == "delivered")
    secs = int(math.ceil(end - t0)) + 1
    per_second = {w: [0] * secs for w in sorted({x["sender"] for x in rows if x["what"] == "delivered"})}
    for x in rows:
        if x["what"] == "delivered" and 0 <= x["t"] - t0 < secs:
            per_second[x["sender"]][int(x["t"] - t0)] += 1
    members = lines(f"{name}-members.txt")
    head = members[0].split()
    col = head.index("#PARTITIONS")
    idle = [l for l in members[1:] if l.split()[col] == "0"]
    gaps = [b - a for a, b in zip(joined, joined[1:])]
    # Each rebalance, from the workers' own logs: when the new assignment arrived, who got what, and how long each
    # worker that had to give its partitions back sat without any (revoked → assigned again: the group waits until
    # every member has rejoined, and a member in the middle of a batch rejoins only once that batch is done).
    log = worker_log(name)
    rebalances, revoked_at = [], {}
    for e in log:
        if e["what"] == "revoked":
            revoked_at[e["worker"]] = e["t"]
        elif e["what"] == "assigned":
            if not rebalances or e["t"] - rebalances[-1]["t"] > 0.5:
                rebalances.append({"t": e["t"], "assignment": {}, "paused": []})
            rb = rebalances[-1]
            rb["assignment"][e["worker"]] = e["partitions"]
            if e["worker"] in revoked_at:
                rb["paused"].append(e["t"] - revoked_at.pop(e["worker"]))
    rebalances = [{"atS": round(rb["t"] - t0, 2), "assignment": dict(sorted(rb["assignment"].items())),
                   "pausedS": round(max(rb["paused"]), 2) if rb["paused"] else 0.0} for rb in rebalances]
    return {**r, "every": SCALE_EVERY, "joinedAtS": joined, "joinGapS": round(sum(gaps) / len(gaps), 2),
            "rebalances": rebalances, "maxRebalancePauseS": max(rb["pausedS"] for rb in rebalances),
            # the workers in the order they started (their names, w1…, come from sorted container ids instead)
            "joinOrder": [e["worker"] for e in log if e["what"] == "started"],
            "perSecondByWorker": per_second,
            "membersText": members, "describeText": lines(f"{name}-describe.txt"), "members": len(members) - 1,
            "idleMembers": len(idle)}


# ---------------------------------------------------------------- ordering
def ordering() -> dict:
    out = {"rooms": ORDER_ROOMS, "events": ORDER_EVENTS, "seeds": list(ORDER_SEEDS), "modes": {}}
    for mode in ORDER_MODES:
        runs = [load(f"ordering/{mode}-{seed}.json") for seed in ORDER_SEEDS]
        out["modes"][mode] = {
            "pairs": [r["pairsOutOfOrder"] for r in runs], "eventsAfterNewer": [r["eventsAfterNewer"] for r in runs],
            "roomsOutOfOrder": [r["roomsOutOfOrder"] for r in runs], "handled": [r["handled"] for r in runs],
            "roomsInOnePartition": [r["roomsInOnePartition"] for r in runs], "threads": runs[0]["threads"],
            "consumers": runs[0]["consumers"], "pairsPossible": runs[0]["pairsPossible"],
            "minPairs": min(r["pairsOutOfOrder"] for r in runs), "maxPairs": max(r["pairsOutOfOrder"] for r in runs),
            "minRooms": min(r["roomsOutOfOrder"] for r in runs), "maxRooms": max(r["roomsOutOfOrder"] for r in runs),
            "sampleRoom": runs[0]["sampleRoom"], "sample": runs[0]["sample"], "firstRoom": runs[0]["firstRoom"]}
    return out


# ---------------------------------------------------------------- crashes: at-most-once, at-least-once, idempotent
def delivery() -> dict:
    out = {"events": DELIVERY_EVENTS, "kills": DELIVERY_KILLS, "rounds": ROUNDS, "modes": {}}
    for mode in DELIVERY_MODES:
        runs = []
        for n in range(1, ROUNDS + 1):
            name = f"delivery/round-{n}/{mode}"
            s = delivered_stats(inbox(name), DELIVERY_EVENTS)
            log = worker_log(name)
            kills = load(f"{name}-kills.json")["kills"]
            back = [unix(k["startedAt"]) - unix(k["killedAt"]) for k in kills]
            runs.append({"round": n, **s, "killed": len(kills), "restartMedS": round(statistics.median(back), 2),
                         "batchesStarted": sum(1 for e in log if e["what"] == "batch"),
                         "batchesDone": sum(1 for e in log if e["what"] == "done")})
        out["modes"][mode] = {
            "lost": [r["lost"] for r in runs], "duplicates": [r["duplicates"] for r in runs],
            "replayed": [r["replayed"] for r in runs], "delivered": [r["delivered"] for r in runs],
            "uniqueBookings": [r["uniqueBookings"] for r in runs], "killed": [r["killed"] for r in runs],
            "lostTotal": sum(r["lost"] for r in runs), "duplicatesTotal": sum(r["duplicates"] for r in runs),
            "replayedTotal": sum(r["replayed"] for r in runs), "killedTotal": sum(r["killed"] for r in runs),
            "every": runs}
    return out


# ---------------------------------------------------------------- the poison message
def dlq() -> dict:
    out = {"events": DLQ_EVENTS, "poisonBooking": DLQ_POISON + 1, "cutS": DLQ_CUT_S, "tries": TRIES}
    for mode in ("no-dlq", "dlq"):
        name = f"dlq/{mode}"
        rows = inbox(name)
        s = delivered_stats(rows, DLQ_EVENTS)
        lag = lag_rows(name)
        t0 = lag[0]["t"]
        log = worker_log(name)
        dones = [e for e in log if e["what"] == "done"]
        parked = [e for e in dones if e.get("parked")]
        normal = sorted(e["ms"] for e in dones if not e.get("parked") and e["n"] == int(WORKER_ENV["BATCH"]))
        per_part = [[{"t": round(r["t"] - t0, 2), "lag": part_lag(r)[p]} for r in lag] for p in range(PARTITIONS)]
        last = part_lag(lag[-1])
        out[mode] = {**s, "poisonTries": s["rejected400"], "finalLag": lag[-1]["lag"], "finalPartitionLag": last,
                     "stuckPartitions": [p for p in range(PARTITIONS) if last[p] > 0],
                     "notSent": DLQ_EVENTS - 1 - s["uniqueBookings"],     # the good emails not sent (not the poison)
                     "perPartitionLag": per_part, "seconds": round(lag[-1]["t"] - t0, 2),
                     "fullBatchMedMs": round(statistics.median(normal), 1) if normal else None,
                     "parkedBatchMs": parked[0]["ms"] if parked else None,
                     "drainS": next((round(r["t"] - t0, 2) for r in lag if sum(r["end"]) >= DLQ_EVENTS and r["lag"] == 0),
                                    None),
                     "describeText": lines(f"{name}-describe.txt")}
        if mode == "dlq":
            out[mode]["dlqTopicText"] = lines(f"{name}-dlq-topic.txt")
            out[mode]["waitedMs"] = round(out[mode]["parkedBatchMs"] - out[mode]["fullBatchMedMs"], 1) if parked else None
    return out


# ---------------------------------------------------------------- a queue vs a log, retention
def replay() -> dict:
    return {"events": REPLAY_EVENTS, **load("replay/replay.json"),
            "emailsDescribe": lines("replay/emails-describe.txt"),
            "analyticsDescribe": lines("replay/analytics-describe.txt")}


def retention() -> dict:
    r = load("retention/retention.json")
    before = [x for x in r["samples"] if x["first"] == 0 and x["t"] > 0]
    return {**r, "topicConfig": lines("retention/topic-config.txt"),
            "settings": {"rate": RETENTION_RATE, "seconds": RETENTION_SECONDS, "work": RETENTION_WORK,
                         "retentionS": RETENTION_S},
            "deletedUnreadPct": round(100 * r["deletedUnread"] / r["produced"], 1),
            "maxLag": max(s["lag"] for s in r["samples"]),
            # how fast the consumer really read before anything was deleted (it should be about consumerRate)
            "readPerSecondBeforeDeletes": round(before[-1]["read"] / before[-1]["t"], 1),
            "endS": r["samples"][-1]["t"]}


# ---------------------------------------------------------------- code and quotes
def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / assignments, by name, for the code cards."""
    src = text(path)
    src_lines = src.split("\n")
    out = {}
    for node in ast.parse(src).body:
        name = getattr(node, "name", None) or (node.targets[0].id if isinstance(node, ast.Assign)
                                                and isinstance(node.targets[0], ast.Name) else None)
        if name in names:
            out[name] = src_lines[node.lineno - 1:node.end_lineno]
    missing = set(names) - set(out)
    assert not missing, f"not found in {path.name}: {missing}"
    return out


KAFKA_INTRO = "Apache Kafka 4.4 docs, Introduction"
KAFKA_DESIGN = "Apache Kafka 4.4 docs, Design"
KAFKA_OPS = "Apache Kafka 4.4 docs, Operations"
NETDB = "Kreps, Narkhede, Rao, Kafka: a Distributed Messaging System for Log Processing, NetDB 2011"
KREPS = "Jay Kreps, The Log, LinkedIn Engineering, 2013"
QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "topics": {"text": "Events are organized and durably stored in topics.", "source": KAFKA_INTRO},
    "notDeleted": {"text": "events are not deleted after consumption.", "source": KAFKA_INTRO},
    "sameKey": {"text": "Events with the same event key (e.g., a customer or vehicle ID) are written to the same partition",
                "source": KAFKA_INTRO},
    "order": {"text": "any consumer of a given topic-partition will always read that partition’s events in exactly the "
                      "same order as they were written.", "source": KAFKA_INTRO},
    "producers": {"text": "Producers are those client applications that publish (write) events to Kafka, and consumers "
                          "are those that subscribe to (read and process) these events.", "source": KAFKA_INTRO},
    "onePerGroup": {"text": "each of which is consumed by exactly one consumer within each subscribing consumer group at "
                            "any given time.", "source": f"{KAFKA_DESIGN}, The Consumer"},
    "position": {"text": "the position of a consumer in each partition is just a single integer, the offset of the next "
                         "message to consume.", "source": f"{KAFKA_DESIGN}, The Consumer"},
    "rewind": {"text": "A consumer can deliberately rewind back to an old offset and re-consume data.",
               "source": f"{KAFKA_DESIGN}, The Consumer"},
    "atMostOnce": {"text": "Messages may be lost but are never redelivered.",
                   "source": f"{KAFKA_DESIGN}, Message Delivery Semantics (at most once)"},
    "atLeastOnce": {"text": "Messages are never lost but may be redelivered.",
                    "source": f"{KAFKA_DESIGN}, Message Delivery Semantics (at least once)"},
    "exactlyOnce": {"text": "Each message is processed once and only once.",
                    "source": f"{KAFKA_DESIGN}, Message Delivery Semantics (exactly once)"},
    "cooperation": {"text": "Exactly-once delivery for other destination systems generally requires cooperation with "
                            "such systems", "source": f"{KAFKA_DESIGN}, Message Delivery Semantics"},
    "byDefault": {"text": "Kafka guarantees at-least-once delivery by default",
                  "source": f"{KAFKA_DESIGN}, Message Delivery Semantics"},
    "addPartitions": {"text": "messages with the same key may be routed to different partitions after the expansion",
                      "source": f"{KAFKA_OPS}, Modifying topics"},
    "lagTool": {"text": "how far behind the end of the log they are", "source": f"{KAFKA_OPS}, Checking consumer position"},
    "kraftOnly": {"text": "Apache Kafka 4.4 only supports KRaft mode - ZooKeeper mode has been removed.",
                  "source": "Apache Kafka 4.4 docs, Upgrading to 4.4.0"},
    "shareGroups": {"text": "Queues for Kafka (KIP-932) is production-ready in Apache Kafka 4.2.",
                    "source": "Apache Kafka 4.4 docs, Upgrading to 4.2.0"},
    "netdbGroups": {"text": "each message is delivered to only one of the consumers within the group.",
                    "source": f"{NETDB}, §3.2"},
    "netdbParallelism": {"text": "Our first decision is to make a partition within a topic the smallest unit of "
                                 "parallelism.", "source": f"{NETDB}, §3.2"},
    "netdbAtLeastOnce": {"text": "In general, Kafka only guarantees at-least-once delivery.", "source": f"{NETDB}, §3.3"},
    "netdbDedup": {"text": "If an application cares about duplicates, it must add its own deduplication logic",
                   "source": f"{NETDB}, §3.3"},
    "netdbRetention": {"text": "A message is automatically deleted if it has been retained in the broker longer than a "
                               "certain period, typically 7 days.", "source": f"{NETDB}, §3.1"},
    "netdbQueueContract": {"text": "This violates the common contract of a queue, but proves to be an essential feature "
                                   "for many consumers.", "source": f"{NETDB}, §3.1"},
    "netdbScale": {"text": "close to a billion messages per day", "source": f"{NETDB}, §4", "perDay": 10 ** 9,
                   "year": 2011},
    "krepsLog": {"text": "A log is perhaps the simplest possible storage abstraction. It is an append-only, "
                         "totally-ordered sequence of records ordered by time.", "source": f"{KREPS}, Part One"},
    "krepsBuffer": {"text": "The log also acts as a buffer that makes data production asynchronous from data "
                            "consumption.", "source": KREPS},
    "krepsBackPressure": {"text": "When this occurs processing must block, buffer or drop data.", "source": KREPS},
    "krepsScale": {"text": "At LinkedIn we are currently running over 60 billion unique message writes through Kafka "
                           "per day", "source": KREPS, "perDay": 60 * 10 ** 9, "year": 2013},
    "redisQueue": {"text": "Implement stacks and queues.", "source": "Redis docs, Redis lists"},
    "redisBrpop": {"text": "Removes and returns the last element in a list. Blocks until an element is available "
                           "otherwise.", "source": "Redis docs, Redis lists (BRPOP)"},
}

FIELDS = """
The fields (times in ms unless the name ends in S (seconds); "fastest round" = of the ROUNDS interleaved rounds, the
one with the lowest p99 (latency) or the shortest drain (burst), since a pause on the laptop only ever adds delay;
every round is kept in `every`):
environment   the laptop, Docker, Python, confluent-kafka, Kafka, Postgres and k6 versions (runs/environment.txt)
broker        the broker's own settings (kafka-configs.sh): log.retention.hours (168 = 7 days), num.partitions, ...
mail          the stand-in mail service: `settings` (ours: medianMs, sigma, failEvery, seed) and what it measured in
              the latency runs (sends, medMs, p90Ms, p99Ms, maxMs, over1s / over1sPct, failed / failedPct, histogram[])
latency       25 bookings a second for 30 s, 3 rounds: modes none / sync (the email inside the request) / kafka (an
              event to Kafka, `workers` email workers): the fastest round's k6 fields (requests, failed, medMs, p95Ms,
              p99Ms, p999Ms, maxMs, text), statuses, histogram[], booked, emails {delivered, uniqueBookings, lost,
              duplicates, failed503, ...}; kafka.emailAfter {medMs, p99Ms, maxMs} (booking saved → email delivered);
              failedAllRounds / requestsAllRounds / emailsAllRounds / bookedAllRounds; computed.* (ratios)
outage        25 bookings a second for 60 s; the mail service down (every send 503) from downAtS to upAtS: sync /
              kafka: k6 fields, perSecond[] {t, ok, failed}, failedBookings, failedWhileDown / requestsWhileDown,
              booked, bookingsInDb, emails; kafka: lag[] {t, lag}, maxLag, usualLag (the most in the 20 s before the
              outage), caughtUpAtS / caughtUpAfterS (lag back to usualLag; after the mail service came back),
              emptyAtS (lag 0, after the load stopped), longestEmailWaitS (booking → email)
burst         the morning burst (`rate` a second for `seconds` s, on the beat) through the booking service, 3 rounds,
              `partitions` partitions, `batch` events a read, `senders` emails at once per worker: workers."1".."4":
              the fastest round: drainS (first k6 request → lag 0 with every event in), peakLag, burstS, k6 fields,
              total, lag[] {t, lag, members, partitions[]}, partitionEvents[] / partitionSharePct[] (how the 100 rooms'
              keys split over the partitions), perWorker {w1: emails}, sendingWorkers (workers that sent any email),
              busiest {worker, emails, batches, batchSeconds = sendSeconds (its sends' time ÷ senders) + waitSeconds
              (the rest: mostly waiting for each batch's slowest send)}, emailsPerSecond; every[]; computed.speedupN
scaleout      one burst, 1 worker at first, another joining every `every` s (the sleep; joinGapS = the real gap, with
              the container's start): the burst fields, joinedAtS[], rebalances[] {atS, assignment {worker:
              partitions}, pausedS (the longest a worker sat between giving its partitions back and getting new
              ones)}, maxRebalancePauseS, joinOrder[] (worker names in the order they started),
              perSecondByWorker {w1: [emails each second]}, membersText[] / describeText[] (kafka-consumer-groups.sh's
              own answer with 4 workers in the group), members, idleMembers (members with 0 partitions)
ordering      `rooms` rooms × `events` events each, 3 consumers, 3 seeds: modes keyed / unkeyed / keyed-threads (keyed,
              10 at a time inside a consumer): pairs[] (pairs of a room's events handled in the wrong order, per seed),
              min/maxPairs, roomsOutOfOrder[], min/maxRooms, eventsAfterNewer[], roomsInOnePartition[], pairsPossible,
              sample[] / firstRoom[] ({seq, partition, offset, consumer} in the order handled)
delivery      `events` bookings, one worker killed (SIGKILL) mid-batch `kills` times per run, 3 rounds: modes before
              (commit, then send) / after (send, then commit) / keys (after + idempotency keys): lost[], duplicates[],
              replayed[] (repeats the mail service ignored), delivered[], uniqueBookings[], killed[], their totals, and
              every[] (restartMedS: kill → running again, Docker's clock; batchesStarted / batchesDone)
dlq           `events` bookings, one (booking `poisonBooking`) with a broken address, 3 workers: no-dlq (retried forever,
              stopped after `cutS` s) / dlq (parked after `tries` tries): delivered, uniqueBookings, notSent (good
              emails not sent), poisonTries, finalLag, finalPartitionLag[], stuckPartitions[], perPartitionLag[][],
              fullBatchMedMs (a batch of 50 without the poison), parkedBatchMs, waitedMs (the difference), drainS,
              describeText[], dlqTopicText[] (the parked event, read back with kafka-console-consumer.sh)
replay        `events` bookings read by the email workers, then: log {inTopic, readAgain, firstOffsetRead, partitions}
              (a new group, analytics, from offset 0) vs queue {pushed, workerTook, leftAfter, analyticsGot} (a Redis
              list); emailsDescribe[] / analyticsDescribe[] (kafka-consumer-groups.sh)
retention     one partition kept retentionS s; a producer at `rate` a second for `seconds` s, one consumer at
              consumerRate: produced, read, deletedUnread (written, never read: deleted first), deletedUnreadPct,
              firstJumpAtS (the log's start first passed the consumer), maxLag, readPerSecondBeforeDeletes (the
              consumer's real pace before the first deletion), endS, samples[] {t, first, end, position, lag, read}
              every 0.5 s, jumps[], topicConfig[]
code          the real lines by name (service.py: producer, publish, book, send_email; worker.py: consumer, send,
              park, commit, main; mail.py: draw)
quotes        verbatim quotes with their sources (see ../sources.md)
"""


def summary(d: dict) -> list[str]:
    s = ["HLD10 numbers (from runs/):", ""]
    m = d["mail"]
    s.append(f"mail stand-in, settings {m['settings']}: {m['sends']} sends, med {m['medMs']} p90 {m['p90Ms']} p99 {m['p99Ms']} "
             f"max {m['maxMs']} ms, over 1 s {m['over1s']} ({m['over1sPct']} %), failed {m['failed']} ({m['failedPct']} %)")
    lat = d["latency"]
    for mode, x in lat["modes"].items():
        s.append(f"latency {mode} ({lat['rate']}/s, {lat['seconds']} s, round {x['round']}, the fastest by p99): {x['requests']} "
                 f"requests, med {x['medMs']} p95 {x['p95Ms']} p99 {x['p99Ms']} p99.9 {x['p999Ms']} max {x['maxMs']} ms, "
                 f"failed {x['failed']} (all rounds {x['failedAllRounds']} of {x['requestsAllRounds']}); emails {x['emails']}"
                 + (f"; email after booking {x['emailAfter']}" if "emailAfter" in x else ""))
        for e in x["every"]:
            s.append(f"    round {e['round']}: med {e['medMs']} p99 {e['p99Ms']} max {e['maxMs']} ms, failed {e['failed']}")
    s.append(f"computed: {lat['computed']}")
    s.append("")
    o = d["outage"]
    for mode in ("sync", "kafka"):
        x = o[mode]
        s.append(f"outage {mode}: down {x['downAtS']} → {x['upAtS']} s; {x['requests']} requests, failed {x['failedBookings']} "
                 f"(while down {x['failedWhileDown']} of {x['requestsWhileDown']}), booked {x['booked']} (db {x['bookingsInDb']}), "
                 f"med {x['medMs']} p99 {x['p99Ms']} ms; emails {x['emails']}"
                 + (f"; max lag {x['maxLag']}, caught up at {x['caughtUpAtS']} s ({x['caughtUpAfterS']} s after), "
                    f"longest email wait {x['longestEmailWaitS']} s" if mode == "kafka" else ""))
    s.append("")
    b = d["burst"]
    for w, x in b["workers"].items():
        s.append(f"burst, {w} worker(s) (round {x['round']}, the fastest drain): {x['total']} bookings in {x['burstS']} s, "
                 f"med {x['medMs']} p99 {x['p99Ms']} ms; peak lag {x['peakLag']}, drained in {x['drainS']} s "
                 f"({x['emailsPerSecond']} emails/s); partitions {x['partitionEvents']} ({x['partitionSharePct']} %), per worker "
                 f"{x['perWorker']}; every {[(e['round'], e['drainS'], e['peakLag']) for e in x['every']]}")
        s.append("    busiest worker per round (batch s = send s + wait s): "
                 + "; ".join(f"r{e['round']} {e['busiest']['batchSeconds']} = {e['busiest']['sendSeconds']} + "
                             f"{e['busiest']['waitSeconds']} ({e['sendingWorkers']} sending)" for e in x["every"]))
    s.append(f"computed: {b['computed']}")
    so = d["scaleout"]
    s.append("scaleout rebalances: " + "; ".join(f"{rb['atS']} s {rb['assignment']} paused {rb['pausedS']} s"
                                                 for rb in so["rebalances"]))
    s.append(f"scaleout: joined at {so['joinedAtS']} s (every {so['joinGapS']} s), drained in {so['drainS']} s, peak {so['peakLag']}, members {so['members']}, "
             f"idle {so['idleMembers']}")
    s += ["    " + l for l in so["membersText"]]
    s.append("")
    for mode, x in d["ordering"]["modes"].items():
        s.append(f"ordering {mode}: pairs out of order {x['pairs']} (of {x['pairsPossible']} possible), rooms {x['roomsOutOfOrder']}, "
                 f"events after a newer one {x['eventsAfterNewer']}, rooms in one partition {x['roomsInOnePartition']}")
    s.append("")
    for mode, x in d["delivery"]["modes"].items():
        s.append(f"delivery {mode}: lost {x['lost']} (total {x['lostTotal']}), sent twice {x['duplicates']} (total "
                 f"{x['duplicatesTotal']}), repeats ignored {x['replayed']} (total {x['replayedTotal']}), kills {x['killed']}, "
                 f"restart med {[e['restartMedS'] for e in x['every']]} s")
    s.append("")
    for mode in ("no-dlq", "dlq"):
        x = d["dlq"][mode]
        s.append(f"dlq {mode}: delivered {x['uniqueBookings']} of {d['dlq']['events']} (not sent {x['notSent']}), poison tries "
                 f"{x['poisonTries']}, final lag {x['finalLag']} {x['finalPartitionLag']}, stuck {x['stuckPartitions']}, "
                 f"after {x['seconds']} s; batch med {x['fullBatchMedMs']} ms, parked batch {x['parkedBatchMs']} ms"
                 + (f", waited {x['waitedMs']} ms; drained in {x['drainS']} s" if mode == "dlq" else ""))
    s.append("")
    r = d["replay"]
    s.append(f"replay: log {r['log']['inTopic']} in the topic, read again {r['log']['readAgain']} from {r['log']['firstOffsetRead']}; "
             f"queue {r['queue']}")
    rt = d["retention"]
    s.append(f"retention ({rt['retentionS']} s, {rt['rate']}/s for {rt['seconds']} s, consumer {rt['consumerRate']}/s): "
             f"produced {rt['produced']}, read {rt['read']}, deleted unread {rt['deletedUnread']} ({rt['deletedUnreadPct']} %), "
             f"first passed at {rt['firstJumpAtS']} s, max lag {rt['maxLag']}")
    s.append(f"broker: {d['broker']}")
    return s


if __name__ == "__main__":
    environment = text(RUNS / "environment.txt").rstrip("\n").split("\n")
    broker = dict(l.split("=", 1) for l in text(RUNS / "kafka-broker-config.txt").splitlines() if "=" in l)
    data = {
        "environment": environment,
        "broker": broker,
        "mail": mail_measured(),
        "latency": latency(),
        "outage": outage(),
        "burst": burst(),
        "scaleout": scaleout(),
        "ordering": ordering(),
        "delivery": delivery(),
        "dlq": dlq(),
        "replay": replay(),
        "retention": retention(),
        "code": {**functions(HERE / "app" / "service.py", "producer", "publish", "book", "send_email"),
                 **functions(HERE / "app" / "worker.py", "consumer", "send", "park", "commit", "main"),
                 **functions(HERE / "mail" / "mail.py", "draw")},
        "quotes": QUOTES,
    }
    s = summary(data)
    sys.stdout.reconfigure(encoding="utf-8")        # a Windows console isn't UTF-8 by default
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld10-message-queues-and-event-streams/code/make_hld10_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD10 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
