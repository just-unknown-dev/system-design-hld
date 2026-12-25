"""Turns HLD18's saved runs into the video's data file, so no scene retypes a number.

    python make_hld18_data.py
writes remotion/src/episodes/hld18/hld18Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import json
import math
import statistics
import sys
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld18" / "hld18Data.ts"
sys.path.insert(0, str(HERE))
from run_experiments import (BENCH_OPS, BENCH_ROUNDS, CHOREO_KILLS, DUAL_KILLS, MAX_LIFE_S, OUTBOX_KILLS,  # noqa: E402
                             RESOLVE_AFTER_S, RESTART_AFTER_S, SAGA_REQUESTS, SEEDS)

APP = HERE / "app"


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def pct(sorted_values: list[float], p: float) -> float:
    """The p-th percentile by nearest rank."""
    k = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[k - 1]


def spread(values: list) -> dict:
    return {"each": values, "total": sum(values), "min": min(values), "max": max(values)}


# ---------------------------------------------------------------- two-phase commit
def twopc() -> dict:
    dis = load("twopc/disabled.json")
    bench = load("twopc/bench.json")
    modes = {}
    for mode in ("one-db", "two-commits", "2pc"):
        runs = [r for r in bench["runs"] if r["mode"] == mode]
        best = min(runs, key=lambda r: r["p99Ms"])        # the fastest round by p99: a pause only ever adds delay
        ms = sorted(best["ms"])
        modes[mode] = {"round": best["round"], "ops": len(ms), "medMs": best["medMs"], "p99Ms": best["p99Ms"],
                       "maxMs": best["maxMs"],
                       # WAL syncs (pg_stat_wal) per booking, all rounds pooled: how often each database waited on disk
                       "walSyncsPerOpA": round(sum(r["walSyncsA"] for r in runs) / (len(runs) * BENCH_OPS), 2),
                       "walSyncsPerOpB": round(sum(r["walSyncsB"] for r in runs) / (len(runs) * BENCH_OPS), 2),
                       "walSyncsPerOp": round(sum(r["walSyncsA"] + r["walSyncsB"] for r in runs) / (len(runs) * BENCH_OPS), 1),
                       # the best round's times, fastest → slowest, every 10th (for a small distribution)
                       "sortedMs": [round(ms[i], 2) for i in range(0, len(ms), 10)],
                       "every": [{k: r[k] for k in ("round", "medMs", "p99Ms", "maxMs")} for r in runs]}
    m = modes
    computed = {"twoPcVsOneDbMed": round(m["2pc"]["medMs"] / m["one-db"]["medMs"], 1),
                "twoPcVsTwoCommitsMed": round(m["2pc"]["medMs"] / m["two-commits"]["medMs"], 1)}
    block = load("twopc/block.json")
    host = load("twopc/block-host.json")
    ev = block["events"]
    at = lambda who, what: next(e for e in ev if e["who"] == who and e["what"] == what)
    w1 = next(e for e in ev if e["who"] == "waiter-1" and e["what"] in ("error", "booked"))
    w2 = next(e for e in ev if e["who"] == "waiter-2" and e["what"] in ("error", "booked"))
    killed, resolved = at("coordinator", "killed after prepare"), next(e for e in ev if e["who"] == "operator")
    blocked = {
        "events": ev, "host": host, "resolveAfterS": block["resolveAfterS"], "lockTimeout": block["lockTimeout"],
        "maxPreparedTransactions": block["maxPreparedTransactions"],
        "preparedA": block["preparedA"], "preparedB": block["preparedB"],
        "preparedAAfterRestart": block["preparedAAfterRestart"], "coordinatorLog": block["coordinatorLog"],
        "waiting": block["waiting"], "waitingAfterRestart": block["waitingAfterRestart"],
        "preparedLocks": block["preparedLocks"], "otherRoomMs": block["otherRoomMs"], "readMs": block["readMs"],
        "readSees": block["readSees"], "room4B": block["room4B"], "preparedAAfter": block["preparedAAfter"],
        "preparedBAfter": block["preparedBAfter"],
        "waiter1": w1, "waiter2": w2, "killedAtS": killed["t"], "resolvedAtS": resolved["t"],
        "verb": resolved["what"], "backAtS": at("bookings-db", "back after restart")["t"],
        # computed: how long room 4B, 10:00–11:00, could be neither booked by anyone else nor released
        "lockedS": round(resolved["t"] - killed["t"], 1),
        "demo": demo_slot(ev),
    }
    return {"disabled": dis, "bench": {"rounds": BENCH_ROUNDS, "ops": BENCH_OPS, "modes": modes,
                                       "computed": computed, "check": bench["check"]},
            "block": blocked}


# ---------------------------------------------------------------- the orchestrated saga
OUTCOME_KEYS = ("confirmedWithDeposit", "cancelledNoDeposit", "heldWithoutDeposit", "heldDeclined", "heldNotDeclined",
                "pendingWithDeposit", "depositWithoutBooking", "doubleDeposit", "halfDone", "pending", "bookings",
                "declinedByRule")


def saga() -> dict:
    out = {"requests": SAGA_REQUESTS, "seeds": list(SEEDS), "maxLifeS": MAX_LIFE_S, "modes": {}}
    for mode in ("none", "compensate", "saga"):
        runs = [load(f"saga/{mode}-{s}.json") for s in SEEDS]
        out["modes"][mode] = {
            "runs": [{"seed": r["seed"], "kills": r["process"]["kills"], "lives": r["process"]["lives"],
                      "seconds": r["seconds"], "recovered": sum(r["process"].get("recovered") or []),
                      "before": {k: r["beforeRecovery"][k] for k in OUTCOME_KEYS},
                      "after": {k: r["after"][k] for k in OUTCOME_KEYS}} for r in runs],
            "kills": spread([r["process"]["kills"] for r in runs]),
            # sagas a crash had cut short, finished by the next start's recovery (each start prints "recovered N")
            "recovered": spread([sum(r["process"].get("recovered") or []) for r in runs]),
            "halfDoneBefore": spread([r["beforeRecovery"]["halfDone"] for r in runs]),
            "halfDone": spread([r["after"]["halfDone"] for r in runs]),
            **{k: spread([r["after"][k] for r in runs]) for k in OUTCOME_KEYS if k not in ("halfDone",)},
        }
    return out


# ---------------------------------------------------------------- the dual write, the outbox, the consumers
def dual() -> dict:
    out = {"kills": DUAL_KILLS, "maxLifeS": MAX_LIFE_S, "modes": {}}
    for mode in ("db-first", "kafka-first"):
        runs = [load(f"dual/{mode}-{s}.json") for s in SEEDS]
        out["modes"][mode] = {
            "runs": [{"seed": r["seed"], "kills": r["writer"]["kills"], "bookings": r["bookings"], "events": r["events"],
                      "lost": r["lost"], "ghosts": r["ghosts"], "duplicates": r["duplicates"], "seconds": r["seconds"],
                      "lostIds": r["lostIds"][:12], "ghostIds": r["ghostIds"][:12]} for r in runs],
            **{k: spread([r[k] for r in runs]) for k in ("bookings", "events", "lost", "ghosts", "duplicates")},
            "kills": spread([r["writer"]["kills"] for r in runs]),
        }
        m = out["modes"][mode]
        # the first run's writer, life by life: [seconds to get ready, seconds it worked, 1 if killed] (ChaosStrip)
        m["lives"] = runs[0]["writer"]["detail"]
        # computed: one kill in how many lost an event (db-first) or announced a booking never saved (kafka-first)
        bad = m["lost"]["total"] if mode == "db-first" else m["ghosts"]["total"]
        m["killsPerBad"] = round(m["kills"]["total"] / bad, 1) if bad else None
        m["badPctOfKills"] = round(100 * bad / m["kills"]["total"], 1)
    return out


def outbox() -> dict:
    runs = [load(f"outbox/seed-{s}.json") for s in SEEDS]
    out = {"kills": OUTBOX_KILLS, "maxLifeS": MAX_LIFE_S, "runs": []}
    for r in runs:
        out["runs"].append({
            "seed": r["seed"], "writerKills": r["writer"]["kills"], "relayKills": r["relay"]["kills"],
            "bookings": r["bookings"], "events": r["events"], "lost": r["lost"], "ghosts": r["ghosts"],
            "duplicates": r["duplicates"], "duplicateRuns": r["duplicateRuns"], "unsentAfterChaos": r["unsentAfterChaos"],
            "consumers": {v: {k: c[k] for k in ("kills", "rows", "bookingsHandled", "missed", "doubleBookings",
                                                 "doubleTaken", "extraRows", "doublesFromRedelivery",
                                                 "doublesFromTopicDuplicates")}
                          for v, c in r["consumers"].items()}})
    for r in out["runs"]:
        for c in r["consumers"].values():
            c.update(repeat_split(c))
    R = out["runs"]
    for k in ("writerKills", "relayKills", "bookings", "events", "lost", "ghosts", "duplicates", "duplicateRuns"):
        out[k] = spread([r[k] for r in R])
    out["consumers"] = {v: {k: spread([r["consumers"][v][k] for r in R])
                            for k in ("kills", "doubleBookings", "doubleTaken", "doubleDeclined",
                                      "doublesFromRedelivery", "doublesFromTopicDuplicates", "repeatsTopicCopies",
                                      "repeatsRedeliveredOnly", "repeatsBoth", "rowsBeyondSecond", "missed")}
                        for v in ("naive", "idempotent")}
    out["producer"] = producer_settings()
    return out


def demo_slot(ev: list[dict]) -> dict:
    """Room 4B's hours: the prepared booking's from twopc.py (DEMO_ROOM, DEMO_START, DEMO_END, real code), the
    waiters' from the run's own events ("asks for 4B 10:30-11:30")."""
    room, start, end = (assigned(APP / "twopc.py", n) for n in ("DEMO_ROOM", "DEMO_START", "DEMO_END"))
    asks = {e["what"] for e in ev if e["what"].startswith("asks for ")}
    assert len(asks) == 1, asks
    w_room, w_hours = asks.pop().removeprefix("asks for ").split(" ")
    w_start, w_end = w_hours.split("-")
    assert w_room == room
    return {"room": room, "date": start.date().isoformat(), "start": start.strftime("%H:%M"),
            "end": end.strftime("%H:%M"), "waiterStart": w_start, "waiterEnd": w_end}


def repeat_split(c: dict) -> dict:
    """One consumer's repeats, split so the parts add up. chaos.py's deposits_check counts, per run, bookings with
    2+ deposit rows (doubleBookings), and among them those with 2+ 'taken' rows (doubleTaken) and two overlapping
    causes: a copy handled twice (doublesFromRedelivery: one Kafka offset in 2+ rows) and copies at 2+ offsets
    (doublesFromTopicDuplicates). Every doubled booking has at least one of the two, so by inclusion–exclusion
    both = R + T − D, exactly. A booking's rows all share one status (common.declined() is fixed per booking), so
    the doubled bookings that aren't doubleTaken were declined twice: no money taken."""
    D, R, T = c["doubleBookings"], c["doublesFromRedelivery"], c["doublesFromTopicDuplicates"]
    both = R + T - D
    assert 0 <= both <= min(R, T), c
    split = {"doubleDeclined": D - c["doubleTaken"],
             "repeatsTopicCopies": T,                 # its event at 2+ offsets in the topic (incl. `both`)
             "repeatsRedeliveredOnly": R - both,      # one copy, handled twice: killed after its commit, before the offset
             "repeatsBoth": both,
             "rowsBeyondSecond": c["extraRows"] - D}  # third (or later) rows of a booking
    assert split["repeatsTopicCopies"] + split["repeatsRedeliveredOnly"] == D
    return split


def literal(node: ast.AST):
    """A constant, or datetime(y, m, d, h, mi), from the code as written."""
    if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "datetime":
        return datetime(*[a.value for a in node.args])
    if isinstance(node, ast.Call) and ast.unparse(node.func) == "os.environ.get":   # its default
        return ast.literal_eval(node.args[1])
    return ast.literal_eval(node)


def assigned(path: Path, name: str):
    """The value a top-level `name = …` (or `a, name, … = …`) gives, read from the code."""
    for node in ast.parse(text(path)).body:
        if isinstance(node, ast.Assign):
            t = node.targets[0]
            names = [e.id for e in t.elts] if isinstance(t, ast.Tuple) else [getattr(t, "id", None)]
            if name in names:
                values = [literal(e) for e in node.value.elts] if isinstance(t, ast.Tuple) else [literal(node.value)]
                return values[names.index(name)]
    raise KeyError(f"{path.name}: {name}")


def producer_settings() -> dict:
    """The Kafka producer settings every writer and relay uses: the dict literal common.producer_config() returns
    (its `bootstrap.servers` and `**extra` left out)."""
    fn = next(n for n in ast.parse(text(APP / "common.py")).body if getattr(n, "name", None) == "producer_config")
    d = next(n.value for n in ast.walk(fn) if isinstance(n, ast.Return))
    return {k.value: ast.literal_eval(v) for k, v in zip(d.keys, d.values)
            if k is not None and k.value != "bootstrap.servers"}


def deposits_rule(saga_out: dict) -> dict:
    """The deposits service's stand-in for a refused card (common.declined(): crc32(f"{DECLINE_SEED}:{id}") %
    DECLINE_EVERY == 0), its constants read from the code, and how many of the saga runs' bookings it declined."""
    runs = [r for m in saga_out["modes"].values() for r in m["runs"]]
    declined_n = sum(r["after"]["declinedByRule"] for r in runs)
    booked_n = sum(r["after"]["bookings"] for r in runs)
    return {"declineEvery": assigned(APP / "common.py", "DECLINE_EVERY"),
            "declineSeed": assigned(APP / "common.py", "DECLINE_SEED"),   # its default: nothing sets DECLINE_SEED
            "depositCents": assigned(APP / "common.py", "DEPOSIT_CENTS"),
            "declinedInSagaRuns": declined_n, "bookingsInSagaRuns": booked_n,
            "declinedPct": round(100 * declined_n / booked_n, 1)}   # computed


def choreo() -> dict:
    runs = [load(f"choreo/seed-{s}.json") for s in SEEDS]
    out = {"kills": CHOREO_KILLS, "maxLifeS": MAX_LIFE_S, "processes": list(runs[0]["processes"]), "runs": []}
    for r in runs:
        out["runs"].append({
            "seed": r["seed"], "chaosS": r["chaosS"], "settleS": r["settleS"],
            "kills": {name: p["kills"] for name, p in r["processes"].items()},
            "atChaosEnd": {k: r["atChaosEnd"][k] for k in OUTCOME_KEYS},
            "after": {k: r["after"][k] for k in OUTCOME_KEYS},
            "bookingsTopic": {k: r["bookingsTopic"][k] for k in ("bookings", "events", "lost", "duplicates")},
            "depositsTopicEvents": r["depositsTopicEvents"]})
    out["lives"] = {name: p["detail"] for name, p in runs[0]["processes"].items()}   # the first run, per process
    R = out["runs"]
    out["totalKills"] = spread([sum(r["kills"].values()) for r in R])
    out["bookings"] = spread([r["after"]["bookings"] for r in R])
    out["pendingAtChaosEnd"] = spread([r["atChaosEnd"]["pending"] for r in R])
    out["halfDone"] = spread([r["after"]["halfDone"] for r in R])
    out["confirmed"] = spread([r["after"]["confirmedWithDeposit"] for r in R])
    out["cancelled"] = spread([r["after"]["cancelledNoDeposit"] for r in R])
    out["duplicatesInTopic"] = spread([r["bookingsTopic"]["duplicates"] for r in R])
    out["settleS"] = spread([r["settleS"] for r in R])        # seconds from the last kill until all had settled
    out["chaosS"] = spread([r["chaosS"] for r in R])
    return out


# ---------------------------------------------------------------- code and quotes
def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / constants, by name, for the code cards."""
    src = text(path)
    lines = src.split("\n")
    tree = ast.parse(src)
    out = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            t = node.targets[0]
            here = [e.id for e in t.elts] if isinstance(t, ast.Tuple) else [getattr(t, "id", None)]
        else:
            here = [getattr(node, "name", None)]
        for name in here:
            if name in names:
                out[name] = lines[node.lineno - 1:node.end_lineno]
    missing = set(names) - set(out)
    assert not missing, f"{path.name}: {missing}"
    return out


def sql_block(path: Path, start: str) -> list[str]:
    """A CREATE TABLE statement from a schema file, as written (from its first line to the closing ');')."""
    lines = text(path).split("\n")
    i = next(i for i, l in enumerate(lines) if l.startswith(start))
    j = next(j for j in range(i, len(lines)) if lines[j].startswith(");"))
    return lines[i:j + 1]


QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "grayCoordinator": {"text": "The protocol works by introducing a commit coordinator.",
                        "source": "Jim Gray, Notes on Data Base Operating Systems, 1978, §5.8.3.3.2"},
    "grayAllOrNone": {"text": "either all the participants commit or that none of them commit (all abort.)",
                      "source": "Jim Gray, Notes on Data Base Operating Systems, 1978, §5.8.3.3.2"},
    "grayWedding": {"text": "It is very similar to the wedding ceremony in which the minister asks \"Do you?\" and the participants say \"I do\"",
                    "source": "Jim Gray, The Transaction Concept: Virtues and Limitations, VLDB 1981, p. 150"},
    "grayAbdicates": {"text": "The participant abdicates the right to unilaterally abort once it says \"I do\" to the prepare request.",
                      "source": "Jim Gray, The Transaction Concept: Virtues and Limitations, VLDB 1981, p. 150"},
    "grayLamportBlocks": {"text": "The classic Two-Phase Commit protocol blocks if the coordinator fails.",
                          "source": "Gray & Lamport, Consensus on Transaction Commit, ACM TODS 2006, abstract"},
    "grayLamportRepaired": {"text": "The failure of that coordinator can cause the protocol to block, with no process knowing the outcome, until the coordinator is repaired.",
                            "source": "Gray & Lamport, Consensus on Transaction Commit, ACM TODS 2006, §1"},
    "pgPrepare": {"text": "PREPARE TRANSACTION prepares the current transaction for two-phase commit.",
                  "source": "PostgreSQL 16 docs, PREPARE TRANSACTION"},
    "pgOnDisk": {"text": "its state is fully stored on disk",
                 "source": "PostgreSQL 16 docs, PREPARE TRANSACTION"},
    "pgNotForApps": {"text": "Unless you're writing a transaction manager, you probably shouldn't be using PREPARE TRANSACTION.",
                     "source": "PostgreSQL 16 docs, PREPARE TRANSACTION (Notes)"},
    "pgUnwise": {"text": "It is unwise to leave transactions in the prepared state for a long time.",
                 "source": "PostgreSQL 16 docs, PREPARE TRANSACTION (Caution)"},
    "pgHoldsLocks": {"text": "the transaction continues to hold whatever locks it held.",
                     "source": "PostgreSQL 16 docs, PREPARE TRANSACTION (Caution)"},
    "pgDefaultOff": {"text": "Setting this parameter to zero (which is the default) disables the prepared-transaction feature.",
                     "source": "PostgreSQL 16 docs, max_prepared_transactions"},
    "pgLockTimeout": {"text": "A value of zero (the default) disables the timeout.",
                      "source": "PostgreSQL 16 docs, lock_timeout"},
    "pgAnySession": {"text": "But you do not have to be in the same session that executed the transaction.",
                     "source": "PostgreSQL 16 docs, COMMIT PREPARED / ROLLBACK PREPARED"},
    "sagaDefinition": {"text": "A LLT is a saga if it can be written as a sequence of transactions that can be interleaved with other transactions",
                       "source": "Garcia-Molina & Salem, Sagas, SIGMOD 1987, abstract"},
    "sagaGuarantee": {"text": "either all the transactions in a saga are successfully completed or compensating transactions are run to amend a partial execution",
                      "source": "Garcia-Molina & Salem, Sagas, SIGMOD 1987, abstract"},
    "sagaSemanticUndo": {"text": "The compensating transaction undoes, from a semantic point of view, any of the actions performed by Tᵢ",
                         "source": "Garcia-Molina & Salem, Sagas, SIGMOD 1987, §1"},
    "sagaNotIsolated": {"text": "Note that other transactions might see the effects of a partial saga execution",
                        "source": "Garcia-Molina & Salem, Sagas, SIGMOD 1987, §1"},
    "debeziumOutbox": {"text": "An outbox pattern implementation avoids inconsistencies between a service’s internal state (as typically persisted in its database) and state in events consumed by services",
                       "source": "Debezium docs, Outbox Event Router"},
    "debeziumDedupe": {"text": "You can use this ID, for example, to remove duplicate messages.",
                       "source": "Debezium docs, Outbox Event Router (id)"},
    "morlingNoSharedTx": {"text": "we cannot have one shared transaction that would span the service’s database as well as Apache Kafka",
                          "source": "Gunnar Morling, Reliable Microservices Data Exchange With the Outbox Pattern, Debezium blog, 2019"},
    "morlingSameTx": {"text": "as part of the same transaction, also a record representing the event to be sent is inserted into that outbox table.",
                      "source": "Gunnar Morling, Debezium blog, 2019"},
    "morlingWal": {"text": "Debezium tails the transaction log (\"write-ahead log\", WAL) of the order service’s Postgres database",
                   "source": "Gunnar Morling, Debezium blog, 2019"},
    "kafkaIdempotent": {"text": "guarantees that resending will not result in duplicate entries in the log.",
                        "source": "Apache Kafka 4.4 docs, Message Delivery Semantics"},
    "kafkaHow": {"text": "the broker assigns each producer an ID and deduplicates messages using a sequence number that is sent by the producer along with every message.",
                 "source": "Apache Kafka 4.4 docs, Message Delivery Semantics"},
    "kafkaSession": {"text": "Finally, the producer can only guarantee idempotence for messages sent within a single session.",
                     "source": "Apache Kafka 4.4.0 KafkaProducer Javadoc"},
    "kafkaAtLeastOnce": {"text": "Kafka guarantees at-least-once delivery by default",
                         "source": "Apache Kafka 4.4 docs, Message Delivery Semantics"},
}

FIELDS = """
The fields (times in ms; counts exact; every chaos run three times with different seeded kill moments, each kept in
`runs` / `each`; `spread` = {each, total, min, max}):
environment   the laptop, Docker, Postgres, Kafka, confluent-kafka (librdkafka) versions (runs/environment.txt)
twopc         disabled: Postgres's default (maxPreparedTransactions "0") and its verbatim error for PREPARE TRANSACTION
              bench: `rounds` × `ops` bookings each way, interleaved: modes one-db (booking + deposit in one database,
              one transaction), two-commits (two databases, two separate commits: not atomic), 2pc (PREPARE in both,
              the decision logged, COMMIT PREPARED in both); each the fastest round by p99: medMs, p99Ms, maxMs,
              sortedMs (every 10th time of that round), every[]; walSyncsPerOpA / B / total (pg_stat_wal's wal_sync
              per booking, all rounds pooled: how often each database waited for its disk); computed.* ratios of the
              medians; check (every 2PC booking has its
              deposit; prepared transactions left: 0)
              block: the coordinator killed right after both databases prepared booking-9000 (room 4B, 10:00–11:00);
              events[] {t (s from the coordinator's start), who, what, waitedS, error}: waiter-1 asks for an
              overlapping hour and waits; Postgres A restarted (host: restartStartS / restartEndS after "prepared");
              waiter-2 asks again after the restart and waits; the operator resolves it by hand (verb) at resolvedAtS;
              preparedA / preparedB / preparedAAfterRestart (pg_prepared_xacts rows), waiting / waitingAfterRestart
              (pg_stat_activity rows waiting on a lock), preparedLocks (pg_locks held by no session), otherRoomMs
              (booking another room meanwhile), readMs / readSees (a read of 4B meanwhile), lockTimeout, lockedS
              (computed: resolvedAtS − killedAtS); demo {room, date, start, end} (the prepared booking, from
              twopc.py's DEMO_ROOM / DEMO_START / DEMO_END) + waiterStart / waiterEnd (from the run's "asks for" events)
saga          `requests` booking requests per run, the orchestrator killed at random (0–maxLifeS s after it's ready)
              until it has asked them all; modes none (no compensation) / compensate (in memory) / saga (a saga log +
              recovery on every start); runs[] {seed, kills, lives, seconds, before (the moment the last request was
              asked), after (after one more, unharmed start: the saga's recovery)}; per outcome a spread over seeds:
              confirmedWithDeposit, cancelledNoDeposit, heldWithoutDeposit (a room held, no deposit), pendingWithDeposit
              (money taken, booking never confirmed), depositWithoutBooking, doubleDeposit, halfDone (the sum of the
              four bad ones), halfDoneBefore, pending, declinedByRule (the deposits service declines ~1 in 10);
              heldWithoutDeposit = heldDeclined (its card was declined) + heldNotDeclined (left by a crash);
              recovered (sagas a crash had cut short, finished by the next start's recovery)
deposits      the deposits service's decline rule, read from common.py: declineEvery (DECLINE_EVERY), declineSeed,
              depositCents; declinedInSagaRuns / bookingsInSagaRuns (all nine saga runs), declinedPct (computed)
dual          the writer killed `kills` times per run: db-first (save, then publish) / kafka-first (publish, then save):
              runs[] {seed, kills, bookings (rows in Postgres A), events (in the topic), lost (saved, never
              published), ghosts (published, never saved), duplicates}; spreads; killsPerBad / badPctOfKills (computed)
outbox        the writer and the relay killed `kills` times each, at the same time; then the relay drains, unharmed:
              runs[] {writerKills, relayKills, bookings, events, lost, ghosts, duplicates (extra copies in the topic),
              duplicateRuns (re-sent batches), unsentAfterChaos, consumers {naive, idempotent}: kills, rows,
              bookingsHandled, missed, extraRows, doubleBookings (bookings handled more than once: 2+ deposit rows),
              doubleTaken (of those, 2+ rows 'taken': a second deposit taken), doubleDeclined (the rest: a declined
              card, declined again; no money), doublesFromRedelivery / doublesFromTopicDuplicates (chaos.py's two
              causes; they OVERLAP: a booking can have both), and the split that adds up to doubleBookings:
              repeatsTopicCopies (its event at 2+ offsets in the topic, = doublesFromTopicDuplicates) +
              repeatsRedeliveredOnly (one copy handled twice: killed after its commit, before Kafka had the offset);
              repeatsBoth (in both: counted in repeatsTopicCopies), rowsBeyondSecond (third or later rows)}.
              Per run, then spreads summed over the three runs (separate stacks: separate bookings).
              The cause split is over doubleBookings: the runs didn't save which cause each doubleTaken booking had.
              producer: the Kafka producer settings of every writer and relay (common.producer_config(), real code)
choreo        the choreographed saga: five processes (writer, relay-bookings, deposits, relay-deposits, bookings) each
              killed `kills` times at the same time, then everything but the writer runs unharmed until settled:
              runs[] {chaosS, settleS, kills per process, atChaosEnd (outcomes when the killing stops), after,
              bookingsTopic {bookings, events, lost, duplicates}, depositsTopicEvents}; spreads (settleS: seconds
              from the last kill until every booking had settled, checked every 0.5 s); lives (the first run's)
code          the real lines by name (writer.py, relay.py, consumer.py, saga.py, twopc.py incl. DEMO_ROOM (the demo's
              room and hours line), common.py's declined / DECLINE_EVERY / DECLINE_SEED / producer_config,
              deposits_api.py; the tables from db/*.sql), for the code cards
quotes        verbatim quotes with their sources (see ../sources.md)
"""


if __name__ == "__main__":
    environment = text(RUNS / "environment.txt").rstrip("\n").split("\n")
    setting = lambda prefix: next(l.split(": ", 1)[1] for l in environment if l.startswith(prefix))
    data = {
        "environment": environment,
        "settings": {"lockTimeout": setting("lock_timeout"), "synchronousCommit": setting("synchronous_commit"),
                     "restartAfterS": RESTART_AFTER_S, "resolveAfterS": RESOLVE_AFTER_S},
        "twopc": twopc(),
        "saga": saga(),
        "deposits": None,
        "dual": dual(),
        "outbox": outbox(),
        "choreo": choreo(),
        "code": {**functions(APP / "writer.py", "save_then_publish", "publish_then_save", "save_with_outbox",
                             "publish", "INSERT_BOOKING", "INSERT_EVENT"),
                 **functions(APP / "relay.py", "relay_once"),
                 **functions(APP / "consumer.py", "take_deposit_naive", "take_deposit_idempotent", "settle_booking"),
                 **functions(APP / "saga.py", "take_deposit", "book", "without_compensation", "with_compensation",
                             "saga_start", "saga_finish", "recover"),
                 **functions(APP / "twopc.py", "two_phase_commit", "one_database", "two_commits", "DEMO_ROOM"),
                 **functions(APP / "common.py", "declined", "DECLINE_EVERY", "DECLINE_SEED", "producer_config"),
                 "deposits_take_deposit": functions(APP / "deposits_api.py", "take_deposit")["take_deposit"],
                 "outbox_table": sql_block(HERE / "db" / "bookings.sql", "CREATE TABLE outbox"),
                 "sagas_table": sql_block(HERE / "db" / "bookings.sql", "CREATE TABLE sagas"),
                 "processed_events_table": sql_block(HERE / "db" / "deposits.sql", "CREATE TABLE processed_events")},
        "quotes": QUOTES,
    }
    data["deposits"] = deposits_rule(data["saga"])
    s = ["HLD18 numbers (from runs/):", ""]
    t = data["twopc"]
    s.append(f"2pc disabled: max_prepared_transactions {t['disabled']['maxPreparedTransactions']}, error {t['disabled']['error']}")
    for mode, m in t["bench"]["modes"].items():
        s.append(f"2pc bench {mode} (round {m['round']}, fastest by p99, {m['ops']} ops): med {m['medMs']} p99 {m['p99Ms']} max {m['maxMs']} ms; "
                 f"WAL syncs per booking A {m['walSyncsPerOpA']} + B {m['walSyncsPerOpB']} = {m['walSyncsPerOp']}; "
                 f"rounds {[(e['round'], e['medMs'], e['p99Ms']) for e in m['every']]}")
    s.append(f"2pc computed {t['bench']['computed']}, check {t['bench']['check']}")
    b = t["block"]
    s.append(f"2pc block: killed at {b['killedAtS']} s, resolved ({b['verb']}) at {b['resolvedAtS']} s, locked {b['lockedS']} s; "
             f"waiter-1 {b['waiter1']}; waiter-2 {b['waiter2']}; back at {b['backAtS']} s; host {b['host']}; other room {b['otherRoomMs']} ms; "
             f"read {b['readMs']} ms sees {b['readSees']}; lock_timeout {b['lockTimeout']}")
    s.append(f"    prepared A {b['preparedA']}; B {b['preparedB']}; A after restart {b['preparedAAfterRestart']}; after {b['preparedAAfter']} / {b['preparedBAfter']}")
    s.append(f"    waiting {b['waiting']}; after restart {b['waitingAfterRestart']}; room 4B {b['room4B']}")
    s.append(f"    demo slot {b['demo']}")
    d = data["deposits"]
    s.append(f"deposits rule: declines when crc32('{d['declineSeed']}:<id>') % {d['declineEvery']} == 0; declined "
             f"{d['declinedInSagaRuns']} of {d['bookingsInSagaRuns']} saga-run bookings ({d['declinedPct']} %, computed)")
    s.append("")
    for mode, m in data["saga"]["modes"].items():
        s.append(f"saga {mode}: kills {m['kills']['each']}; half-done before recovery {m['halfDoneBefore']['each']}, after {m['halfDone']['each']}; "
                 f"recovered {m['recovered']['each']}; held {m['heldWithoutDeposit']['each']} (declined {m['heldDeclined']['each']}, "
                 f"not declined {m['heldNotDeclined']['each']}); pending with deposit {m['pendingWithDeposit']['each']}")
        for r in m["runs"]:
            s.append(f"    seed {r['seed']} ({r['kills']} kills, {r['seconds']} s): before {r['before']}")
            s.append(f"                     after  {r['after']}")
    s.append("")
    for mode, m in data["dual"]["modes"].items():
        s.append(f"dual {mode}: kills {m['kills']['each']} bookings {m['bookings']['each']} events {m['events']['each']} "
                 f"lost {m['lost']['each']} ghosts {m['ghosts']['each']} dups {m['duplicates']['each']}; "
                 f"one bad per {m['killsPerBad']} kills ({m['badPctOfKills']} %)")
    o = data["outbox"]
    s.append(f"outbox: writer kills {o['writerKills']['each']} relay kills {o['relayKills']['each']} bookings {o['bookings']['each']} "
             f"events {o['events']['each']} lost {o['lost']['each']} ghosts {o['ghosts']['each']} duplicates {o['duplicates']['each']} "
             f"runs {o['duplicateRuns']['each']}")
    for v, c in o["consumers"].items():
        s.append(f"    consumer {v}: kills {c['kills']['each']} double bookings {c['doubleBookings']['each']} double taken {c['doubleTaken']['each']} "
                 f"(declined twice {c['doubleDeclined']['each']}); from redelivery {c['doublesFromRedelivery']['each']} from topic dups "
                 f"{c['doublesFromTopicDuplicates']['each']} (overlap: both {c['repeatsBoth']['each']}); split = topic copies "
                 f"{c['repeatsTopicCopies']['each']} + redelivered only {c['repeatsRedeliveredOnly']['each']}; third+ rows "
                 f"{c['rowsBeyondSecond']['each']}; missed {c['missed']['each']}")
    s.append(f"    producer {o['producer']}")
    c = data["choreo"]
    s.append(f"choreo: kills {c['totalKills']['each']} bookings {c['bookings']['each']} pending at chaos end {c['pendingAtChaosEnd']['each']} "
             f"half-done after {c['halfDone']['each']} confirmed {c['confirmed']['each']} cancelled {c['cancelled']['each']} "
             f"topic dups {c['duplicatesInTopic']['each']}")
    for r in c["runs"]:
        s.append(f"    seed {r['seed']}: chaos {r['chaosS']} s, settle {r['settleS']} s, kills {r['kills']}, at end {r['atChaosEnd']}, after {r['after']}")
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))

    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld18-distributed-transactions-2pc-sagas-and-the-outbox/code/make_hld18_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD18 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
