"""Turns HLD14's saved runs into the video's data file, so no scene retypes a number.

    python make_hld14_data.py
writes remotion/src/episodes/hld14/hld14Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import csv
import json
import math
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld14" / "hld14Data.ts"
sys.path.insert(0, str(HERE))
from run_experiments import (DELAY_MS, FAILOVER_KILL_AFTER, FAILOVER_MODES, FAILOVER_ROUNDS,  # noqa: E402
                             FAILOVER_WRITERS, LAG_BATCH, LAG_MODES, LAG_SECONDS, LAG_WRITERS, MIX_SECONDS, MIX_VUS,
                             MIX_WRITE_PCT, MONO_GAP_MS, MONO_MODES, MONO_READS, MONO_TRIES, REPLICA_SETS, ROUNDS,
                             SLOW_CPUS, STALE_MODES, STALE_TRIES, STALE_USERS, STALE_WRITERS, STALL_MODES,
                             STALL_PAUSE, STALL_RESUME, STALL_SECONDS, STALL_WRITERS, STICKY_MS, SYNC_COUNT,
                             SYNC_MODES, WAIT_MS)


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def pct(values: list[float], p: float) -> float:
    """The p-th percentile by nearest rank."""
    v = sorted(values)
    k = max(1, math.ceil(p / 100 * len(v)))
    return v[k - 1]


def r2(x: float | None, n: int = 2):
    return None if x is None else round(x, n)


def histogram(ms: list[float], edges: list[float]) -> list[dict]:
    return [{"fromMs": a, "toMs": b, "count": sum(1 for x in ms if a <= x < b)} for a, b in zip(edges, edges[1:])]


# ---------------------------------------------------------------- the change request: read replicas
def replicas() -> dict:
    out = {"vus": MIX_VUS, "seconds": MIX_SECONDS, "writePct": MIX_WRITE_PCT, "rounds": ROUNDS,
           "rule": "each setup's best round by reads a second (a pause on the laptop only ever slows it down)",
           "configs": {}}
    for count, names in REPLICA_SETS.items():
        runs = []
        for n in range(1, ROUNDS + 1):
            name = f"replicas/round-{n}/{count}"
            c = load(f"{name}-counts.json")
            with open(RUNS / f"{name}-requests.csv", newline="", encoding="utf-8") as f:
                rows = [(float(r["start_unix"]), float(r["ms"]), int(r["status"]), r["kind"]) for r in csv.DictReader(f)]
            span = max(s + ms / 1000 for s, ms, _, _ in rows) - min(s for s, *_ in rows)
            reads = [ms for _, ms, st, k in rows if k == "read" and st == 200]
            writes = [ms for _, ms, st, k in rows if k == "write" and st == 201]
            failed = sum(1 for _, _, st, k in rows if st not in (200, 201))
            wall = c["wallS"]
            runs.append({"round": n, "readsPerSecond": round(len(reads) / span, 1),
                         "writesPerSecond": round(len(writes) / span, 1), "reads": len(reads), "writes": len(writes),
                         "failed": failed, "readMedMs": r2(pct(reads, 50)), "readP99Ms": r2(pct(reads, 99)),
                         "writeMedMs": r2(pct(writes, 50)), "writeP99Ms": r2(pct(writes, 99)),
                         "cpuPct": {s: round(100 * v / wall, 1) for s, v in c["cpuS"].items()},
                         "byServer": c["service"]["byServer"]})
        best = max(runs, key=lambda r: r["readsPerSecond"])
        keep = ("round", "readsPerSecond", "writesPerSecond", "readP99Ms")
        out["configs"][count] = {**best, "replicas": [x for x in names.split(",") if x],
                                 "every": [{k: r[k] for k in keep} for r in runs]}
    base = out["configs"]["0"]["readsPerSecond"]
    out["computed"] = {f"times{k}": round(v["readsPerSecond"] / base, 2) for k, v in out["configs"].items()}
    return out


# ---------------------------------------------------------------- replication lag
LAG_EDGES = [-5, 0, 0.5, 1, 1.5, 2, 3, 4, 5, 7.5, 10, 15, 20, 30, 50, 75, 100, 150, 200, 300, 500, 750, 1000,
             1500, 2000, 3000, 5000, 7500, 10000, 15000, 20000, 30000]


def lag() -> dict:
    out = {"probeEveryMs": 20, "seconds": LAG_SECONDS, "writers": LAG_WRITERS, "batch": LAG_BATCH,
           "slowCpus": SLOW_CPUS, "rounds": ROUNDS, "modes": {}}
    for mode in LAG_MODES:
        every, pooled, pg_lag = [], [], []
        for n in range(1, ROUNDS + 1):
            d = load(f"lag/round-{n}/{mode}.json")
            pg_lag += [row[6] for t, rows in d["samples"] for row in rows if row[0] == "replica1" and row[6] is not None]
            probes = d["probes"]
            t0 = probes[0][1]
            lags = [(s - a) * 1000 for i, a, s in probes if s is not None]
            pooled += lags
            # replica1's own report on the primary (pg_stat_replication), every 100 ms
            rep = [(t, next((row for row in rows if row[0] == "replica1"), None)) for t, rows in d["samples"]]
            every.append({"round": n, "probes": len(probes), "seen": len(lags), "medMs": r2(pct(lags, 50)),
                          "p99Ms": r2(pct(lags, 99)), "maxMs": r2(max(lags)), "minMs": r2(min(lags)),
                          "writeRowsPerSecond": d["writeRowsPerSecond"],
                          "walMBPerSecond": round(d["walBytesPerSecond"] / 1e6, 2), "looks": d["looks"],
                          "series": [[round(a - t0, 3), r2((s - a) * 1000)] for i, a, s in probes if s is not None],
                          "replayLagBytes": [[t, row[3]] for t, row in rep if row],
                          "replayLagMs": [[t, r2(row[6])] for t, row in rep if row and row[6] is not None]})
        mid = sorted(every, key=lambda r: r["p99Ms"])[len(every) // 2]   # the middle round by p99: a typical run
        out["modes"][mode] = {
            "medMs": r2(pct(pooled, 50)), "p99Ms": r2(pct(pooled, 99)), "maxMs": r2(max(pooled)),
            "minMs": r2(min(pooled)), "count": len(pooled), "beforeAckPct": round(100 * sum(x <= 0 for x in pooled) / len(pooled), 1),
            "pgReplayLagMedMs": r2(pct(pg_lag, 50)), "pgReplayLagMaxMs": r2(max(pg_lag)), "pgSamples": len(pg_lag),
            "writeRowsPerSecondMed": r2(statistics.median(r["writeRowsPerSecond"] for r in every), 1),
            "histogram": histogram(pooled, LAG_EDGES), "typicalRound": mid["round"],
            "every": [{k: v for k, v in r.items() if k not in ("series", "replayLagBytes", "replayLagMs")} for r in every],
            "series": mid["series"], "replayLagBytes": mid["replayLagBytes"], "replayLagMs": mid["replayLagMs"]}
    return out


# ---------------------------------------------------------------- stale reads, read-your-writes, monotonic reads
def stale() -> dict:
    out = {"tries": STALE_TRIES, "users": STALE_USERS, "writers": STALE_WRITERS, "stickyMs": STICKY_MS,
           "waitMs": WAIT_MS, "rounds": ROUNDS, "modes": {}}
    for mode in STALE_MODES:
        rounds, reads, writes, waits, primary_reads = [], [], [], [], 0
        example, grid = None, None
        for n in range(1, ROUNDS + 1):
            d = load(f"stale/round-{n}/{mode}.json")
            c = load(f"stale/round-{n}/{mode}-counts.json")
            tries = d["tries"]
            missing = [t for t in tries if t["missing"]]
            rounds.append({"round": n, "missing": len(missing), "tries": len(tries),
                           "fromPrimary": sum(t["reads"][0]["from"] == "primary" for t in tries)})
            reads += [t["reads"][0]["ms"] for t in tries]
            writes += [t["writeMs"] for t in tries]
            primary_reads += rounds[-1]["fromPrimary"]
            waits += [w[0] for w in c["service"]["waits"]]
            if n == 1:
                grid = "".join("1" if t["missing"] else "0" for t in tries)
            if example is None and missing:
                t = missing[0]
                example = {"round": n, "try": t["try"], "id": t["id"], "lsn": t["lsn"], "replayed": t["reads"][0]["replayed"],
                           "from": t["reads"][0]["from"], "readAfterMs": r2(t["reads"][0]["at"] * 1000),
                           "behindBytes": lsn_bytes(t["lsn"]) - lsn_bytes(t["reads"][0]["replayed"])}
        total = sum(r["missing"] for r in rounds)
        out["modes"][mode] = {"missing": total, "tries": sum(r["tries"] for r in rounds),
                              "missingPct": round(100 * total / sum(r["tries"] for r in rounds), 2),
                              "missingPerRound": [r["missing"] for r in rounds], "grid": grid,
                              "fromPrimaryPct": round(100 * primary_reads / len(reads), 1),
                              "readMedMs": r2(pct(reads, 50)), "readP99Ms": r2(pct(reads, 99)),
                              "writeMedMs": r2(pct(writes, 50)), "writeP99Ms": r2(pct(writes, 99)),
                              "example": example}
        if waits:
            out["modes"][mode]["wait"] = {"medMs": r2(pct(waits, 50)), "p99Ms": r2(pct(waits, 99)),
                                          "maxMs": r2(max(waits)), "count": len(waits)}
    return out


def lsn_bytes(lsn: str | None) -> int | None:
    if not lsn:
        return None
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def monotonic() -> dict:
    out = {"tries": MONO_TRIES, "reads": MONO_READS, "gapMs": MONO_GAP_MS, "delayMs": DELAY_MS, "rounds": ROUNDS,
           "modes": {}}
    for mode in MONO_MODES:
        rounds, story = [], None
        for n in range(1, ROUNDS + 1):
            tries = load(f"monotonic/round-{n}/{mode}.json")["tries"]
            rounds.append({"round": n, "wentBack": sum(t["wentBack"] for t in tries),
                           "firstMissing": sum(t["missing"] for t in tries), "tries": len(tries)})
            if story is None and mode == "replicas":
                t = next((t for t in tries if t["wentBack"]), None)
                if t:
                    story = {"round": n, "try": t["try"], "reads": [{k: r[k] for k in ("found", "from", "at", "ms")}
                                                                    for r in t["reads"]]}
            if story is None and mode == "pinned":
                t = next((t for t in tries if t["missing"]), tries[0])
                story = {"round": n, "try": t["try"], "reads": [{k: r[k] for k in ("found", "from", "at", "ms")}
                                                                for r in t["reads"]]}
        out["modes"][mode] = {"wentBack": sum(r["wentBack"] for r in rounds),
                              "wentBackPct": round(100 * sum(r["wentBack"] for r in rounds) / sum(r["tries"] for r in rounds), 2),
                              "firstMissing": sum(r["firstMissing"] for r in rounds),
                              "tries": sum(r["tries"] for r in rounds), "every": rounds, "story": story}
    return out


# ---------------------------------------------------------------- synchronous replication
SYNC_EDGES = [0, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 7.5, 10, 15, 20, 30, 40, 50, 60, 75, 100, 150, 200, 500]


def sync() -> dict:
    out = {"count": SYNC_COUNT, "rounds": ROUNDS, "delayMs": DELAY_MS,
           "rule": "the fastest round by p99 (a pause on the laptop only ever adds delay)", "modes": {}}
    for mode, (names, commit) in SYNC_MODES.items():
        runs = []
        for n in range(1, ROUNDS + 1):
            d = load(f"sync/round-{n}/{mode}.json")
            ms = d["ms"]
            runs.append({"round": n, "count": len(ms), "medMs": r2(pct(ms, 50), 3), "p99Ms": r2(pct(ms, 99), 3),
                         "maxMs": r2(max(ms), 3), "standbys": d["standbys"], "ms": ms})
        best = min(runs, key=lambda r: r["p99Ms"])
        out["modes"][mode] = {"standbys": names, "commit": commit, "round": best["round"], "count": best["count"],
                              "medMs": best["medMs"], "p99Ms": best["p99Ms"], "maxMs": best["maxMs"],
                              "histogram": histogram(best["ms"], SYNC_EDGES),
                              "every": [{k: r[k] for k in ("round", "medMs", "p99Ms", "maxMs")} for r in runs]}
    a = out["modes"]["async"]["medMs"]
    out["computed"] = {f"{m}TimesAsync": round(v["medMs"] / a, 1) for m, v in out["modes"].items() if m != "async"}
    return out


def stall() -> dict:
    out = {"writers": STALL_WRITERS, "seconds": STALL_SECONDS, "pauseAtS": STALL_PAUSE, "resumeAtS": STALL_RESUME,
           "sliceMs": 100, "modes": {}}
    for mode, names in STALL_MODES.items():
        d = load(f"stall/{mode}.json")
        h = load(f"stall/{mode}-host.json")
        ends = d["ends"]
        n = int(STALL_SECONDS * 10)
        per = [0] * n
        for t in ends:
            if 0 <= t < STALL_SECONDS:
                per[int(t * 10)] += 1
        # the pause, as the host timed it (docker pause / unpause), shrunk by 0.3 s at each end: the driver's clock
        # starts a little before the host's (the "ready" line takes a moment to arrive)
        lo, hi = h["pausedAtS"] + 0.3, h["resumedAtS"] - 0.3
        during = sum(1 for t in ends if lo <= t < hi)
        before = sum(1 for t in ends if 1 <= t < h["pausedAtS"])
        gaps = sorted(b - a for a, b in zip(ends, ends[1:]))
        out["modes"][mode] = {"standbys": names, "commits": len(ends), "per100ms": per,
                              "pausedAtS": h["pausedAtS"], "resumedAtS": h["resumedAtS"],
                              "duringPause": during, "perSecondBefore": round(before / (h["pausedAtS"] - 1), 1),
                              "perSecondDuring": round(during / (hi - lo), 1),
                              "longestGapMs": round(gaps[-1] * 1000, 1) if gaps else None, "stuck": d["stuck"],
                              "pauseS": round(h["resumedAtS"] - h["pausedAtS"], 2)}
    return out


# ---------------------------------------------------------------- failover
def failover() -> dict:
    out = {"writers": FAILOVER_WRITERS, "killAfterS": FAILOVER_KILL_AFTER, "rounds": FAILOVER_ROUNDS,
           "checkMs": 100, "misses": 3, "modes": {}}
    all_downs, all_parts = [], []
    for mode, (names, promote, kill) in FAILOVER_MODES.items():
        rounds = []
        for n in range(1, FAILOVER_ROUNDS + 1):
            d = load(f"failover/{mode}-{n}.json")
            e = d["events"]
            fail = e["first failed write"]
            old = RUNS / f"failover/{mode}-{n}-old-primary.json"
            samples = d["lastSamples"]
            last = samples[-1] if samples else None
            r1 = next((row for row in last[1] if row[0] == promote), None) if last else None
            rounds.append({"round": n, "ackedBefore": d["ackedBefore"], "lost": d["lost"],
                           "lostMsBeforeFailure": d["lostAfterMs"], "unknown": d["unknown"],
                           "unknownWritten": d["unknownWritten"], "writesPerSecond": d["writesPerSecond"],
                           "detectMs": round((e["declared dead"] - fail) * 1000, 1),
                           "promoteMs": round((e["promoted"] - e["declared dead"]) * 1000, 1),
                           "reconnectMs": round((e["first write on the new primary"] - e["promoted"]) * 1000, 1),
                           "downMs": round((e["first write on the new primary"] - fail) * 1000, 1),
                           "afterMissing": d["afterMissing"],
                           "lastSample": {"agoMs": round((fail - last[0]) * 1000, 1), "sentBytes": r1[1],
                                          "writeBytes": r1[2], "flushBytes": r1[3], "replayBytes": r1[4],
                                          "syncState": r1[5]} if r1 else None,
                           "oldPrimaryHas": json.loads(text(old))["oldPrimaryHas"] if old.exists() else None})
        downs = [r["downMs"] for r in rounds]
        all_downs.extend(downs)
        out["modes"][mode] = {"standbys": names, "promoted": promote, "killed": list(kill),
                              "lost": [r["lost"] for r in rounds], "lostTotal": sum(r["lost"] for r in rounds),
                              "ackedTotal": sum(r["ackedBefore"] for r in rounds),
                              "downMedMs": r2(statistics.median(downs), 1), "downMinMs": min(downs),
                              "downMaxMs": max(downs), "rounds": rounds,
                              "oldPrimaryHasTotal": sum(r["oldPrimaryHas"] or 0 for r in rounds),
                              "unknownTotal": sum(r["unknown"] for r in rounds),
                              "unknownWrittenTotal": sum(r["unknownWritten"] for r in rounds),
                              "lostWithinMs": max((max(r["lostMsBeforeFailure"]) for r in rounds if r["lost"]), default=None),
                              "writesPerSecondMed": r2(statistics.median(r["writesPerSecond"] for r in rounds), 1),
                              "detectMedMs": r2(statistics.median(r["detectMs"] for r in rounds), 1),
                              "promoteMedMs": r2(statistics.median(r["promoteMs"] for r in rounds), 1)}
        all_parts.extend((r["detectMs"], r["promoteMs"], r["reconnectMs"]) for r in rounds)
    out["downMedMsAll"] = r2(statistics.median(all_downs), 1)
    out["detectMedMsAll"] = r2(statistics.median(x[0] for x in all_parts), 1)
    out["promoteMedMsAll"] = r2(statistics.median(x[1] for x in all_parts), 1)
    out["reconnectMedMsAll"] = r2(statistics.median(x[2] for x in all_parts), 1)
    return out


# ---------------------------------------------------------------- code and quotes
def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / constants, by name, for the code cards."""
    src = text(path)
    lines = src.split("\n")
    tree = ast.parse(src)
    out = {}
    for node in tree.body:
        name = getattr(node, "name", None) or (node.targets[0].id if isinstance(node, ast.Assign)
                                              and isinstance(node.targets[0], ast.Name) else None)
        if name in names:
            out[name] = lines[node.lineno - 1:node.end_lineno]
    missing = set(names) - set(out)
    assert not missing, f"not found in {path.name}: {missing}"
    return out


def lines_between(path: Path, first: str, last: str) -> list[str]:
    """The lines of a file from the one containing `first` to the one containing `last` (both kept)."""
    lines = text(path).split("\n")
    i = next(k for k, l in enumerate(lines) if first in l)
    j = next(k for k, l in enumerate(lines) if k >= i and last in l)
    return lines[i:j + 1]


QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "pgAsyncDefault": {"text": "Streaming replication is asynchronous by default", "source": "PostgreSQL 16 docs §27.2.5",
                       "url": "https://www.postgresql.org/docs/16/warm-standby.html"},
    "pgSmallDelay": {"text": "there is a small delay between committing a transaction in the primary and the changes becoming visible in the standby.",
                     "source": "PostgreSQL 16 docs §27.2.5", "url": "https://www.postgresql.org/docs/16/warm-standby.html"},
    "pgUnderOneSecond": {"text": "typically under one second assuming the standby is powerful enough to keep up with the load.",
                         "source": "PostgreSQL 16 docs §27.2.5", "url": "https://www.postgresql.org/docs/16/warm-standby.html"},
    "pgEventually": {"text": "We say that data on the standby is eventually consistent with the primary.",
                     "source": "PostgreSQL 16 docs §27.4.1", "url": "https://www.postgresql.org/docs/16/hot-standby.html"},
    "pgHotStandby": {"text": "the ability to connect to the server and run read-only queries while the server is in archive recovery or standby mode",
                     "source": "PostgreSQL 16 docs §27.4", "url": "https://www.postgresql.org/docs/16/hot-standby.html"},
    "pgDataLoss": {"text": "If the primary server crashes then some transactions that were committed may not have been replicated to the standby server, causing data loss.",
                   "source": "PostgreSQL 16 docs §27.2.8", "url": "https://www.postgresql.org/docs/16/warm-standby.html"},
    "pgRemoteApply": {"text": "In simple cases, this allows for load balancing with causal consistency.",
                      "source": "PostgreSQL 16 docs §27.2.8.1", "url": "https://www.postgresql.org/docs/16/warm-standby.html"},
    "pgNeverComplete": {"text": "Such transaction commits may never be completed if any one of the synchronous standbys should crash.",
                        "source": "PostgreSQL 16 docs §27.2.8.4", "url": "https://www.postgresql.org/docs/16/warm-standby.html"},
    "pgReplayLag": {"text": "For an asynchronous standby, the replay_lag column approximates the delay before recent transactions became visible to queries.",
                    "source": "PostgreSQL 16 docs §28.2.4", "url": "https://www.postgresql.org/docs/16/monitoring-stats.html"},
    "terryRyw": {"text": "Read Your Writes - read operations reflect previous writes.",
                 "source": "Terry et al., PDIS 1994", "url": "https://pages.cs.wisc.edu/~remzi/Classes/739/Fall2016/Papers/bayou-sessions94.pdf",
                 "year": 1994},
    "terryMr": {"text": "Monotonic Reads - successive reads reflect a non-decreasing set of writes.",
                "source": "Terry et al., PDIS 1994", "url": "https://pages.cs.wisc.edu/~remzi/Classes/739/Fall2016/Papers/bayou-sessions94.pdf",
                "year": 1994},
    "terryMissing": {"text": "update a database and then immediately read from the database only to discover that the update appears to be missing",
                     "source": "Terry et al., PDIS 1994, §3.1", "url": "https://pages.cs.wisc.edu/~remzi/Classes/739/Fall2016/Papers/bayou-sessions94.pdf"},
    "githubIncident": {"text": "GitHub experienced an incident that resulted in degraded service for 24 hours and 11 minutes.",
                       "source": "GitHub, October 21 post-incident analysis (2018)",
                       "url": "https://blog.github.com/news-insights/company-news/oct21-post-incident-analysis/",
                       "year": 2018, "hours": 24, "minutes": 11},
    "githubLink": {"text": "Connectivity between these locations was restored in 43 seconds", "seconds": 43,
                   "source": "GitHub, October 21 post-incident analysis (2018)",
                   "url": "https://blog.github.com/news-insights/company-news/oct21-post-incident-analysis/"},
    "githubUnreplicated": {"text": "The database servers in the US East Coast data center contained a brief period of writes that had not been replicated",
                           "source": "GitHub, October 21 post-incident analysis (2018)",
                           "url": "https://blog.github.com/news-insights/company-news/oct21-post-incident-analysis/"},
    "github954": {"text": "one of our busiest clusters had 954 writes in the affected window.", "writes": 954,
                  "source": "GitHub, October 21 post-incident analysis (2018)",
                  "url": "https://blog.github.com/news-insights/company-news/oct21-post-incident-analysis/"},
    "awsAsync": {"text": "When you make updates to the primary DB instance, Amazon RDS copies them asynchronously to the read replica.",
                 "source": "Amazon RDS User Guide, read replicas",
                 "url": "https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_ReadRepl.html"},
    "awsStandby": {"text": "Replication with the standby replica is synchronous. Unlike a read replica, a standby replica can't serve read traffic.",
                   "source": "Amazon RDS User Guide, read replicas",
                   "url": "https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_ReadRepl.html"},
    "awsFailover": {"text": "Failover times are typically 60–120 seconds.", "fromS": 60, "toS": 120,
                    "source": "Amazon RDS User Guide, Multi-AZ failover",
                    "url": "https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.MultiAZ.Failover.html"},
    "patroniTtl": {"text": "Think of it as the length of time before initiation of the automatic failover process. Default value: 30",
                   "seconds": 30, "source": "Patroni docs, dynamic configuration (ttl)",
                   "url": "https://patroni.github.io/latest/dynamic_configuration.html"},
    "dynamo": {"text": "an always writeable data store where no updates are rejected due to failures or concurrent writes.",
               "source": "DeCandia et al., Dynamo, SOSP 2007, §4", "year": 2007,
               "url": "https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf"},
}

FIELDS = """
HLD14: replication. One Postgres 16 primary and two streaming replicas (hot standbys), 1 CPU each; replica2 behind
`link`, settings.delayMs each way. Timed runs: three interleaved rounds; counts pooled over the rounds, their spread in
every[] / missingPerRound.
settings: delayMs (the link to replica2, each way), serverCpus, slowCpus, stickyMs, waitMs; environment[] (runs/environment.txt).
replicas (the change request, 95 % day views + 5 % bookings, vus flat out, seconds s, 3 rounds; reads on the primary
  ("0"), on replica1 ("1"), round robin on both ("2")): configs.<n>: the best round by reads a second: readsPerSecond,
  writesPerSecond, reads, writes, failed, readMedMs / readP99Ms, writeMedMs / writeP99Ms, cpuPct.<container> (CPU
  seconds / wall seconds × 100), byServer (reads each server answered), replicas[], every[] (round, readsPerSecond,
  writesPerSecond, readP99Ms); computed.times<n> (reads a second ÷ configs.0's).
lag (a probe write every probeEveryMs ms for seconds s, watched on replica1; idle / busy (writers × batch bookings per
  transaction) / slow (busy, replica1 at slowCpus CPU)): modes.<m>: medMs, p99Ms, maxMs, minMs, count, beforeAckPct
  (probes seen before the primary's "done" reached the driver), pgReplayLagMedMs / pgReplayLagMaxMs / pgSamples
  (pg_stat_replication's own replay_lag for replica1, every 100 ms, all rounds), writeRowsPerSecondMed (the write
  load, the median round), histogram[] {fromMs, toMs, count} (all rounds),
  typicalRound (the middle round by p99), series[] [seconds since the first probe, lag ms] of that round,
  replayLagBytes[] / replayLagMs[] [seconds, value] (pg_stat_replication every 100 ms, that round), every[] per round
  (medMs, p99Ms, maxMs, writeRowsPerSecond, walMBPerSecond, looks).
stale (tries people book then read straight away, users at a time, while writers write): modes.near (reads from
  replica1) / far (from replica2, delayMs away) and three fixes, all on replica2: sticky (stickyMs on the primary after
  a write) / lsn (wait until replica2 has replayed the write's LSN, at most waitMs, then the primary) / remote-apply
  (the booking's commit waits until replica2 has applied it): missing (first reads without the new booking, all
  rounds), missingPct, tries,
  missingPerRound[], grid (round 1, one character per try: 1 = missing), fromPrimaryPct (first reads answered by the
  primary), readMedMs / readP99Ms (the read's own time, as the driver saw it), writeMedMs / writeP99Ms (the booking's
  POST), example (the first missing try: lsn written, replayed on the replica at the read, behindBytes, readAfterMs),
  wait (lsn only: the service's waits for replica2, medMs / p99Ms / maxMs / count).
monotonic (tries people book, then read reads times gapMs apart; replica2 is delayMs away): modes.replicas (round
  robin) / pinned (one person, one replica): wentBack (saw the booking, then didn't), wentBackPct, firstMissing, tries,
  every[],
  story (one try's reads: found, from, at s after the write, ms).
sync (count commits one after another, each its own transaction): modes.async / sync-near / apply-near / sync-far:
  standbys, commit (synchronous_commit), the fastest round by p99: round, count, medMs, p99Ms, maxMs, histogram[];
  every[]; computed.<mode>TimesAsync (medians).
stall (writers book flat out for seconds s; replica1 frozen (docker pause) from pausedAtS to resumedAtS):
  modes.first ('replica1') / any ('ANY 1 (replica1, replica2)'): commits, per100ms[] (sliceMs slices), duringPause,
  perSecondBefore, perSecondDuring, longestGapMs, stuck (writers still waiting at the end), pauseS.
failover (writers flat out; killAfterS s in, the killed[] containers get SIGKILL; a watchdog (a TCP connect to the
  primary every checkMs ms) promotes the `promoted` replica after misses failed checks; rounds per mode, each on a
  fresh stack): modes.async-near (replica1 promoted, the primary killed) / async-far (replica2 promoted, the primary
  and its link killed together: the site goes dark) / sync-far (the same, replica2 synchronous): standbys, promoted,
  killed[], lost[] (acknowledged bookings the new primary doesn't have, per round), lostTotal, ackedTotal,
  lostWithinMs (the oldest lost write was acknowledged this long before writes started failing), oldPrimaryHasTotal,
  unknownTotal / unknownWrittenTotal (writes in flight at the crash: no answer; of them, found on the new primary),
  writesPerSecondMed, detectMedMs, promoteMedMs, downMedMs / downMinMs / downMaxMs (first failed write → first write
  on the new primary), rounds[] (ackedBefore, lost, lostMsBeforeFailure[], unknown, unknownWritten, detectMs,
  promoteMs, reconnectMs, downMs, writesPerSecond, afterMissing, lastSample {agoMs, sentBytes, writeBytes,
  flushBytes, replayBytes, syncState}: the promoted replica's distance behind just before, oldPrimaryHas: of the
  lost, how many the old primary still had when started again); downMedMsAll / detectMedMsAll / promoteMedMsAll /
  reconnectMedMsAll (every round of every mode).
code: the real lines by name (router.py, service.py, link.py). quotes: verbatim, with sources (see sources.md).
"""


def summary(data: dict) -> list[str]:
    s = ["HLD14 numbers (from runs/):", ""]
    r = data["replicas"]
    for k, c in r["configs"].items():
        s.append(f"replicas {k} ({c['replicas']}): best round {c['round']}: {c['readsPerSecond']} reads/s, {c['writesPerSecond']} writes/s, "
                 f"read med {c['readMedMs']} p99 {c['readP99Ms']} ms, write med {c['writeMedMs']} p99 {c['writeP99Ms']} ms, failed {c['failed']}; "
                 f"CPU % {c['cpuPct']}; by server {c['byServer']}")
        for e in c["every"]:
            s.append(f"    round {e['round']}: {e['readsPerSecond']} reads/s, {e['writesPerSecond']} writes/s, read p99 {e['readP99Ms']} ms")
    s.append(f"computed: {r['computed']}")
    s.append("")
    for m, x in data["lag"]["modes"].items():
        s.append(f"lag {m}: {x['count']} probes, med {x['medMs']} p99 {x['p99Ms']} max {x['maxMs']} min {x['minMs']} ms, "
                 f"seen before the ack {x['beforeAckPct']} %, typical round {x['typicalRound']}")
        for e in x["every"]:
            s.append(f"    round {e['round']}: med {e['medMs']} p99 {e['p99Ms']} max {e['maxMs']} ms, {e['writeRowsPerSecond']} rows/s, "
                     f"{e['walMBPerSecond']} MB WAL/s, {e['looks']} looks, {e['seen']} of {e['probes']} seen")
    s.append("")
    for m, x in data["stale"]["modes"].items():
        s.append(f"stale {m}: missing {x['missing']} of {x['tries']} {x['missingPerRound']}; first reads from the primary {x['fromPrimaryPct']} %; "
                 f"read med {x['readMedMs']} p99 {x['readP99Ms']} ms; write med {x['writeMedMs']} p99 {x['writeP99Ms']} ms; "
                 f"wait {x.get('wait')}; example {x['example']}")
    s.append("")
    for m, x in data["monotonic"]["modes"].items():
        s.append(f"monotonic {m}: went back {x['wentBack']} of {x['tries']}, first read missing {x['firstMissing']}, "
                 f"rounds {[(e['wentBack'], e['firstMissing']) for e in x['every']]}; story {x['story']}")
    s.append("")
    for m, x in data["sync"]["modes"].items():
        s.append(f"sync {m} ('{x['standbys']}', {x['commit']}): round {x['round']}: {x['count']} commits, med {x['medMs']} p99 {x['p99Ms']} max {x['maxMs']} ms; "
                 f"rounds {[(e['medMs'], e['p99Ms']) for e in x['every']]}")
    s.append(f"computed: {data['sync']['computed']}")
    s.append("")
    for m, x in data["stall"]["modes"].items():
        s.append(f"stall {m} ('{x['standbys']}'): {x['commits']} commits, paused {x['pausedAtS']}-{x['resumedAtS']} s; during the pause "
                 f"{x['duringPause']} ({x['perSecondDuring']}/s) vs {x['perSecondBefore']}/s before; longest gap {x['longestGapMs']} ms; stuck {x['stuck']}")
    s.append("")
    for m, x in data["failover"]["modes"].items():
        s.append(f"failover {m}: lost {x['lost']} (total {x['lostTotal']} of {x['ackedTotal']} acknowledged); down med {x['downMedMs']} "
                 f"min {x['downMinMs']} max {x['downMaxMs']} ms")
        for e in x["rounds"]:
            s.append(f"    round {e['round']}: acked {e['ackedBefore']}, lost {e['lost']} {e['lostMsBeforeFailure']}, unknown {e['unknown']} "
                     f"({e['unknownWritten']} written), detect {e['detectMs']} promote {e['promoteMs']} reconnect {e['reconnectMs']} "
                     f"down {e['downMs']} ms, {e['writesPerSecond']} writes/s, last sample {e['lastSample']}, old primary has {e['oldPrimaryHas']}")
    return s


if __name__ == "__main__":
    environment = text(RUNS / "environment.txt").rstrip("\n").split("\n")
    data = {
        "environment": environment,
        "settings": {"delayMs": DELAY_MS, "serverCpus": 1, "slowCpus": SLOW_CPUS, "stickyMs": STICKY_MS, "waitMs": WAIT_MS},
        "replicas": replicas(),
        "lag": lag(),
        "stale": stale(),
        "monotonic": monotonic(),
        "sync": sync(),
        "stall": stall(),
        "failover": failover(),
        "code": {**functions(HERE / "app" / "router.py", "any_replica", "sticky", "caught_up", "pinned", "for_read"),
                 **functions(HERE / "app" / "service.py", "book", "my_bookings", "cookie", "MINE"),
                 **functions(HERE / "link" / "link.py", "carry")},
        "quotes": QUOTES,
    }
    s = summary(data)
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld14-replication/code/make_hld14_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD14 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
