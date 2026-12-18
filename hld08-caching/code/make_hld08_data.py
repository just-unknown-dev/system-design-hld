"""Turns HLD08's saved runs into the video's data file, so no scene retypes a number.

    python make_hld08_data.py
writes remotion/src/episodes/hld08/hld08Data.ts and output_data_summary.txt (the numbers the script says).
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
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld08" / "hld08Data.ts"
sys.path.insert(0, str(HERE))
from run_experiments import (COMPARE_RATE, COMPARE_SECONDS, EVICTION_MAXMEMORY, EVICTION_SEEDS, HOT_RATE,  # noqa: E402
                             HOT_SECONDS, HOT_TTL, JITTER, JITTER_RATE, JITTER_SECONDS, PRICE_EVERY, PRICE_MODES,
                             PRICE_RATE, PRICE_READERS, PRICE_SECONDS, STAMPEDE_KEY, STAMPEDE_PATH, STAMPEDE_RATE,
                             STAMPEDE_SECONDS, STAMPEDE_TTL,
                             RACE_MODES, RACE_SECONDS, ROUNDS, STAMPEDE_MODES)

REQUIREMENT_S = 1.0     # the change request: "prices must update within one second"
BURST_GAP_S = 1.0       # day-view queries asked within 1 s of each other belong to one expiry's burst


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def pct(sorted_values: list[float], p: float) -> float:
    """The p-th percentile by nearest rank."""
    k = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[k - 1]


def k6(name: str) -> dict:
    """k6's own summary of a run (the numbers it printed), plus its key text lines, verbatim."""
    m = load(f"{name}.json")["metrics"]
    d = m["http_req_duration"]
    out = text(RUNS / f"{name}.txt").splitlines()
    pick = lambda key: next((l.strip() for l in out if l.strip().startswith(key)), "")
    return {"requests": m["http_reqs"]["count"], "failed": m["http_req_failed"]["passes"],
            "avgMs": round(d["avg"], 2), "medMs": round(d["med"], 2), "p95Ms": round(d["p(95)"], 2),
            "p99Ms": round(d["p(99)"], 2), "p999Ms": round(d["p(99.9)"], 2), "maxMs": round(d["max"], 2),
            "text": {k: pick(k) for k in ("http_req_duration..", "http_reqs", "http_req_failed")}}


def requests(name: str) -> list[tuple[float, float, int]]:
    with open(RUNS / f"{name}-requests.csv", newline="", encoding="utf-8") as f:
        return [(float(r["start_unix"]), float(r["ms"]), int(r["status"])) for r in csv.DictReader(f)]


def day_calls(counts: dict) -> tuple[int, float]:
    """pg_stat_statements: how many day-view queries the database ran, and their total time (ms)."""
    rows = [s for s in counts["dbStatements"] if s["query"].startswith("WITH hours AS")]
    return sum(r["calls"] for r in rows), sum(r["totalMs"] for r in rows)


def redis_hits(counts: dict) -> dict:
    r = counts["redis"]
    hits, misses = int(r["keyspace_hits"]), int(r["keyspace_misses"])
    return {"redisHits": hits, "redisMisses": misses, "hitPct": round(100 * hits / max(1, hits + misses), 2)}


def histogram(ms: list[float]) -> list[dict]:
    edges = [0, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 50, 75, 100, 150, 200, 300, 500, 1000, 2000, 5000]
    return [{"fromMs": a, "toMs": b, "count": sum(1 for x in ms if a <= x < b)} for a, b in zip(edges, edges[1:])]


# ---------------------------------------------------------------- Postgres alone vs cache-aside
def compare_run(n: int, mode: str) -> dict:
    name = f"compare/round-{n}/{mode}"
    c = load(f"{name}-counts.json")
    calls, total = day_calls(c)
    reqs = requests(name)
    span = (max(s + ms / 1000 for s, ms, _ in reqs) - reqs[0][0])
    queries = load(f"{name}-queries.json")
    q_ms = sorted((e - s) * 1000 for a, s, e, k in queries)
    return {"round": n, **k6(name), "perSecond": round(len(reqs) / span, 2),
            "dbQueries": calls, "dbQueriesPerSecond": round(calls / COMPARE_SECONDS, 2),
            "dbMsTotal": round(total, 1), "dbCpuPct": round(100 * c["dbCpuS"] / c["wallS"], 1),
            "appCpuPct": round(100 * c["appCpuS"] / c["wallS"], 1),
            "queryMedMs": round(pct(q_ms, 50), 2) if q_ms else None, **redis_hits(c),
            "appCounts": c["service"]["counts"], "histogram": histogram(sorted(ms for _, ms, _ in reqs))}


def compare() -> dict:
    out = {"rate": COMPARE_RATE, "seconds": COMPARE_SECONDS, "days": 20, "rounds": ROUNDS}
    for mode, label in (("none", "alone"), ("aside", "cached")):
        runs = [compare_run(n, mode) for n in range(1, ROUNDS + 1)]
        best = min(runs, key=lambda r: r["p99Ms"])  # the fastest round by p99: a pause on the laptop only adds delay
        keep = ("round", "medMs", "p99Ms", "maxMs", "dbQueriesPerSecond", "dbCpuPct", "hitPct")
        out[label] = {**best, "every": [{k: r[k] for k in keep} for r in runs]}
    a, c = out["alone"], out["cached"]
    out["computed"] = {"medTimesFaster": round(a["medMs"] / c["medMs"], 1), "p99TimesFaster": round(a["p99Ms"] / c["p99Ms"], 1),
                       "queriesTimesFewer": round(a["dbQueries"] / max(1, c["dbQueries"]))}
    return out


# ---------------------------------------------------------------- the stampede and its fixes
def bursts_of(queries: list) -> list[list]:
    out, cur = [], []
    for q in queries:
        if cur and q[0] - cur[-1][0] > BURST_GAP_S:
            out.append(cur)
            cur = []
        cur.append(q)
    return out + ([cur] if cur else [])


def bins(reqs, queries, t0: float, t1: float, step: float) -> list[dict]:
    """The run cut into `step`-second slices from t0 to t1: requests started, their slowest and p99 time, day-view
    queries started (by when they got a connection) and asked (by when the request missed)."""
    n = round((t1 - t0) / step)
    out = [{"t": round(i * step, 3), "requests": 0, "maxMs": 0.0, "queriesAsked": 0, "queriesStarted": 0, "_ms": []}
           for i in range(n)]
    for s, ms, _ in reqs:
        i = math.floor((s - t0) / step)
        if 0 <= i < n:
            out[i]["requests"] += 1
            out[i]["_ms"].append(ms)
    for a, s, e, k in queries:
        for t, field in ((a, "queriesAsked"), (s, "queriesStarted")):
            i = math.floor((t - t0) / step)
            if 0 <= i < n:
                out[i][field] += 1
    for b in out:
        v = sorted(b.pop("_ms"))
        b["maxMs"] = round(v[-1], 1) if v else 0
        b["p99Ms"] = round(pct(v, 99), 1) if v else 0
    return out


def stampede_run(n: int, mode: str, name: str | None = None, seconds: float = STAMPEDE_SECONDS) -> dict:
    name = name or f"stampede/round-{n}/{mode}"
    c = load(f"{name}-counts.json")
    reqs = requests(name)
    t0 = reqs[0][0]
    queries = load(f"{name}-queries.json")
    measured = [q for q in queries if q[0] >= t0]          # the warm-up query (before k6) isn't part of the run
    bursts = bursts_of(measured)
    calls, _ = day_calls(c)
    gets = int(c["redis"]["commands"].get("get", "calls=0").split(",")[0].split("=")[1])
    return {"round": n, **k6(name), "dbQueries": calls, "appQueries": len(measured),
            "bursts": [len(b) for b in bursts],
            "burstDetail": [{"at": round(b[0][0] - t0, 3), "size": len(b), "askedOverMs": round((b[-1][0] - b[0][0]) * 1000, 1),
                             "slowestQueryMs": round(max(e - s for a, s, e, k in b) * 1000, 1),
                             "longestWaitMs": round(max(s - a for a, s, e, k in b) * 1000, 1)} for b in bursts],
            "appCounts": c["service"]["counts"], "redisGets": gets, "redisGetsPerSecond": round(gets / seconds, 1),
            "dbCpuPct": round(100 * c["dbCpuS"] / c["wallS"], 1),
            "_reqs": reqs, "_queries": measured, "_t0": t0}


def window(run: dict, burst_at: float, before: float = 0.5, after: float = 5.0, step: float = 0.1) -> list[dict]:
    t = run["_t0"] + burst_at
    return bins(run["_reqs"], run["_queries"], t - before, t + after, step)


def stampede() -> dict:
    out = {"rate": STAMPEDE_RATE, "ttl": STAMPEDE_TTL, "seconds": STAMPEDE_SECONDS, "rounds": ROUNDS, "key": STAMPEDE_KEY,
           "path": STAMPEDE_PATH, "modes": {}}
    for mode in STAMPEDE_MODES:
        runs = [stampede_run(n, mode) for n in range(1, ROUNDS + 1)]
        sizes = [s for r in runs for s in r["bursts"]]
        best = min(runs, key=lambda r: r["p99Ms"])
        biggest_run = max(runs, key=lambda r: max(r["bursts"]))
        big = max(biggest_run["burstDetail"], key=lambda b: b["size"])
        counts = {}
        for r in runs:
            for k, v in r["appCounts"].items():
                counts[k] = counts.get(k, 0) + v
        out["modes"][mode] = {
            "expiries": len(sizes), "burstSizes": sizes, "medianBurst": statistics.median(sizes),
            "minBurst": min(sizes), "maxBurst": max(sizes), "meanBurst": round(sum(sizes) / len(sizes), 2),
            "dbQueries": sum(r["dbQueries"] for r in runs), "requests": sum(r["requests"] for r in runs),
            "counts": counts,
            "best": {k: v for k, v in best.items() if not k.startswith("_") and k not in ("burstDetail",)},
            "every": [{k: r[k] for k in ("round", "medMs", "p99Ms", "p999Ms", "maxMs", "bursts", "dbQueries")} for r in runs],
            "biggest": {**big, "round": biggest_run["round"],
                        # the slowest request that started from 0.5 s before that burst to 5 s after it
                        "slowestRequestMs": max(b["maxMs"] for b in window(biggest_run, big["at"]))},
            "biggestWindow": window(biggest_run, big["at"]),
            "secondsOfBest": bins(best["_reqs"], best["_queries"], best["_t0"], best["_t0"] + STAMPEDE_SECONDS, 1.0),
        }
    # how long one rebuild of the key takes when it runs alone: every one-query expiry with single flight or serve stale
    alone = [b["slowestQueryMs"] for mode in ("lock", "stale") for n in range(1, ROUNDS + 1)
             for b in stampede_run(n, mode)["burstDetail"] if b["size"] == 1]
    out["rebuildAlone"] = {"medMs": round(statistics.median(alone), 1), "minMs": min(alone), "maxMs": max(alone),
                           "count": len(alone)}
    # early refresh: the expiries where a herd got through anyway (10 or more queries), and the queries it sent
    # because the answer had already expired (misses) vs early refreshes (the service's own counts, all rounds)
    e = out["modes"]["early"]
    e["herds"] = sum(1 for x in e["burstSizes"] if x >= 10)
    e["smallBursts"] = sum(1 for x in e["burstSizes"] if x <= 2)
    e["missQueries"], e["earlyRefreshes"] = e["counts"].get("miss", 0), e["counts"].get("early", 0)
    return out


def hotkey() -> dict:
    """Today's day view at HOT_RATE a second, TTL HOT_TTL: Redis's own GET count, without and with a 1 s local copy."""
    out = {"localTtlS": 1, "rate": HOT_RATE, "ttl": HOT_TTL, "seconds": HOT_SECONDS, "key": "day:2026-11-09:4"}
    for label, name in (("withoutLocal", "hotkey/no-local"), ("withLocal", "hotkey/local-1s")):
        r = stampede_run(1, label, name, HOT_SECONDS)
        out[label] = {"redisGetsPerSecond": r["redisGetsPerSecond"], "redisGets": r["redisGets"], "requests": r["requests"],
                      "localHits": r["appCounts"].get("local hit", 0), "dbQueries": r["dbQueries"],
                      "medMs": r["medMs"], "p99Ms": r["p99Ms"]}
    return out


def jitter() -> dict:
    out = {"rate": JITTER_RATE, "ttl": HOT_TTL, "jitterPct": int(JITTER * 100), "keys": 20, "seconds": JITTER_SECONDS,
           "sliceMs": 100}
    for j, label in ((0, "off"), (int(JITTER * 100), "on")):
        name = f"jitter/jitter-{j}"
        reqs = requests(name)
        t0 = reqs[0][0]
        queries = [q for q in load(f"{name}-queries.json") if q[0] >= t0]
        b = bins(reqs, queries, t0, t0 + JITTER_SECONDS, 0.1)
        per_s = bins(reqs, queries, t0, t0 + JITTER_SECONDS, 1.0)
        out[label] = {**k6(name), "dbQueries": len(queries), "peakPer100ms": max(x["queriesAsked"] for x in b),
                      "peakPerSecond": max(x["queriesAsked"] for x in per_s),
                      "per100ms": [x["queriesAsked"] for x in b], "perSecond": [x["queriesAsked"] for x in per_s]}
    return out


# ---------------------------------------------------------------- the change request: prices within one second
def prices_run(name: str) -> dict:
    with open(RUNS / f"prices/{name}-reads.csv", newline="", encoding="utf-8") as f:
        reads = [(float(r["start_s"]), r["room"], int(r["version"]), float(r["ms"])) for r in csv.DictReader(f)]
    with open(RUNS / f"prices/{name}-updates.csv", newline="", encoding="utf-8") as f:
        updates = [(r["room"], int(r["version"]), float(r["sent_s"]), float(r["saved_s"])) for r in csv.DictReader(f)]
    by_room: dict[str, list] = {}
    for r in reads:
        by_room.setdefault(r[1], []).append(r)
    windows, stale_reads = [], set()
    for room, version, sent, saved in updates:
        late = [r for r in by_room.get(room, []) if r[0] > saved and r[2] < version]  # began after "saved", got older
        windows.append(round(max((r[0] - saved for r in late), default=0.0) * 1000, 1))
        stale_reads.update(late)
    c = load(f"prices/{name}-counts.json")
    calls = sum(s["calls"] for s in c["dbStatements"] if s["query"].startswith("SELECT cents, version FROM prices"))
    w = sorted(windows)
    ms = sorted(r[3] for r in reads)
    return {"updates": len(updates), "reads": len(reads), "readsPerSecond": round(len(reads) / PRICE_SECONDS, 1),
            "staleReads": len(stale_reads), "staleReadPct": round(100 * len(stale_reads) / len(reads), 2),
            "updatesSeenStale": sum(1 for x in w if x > 0),
            "windowMedMs": pct(w, 50), "windowP99Ms": pct(w, 99), "windowMaxMs": w[-1],
            "over1s": sum(1 for x in w if x > REQUIREMENT_S * 1000), "windows": windows,
            "dbPriceQueries": calls, "dbPriceQueriesPerSecond": round(calls / PRICE_SECONDS, 2), **redis_hits(c),
            "readMedMs": round(pct(ms, 50), 2), "readP99Ms": round(pct(ms, 99), 2), "appCounts": c["service"]["counts"],
            "settings": {k: c["settings"][k] for k in ("WRITE", "PRICE_TTL")}}


def prices() -> dict:
    out = {"seconds": PRICE_SECONDS, "requirementS": REQUIREMENT_S, "rooms": 20, "readers": PRICE_READERS,
           "rate": PRICE_RATE, "everyS": PRICE_EVERY, "modes": {name: prices_run(name) for name in PRICE_MODES}}
    m = out["modes"]
    # computed: how many times as many price queries a second the database answered with a 1 s TTL as with 60 s
    out["computed"] = {"ttl1QueriesTimes": round(m["ttl-1"]["dbPriceQueriesPerSecond"] / m["ttl-60"]["dbPriceQueriesPerSecond"], 1)}
    return out


def race() -> dict:
    out = {"seconds": RACE_SECONDS, "rounds": ROUNDS, "modes": {}}
    for mode in RACE_MODES:
        every = []
        for n in range(1, ROUNDS + 1):
            name = f"race/round-{n}/{mode}"
            d = load(f"{name}.json")
            counts = load(f"{name}-counts.json")
            log, svc = counts["log"], counts["service"]["counts"]
            every.append({"round": n, "reads": d["reads"], "changes": d["changes"], "checks": d["checks"],
                          "hits": svc.get("hit", 0), "misses": svc.get("miss", 0),
                          "staleFound": d["staleFound"], "staleSets": log["staleSets"], "readerFills": log["readerFills"],
                          "refused": log["refused"], "story": log["firstStory"]})
        out["modes"][mode] = {"changes": sum(r["changes"] for r in every), "reads": sum(r["reads"] for r in every),
                              "staleSets": sum(r["staleSets"] for r in every), "staleFound": sum(r["staleFound"] for r in every),
                              "readerFills": sum(r["readerFills"] for r in every), "refused": sum(r["refused"] for r in every),
                              "every": [{k: v for k, v in r.items() if k != "story"} for r in every],
                              "story": next((r["story"] for r in every if r["story"]), None)}
        first = next((r for r in every if r["story"]), None)
        out["modes"][mode]["storyRound"] = first["round"] if first else None
        m = out["modes"][mode]
        # the service's own hit / miss counts, pooled: how often a reader found the price in Redis
        m["hits"], m["misses"] = sum(r["hits"] for r in every), sum(r["misses"] for r in every)
        m["hitPct"] = round(100 * m["hits"] / (m["hits"] + m["misses"]), 1)
        # computed: how many changes per change after which the writer found an old price back in the cache
        m["changesPerStaleFound"] = round(m["changes"] / m["staleFound"], 2) if m["staleFound"] else None
        m["staleFoundPct"] = round(100 * m["staleFound"] / m["changes"], 1)
        if first:
            out["modes"][mode]["readers"] = load(f"race/round-{first['round']}/{mode}.json")["readers"]
    d = load(f"race/round-1/{RACE_MODES[0]}.json")
    out["readers"], out["rooms"] = d["readers"], d["rooms"]
    return out


# ---------------------------------------------------------------- eviction
def eviction() -> dict:
    out = {"maxmemory": EVICTION_MAXMEMORY, "seeds": list(EVICTION_SEEDS), "workloads": {}}
    for work in ("zipf", "scan"):
        out["workloads"][work] = {}
        for policy in ("lru", "lfu"):
            runs = [load(f"eviction/{work}-{policy}-{s}.json") for s in EVICTION_SEEDS]
            hits = [r["redisHitPct"] for r in runs]
            out["workloads"][work][policy] = {"hitPct": hits, "meanHitPct": round(sum(hits) / len(hits), 2),
                                              "minHitPct": min(hits), "maxHitPct": max(hits),
                                              "keysKept": [r["keysKept"] for r in runs],
                                              "evicted": [r["redis"]["evicted_keys"] for r in runs],
                                              "clientHitPct": [r["hitPct"] for r in runs],
                                              # the ordinary (non-one-off) requests only: the popular answers' hit rate
                                              "ordinaryHitPct": [r["ordinaryHitPct"] for r in runs],
                                              "meanOrdinaryHitPct": round(sum(r["ordinaryHitPct"] for r in runs) / len(runs), 2)}
        r0 = load(f"eviction/{work}-lru-{EVICTION_SEEDS[0]}.json")
        out.update({"keys": r0["keys"], "zipfS": r0["zipfS"], "requests": r0["requests"], "warmup": r0["warmup"],
                    "scanEvery": load(f"eviction/scan-lru-{EVICTION_SEEDS[0]}.json")["scanEvery"],
                    "maxmemoryBytes": r0["maxmemory"], "valueBytes": 1024})
    return out


# ---------------------------------------------------------------- code and quotes
def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / constants, by name, for the code cards."""
    src = text(path)
    lines = src.split("\n")
    tree = ast.parse(src)
    out = {}
    for node in tree.body:
        name = getattr(node, "name", None) or (node.targets[0].id if isinstance(node, ast.Assign) else None)
        if name in names:
            out[name] = lines[node.lineno - 1:node.end_lineno]
    return out


FIELDS = """
The fields (times in ms, rates a second; "fastest round by p99" = of the ROUNDS interleaved rounds, the one with the
lowest p99, since a pause on the laptop only ever adds delay; every round is kept in `every`):
environment          the laptop, Docker, Postgres, Redis and k6 versions (runs/environment.txt)
settings             sharedBuffers / sharedBuffersMb (Postgres's own cache), redisDefaultPolicy (read from the stack)
compare              the day view (20 days) at `rate` for `seconds`: `alone` (Postgres only) and `cached` (cache-aside,
                     TTL 60 s, the cache starts empty), each the fastest round by p99: k6's requests, avgMs, medMs,
                     p95Ms, p99Ms, p999Ms, maxMs, failed, `text` (k6's own lines); dbQueries / dbQueriesPerSecond
                     (pg_stat_statements), dbCpuPct / appCpuPct (cgroup CPU ÷ wall time), queryMedMs, hitPct
                     (Redis INFO), histogram[] {fromMs, toMs, count}; computed.* = ratios (tag: computed)
stampede             one hot key (`key`, this week's view: `path`, five days in one query) at `rate` a second, TTL
                     `ttl` s, `rounds` × `seconds` s; modes aside / lock / stale / early: expiries, burstSizes[] (the
                     key's database queries per expiry, all rounds; a burst = queries asked within 1 s of each other),
                     medianBurst, minBurst,
                     maxBurst, meanBurst, dbQueries, requests, counts (the service's own hit / miss / wait / stale /
                     early counts, all rounds), best (fastest round by p99: k6 fields, bursts[], redisGetsPerSecond,
                     dbCpuPct), every[], biggest {at, size, askedOverMs, slowestQueryMs, longestWaitMs, round},
                     biggestWindow[] (100 ms slices from 0.5 s before that burst to 5 s after: requests, maxMs,
                     p99Ms, queriesAsked, queriesStarted), secondsOfBest[] (1 s slices of the best round);
                     early.herds (expiries with 10+ queries), early.smallBursts (≤ 2), early.missQueries /
                     earlyRefreshes (the service's own counts); rebuildAlone {medMs, minMs, maxMs, count}: one
                     rebuild's time when it ran alone (the one-query expiries of lock and stale)
hotKey               today's day view at `rate` a second, TTL `ttl` s: withoutLocal / withLocal (a 1 s copy inside the
                     service): redisGetsPerSecond (Redis's own GET count ÷ seconds), localHits, dbQueries, medMs, p99Ms
jitter               a cache warmer stores all `keys` days at the same moment (POST /warm), TTL `ttl` s, then the day
                     view at `rate` a second for `seconds` s: off / on (every TTL ± jitterPct %): dbQueries,
                     peakPer100ms, peakPerSecond, per100ms[] (`sliceMs` slices), perSecond[], k6 fields
prices               the change request ("within `requirementS` s"): `readers` readers read 20 rooms' prices (`rate` a
                     second) while an admin changes one every `everyS` s; computed.ttl1QueriesTimes (ratio); modes ttl-60 / ttl-1 / delete / write-through / lease: updates, reads,
                     staleReads (a read that began after a change was saved and still got the older price),
                     staleReadPct, updatesSeenStale, windowMedMs / windowP99Ms / windowMaxMs (per change: the last
                     stale read's start − the save), over1s, windows[], dbPriceQueries(PerSecond), hitPct,
                     readMedMs, readP99Ms
race                 the stale-set stress test (`readers` readers, `rooms` room, changes back to back, `seconds` s ×
                     `rounds`); modes delete / write-through / lease: changes, reads, staleSets (from the service's
                     event log), staleFound (old prices the writer itself found in Redis), readerFills, refused,
                     hits / misses / hitPct (the service's own counts), every[], story {room, storedVersion, newerVersion, steps[] {ms, who, what, version, seq}} (the
                     first stale set, step by step; seq = Redis's own order), changesPerStaleFound / staleFoundPct
                     (computed)
eviction             Redis with maxmemory `maxmemory`, `keys` answers of 1 KB, Zipf `zipfS`, `requests` after
                     `warmup`, seeds; workloads zipf / scan (every 5th request a one-off) × lru / lfu: hitPct[]
                     (per seed, all requests), meanHitPct, minHitPct, maxHitPct, ordinaryHitPct[] / meanOrdinaryHitPct
                     (the popular answers only, without the one-offs), keysKept[], evicted[]
code                 the real lines (patterns.py, service.py) by name, for the code cards
quotes               verbatim quotes with their sources (see ../sources.md)
"""

QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-15)
    "fbLookAside": {"text": "we use memcache as a demand-filled look-aside cache",
                    "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, §2"},
    "fbDeletes": {"text": "We choose to delete cached data instead of updating it because deletes are idempotent.",
                  "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, §2"},
    "fbBillions": {"text": "Our system handles billions of requests per second and holds trillions of items",
                   "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, abstract"},
    "fbStaleSet": {"text": "A stale set occurs when a web server sets a value in memcache that does not reflect the latest value that should be cached.",
                   "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, §3.2.1 Leases"},
    "fbLease": {"text": "Verification can fail if memcached has invalidated the lease token due to receiving a delete request for that item.",
                "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, §3.2.1 Leases"},
    "fbHerdRates": {"text": "Without leases, all of the cache misses resulted in a peak database query rate of 17K/s. With leases, the peak database query rate was 1.3K/s.",
                    "withoutPerSecond": 17000, "withPerSecond": 1300, "year": 2013,
                    "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, §3.2.1 Leases"},
    "fbTokenRate": {"text": "we configure these servers to return a token only once every 10 seconds per key.",
                    "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, §3.2.1 Leases"},
    "fbHotKey": {"text": "a single key can account for 20% of a server's requests.", "sharePct": 20,
                 "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, §3.3"},
    "fbMcsqueal": {"text": "Each daemon inspects the SQL statements that its database commits, extracts any deletes, and broadcasts these deletes",
                   "source": "Nishtala et al., Scaling Memcache at Facebook, NSDI 2013, §4.1"},
    "stampede": {"text": "When a frequently-accessed cache item expires, multiple requests to that item can trigger a cache miss and start regenerating that same item at the same time.",
                 "year": 2015,
                 "source": "Vattani, Chierichetti & Lowenstein, Optimal Probabilistic Cache Stampede Prevention, PVLDB 8(8), 2015, abstract"},
    "stampedeCascade": {"text": "several concurrent re-computations will increase the time of each individual recomputation by bogging down the system",
                        "source": "Vattani, Chierichetti & Lowenstein, PVLDB 8(8), 2015, §1"},
    "xfetchLine": {"text": "if !value or Time() − δβ log(rand()) ≥ expiry then",
                   "source": "Vattani, Chierichetti & Lowenstein, PVLDB 8(8), 2015, Figure 3 (XFetch)"},
    "redisNoeviction": {"text": "Keys are not evicted but the server will return an error when you try to execute commands that cache new data.",
                        "source": "Redis docs, Key eviction (noeviction)"},
    "redisLru": {"text": "Evict the least recently used (LRU) keys.", "source": "Redis docs, Key eviction (allkeys-lru)"},
    "redisLfu": {"text": "Evict the least frequently used (LFU) keys.", "source": "Redis docs, Key eviction (allkeys-lfu)"},
    "redisApprox": {"text": "It samples a small number of keys at random and then evicts the ones with the longest time since last access.",
                    "source": "Redis docs, Key eviction (Approximated LRU algorithm)"},
    "redisNx": {"text": "Only set the key if it does not already exist.", "source": "Redis docs, SET (NX)"},
    "redisLockPattern": {"text": "The command SET resource-name anystring NX EX max-lock-time is a simple way to implement a locking system with Redis.",
                         "source": "Redis docs, SET (Patterns)"},
    "httpCache": {"text": "An HTTP \"cache\" is a local store of response messages and the subsystem that controls storage",
                  "source": "RFC 9111, HTTP Caching (2022), §1"},
    "httpMaxAge": {"text": "The max-age response directive indicates that the response is to be considered stale after its age is greater than the specified number of seconds.",
                   "source": "RFC 9111, HTTP Caching (2022), §5.2.2.1"},
    "pgSharedBuffers": {"text": "Sets the amount of memory the database server uses for shared memory buffers.",
                        "source": "PostgreSQL 16 docs, shared_buffers"},
}


if __name__ == "__main__":
    stamp = stampede()
    environment = text(RUNS / "environment.txt").rstrip("\n").split("\n")
    setting = lambda prefix: next(l.split(": ", 1)[1] for l in environment if l.startswith(prefix))
    data = {
        "environment": environment,
        # read back from the running stack (runs/environment.txt): Postgres's own cache, Redis's default policy
        "settings": {"sharedBuffers": setting("shared_buffers"), "sharedBuffersMb": int(setting("shared_buffers").rstrip("MB")),
                     "redisDefaultPolicy": setting("Redis maxmemory-policy")},
        "compare": compare(),
        "stampede": stamp,
        "hotKey": hotkey(),
        "jitter": jitter(),
        "prices": prices(),
        "race": race(),
        "eviction": eviction(),
        "code": {**functions(HERE / "app" / "patterns.py", "cache_aside", "single_flight", "serve_stale", "early_refresh",
                             "invalidate", "write_through", "invalidate_lease", "fill_with_lease", "jittered",
                             "UNLOCK", "FILL_IF_NO_DELETE"),
                 **functions(HERE / "app" / "service.py", "set_price", "get_price", "read", "day_view", "week_view", "warm",
                             "WEEK")},
        "quotes": QUOTES,
    }
    s = ["HLD08 numbers (from runs/):", ""]
    cmp_ = data["compare"]
    for label in ("alone", "cached"):
        x = cmp_[label]
        s.append(f"compare {label} ({cmp_['rate']}/s, {cmp_['seconds']} s, round {x['round']}, the fastest by p99): {x['requests']} requests, "
                 f"avg {x['avgMs']} med {x['medMs']} p95 {x['p95Ms']} p99 {x['p99Ms']} p99.9 {x['p999Ms']} max {x['maxMs']} ms, failed {x['failed']}; "
                 f"db {x['dbQueries']} queries ({x['dbQueriesPerSecond']} / s), db CPU {x['dbCpuPct']} %, app CPU {x['appCpuPct']} %, "
                 f"query med {x['queryMedMs']} ms, Redis hit {x['hitPct']} % ({x['redisHits']} / {x['redisMisses']})")
        for e in x["every"]:
            s.append(f"    round {e['round']}: med {e['medMs']} p99 {e['p99Ms']} max {e['maxMs']} ms, db {e['dbQueriesPerSecond']} / s, db CPU {e['dbCpuPct']} %, hit {e['hitPct']} %")
    s.append(f"computed: {cmp_['computed']}")
    s.append("")
    st = data["stampede"]
    for mode, m in st["modes"].items():
        b = m["best"]
        s.append(f"stampede {mode} ({st['rate']}/s, TTL {st['ttl']} s, {st['rounds']} x {st['seconds']} s): {m['expiries']} expiries, "
                 f"queries per expiry median {m['medianBurst']} mean {m['meanBurst']} min {m['minBurst']} max {m['maxBurst']}; "
                 f"db queries {m['dbQueries']} for {m['requests']} requests; counts {m['counts']}")
        s.append(f"    bursts {m['burstSizes']}")
        s.append(f"    best round {b['round']}: med {b['medMs']} p99 {b['p99Ms']} p99.9 {b['p999Ms']} max {b['maxMs']} ms")
        for e in m["every"]:
            s.append(f"    round {e['round']}: med {e['medMs']} p99 {e['p99Ms']} p99.9 {e['p999Ms']} max {e['maxMs']} ms, bursts {e['bursts']}")
        s.append(f"    biggest burst: {m['biggest']}")
    s.append(f"one rebuild alone (one-query expiries, lock + stale): {st['rebuildAlone']}")
    e = st["modes"]["early"]
    s.append(f"early refresh: {e['herds']} of {e['expiries']} expiries let a herd through (10+ queries), {e['smallBursts']} sent 2 or fewer; "
             f"queries from misses {e['missQueries']}, early refreshes {e['earlyRefreshes']}")
    hk = data["hotKey"]
    s.append(f"hot key: Redis GETs a second without a local copy {hk['withoutLocal']}, with a 1 s local copy {hk['withLocal']}")
    j = data["jitter"]
    for label in ("off", "on"):
        s.append(f"jitter {label}: {j[label]['dbQueries']} queries, peak {j[label]['peakPer100ms']} in 100 ms, {j[label]['peakPerSecond']} in a second; "
                 f"p99 {j[label]['p99Ms']} max {j[label]['maxMs']} ms")
    s.append("")
    for name, p in data["prices"]["modes"].items():
        s.append(f"prices {name}: {p['updates']} changes, {p['reads']} reads ({p['readsPerSecond']} / s); stale reads {p['staleReads']} "
                 f"({p['staleReadPct']} %), changes seen stale {p['updatesSeenStale']}; window med {p['windowMedMs']} p99 {p['windowP99Ms']} "
                 f"max {p['windowMaxMs']} ms, over 1 s {p['over1s']}; hit {p['hitPct']} %, db price queries {p['dbPriceQueries']} "
                 f"({p['dbPriceQueriesPerSecond']} / s); read med {p['readMedMs']} p99 {p['readP99Ms']} ms")
    s.append("")
    for mode, m in data["race"]["modes"].items():
        s.append(f"race {mode}: {m['changes']} changes, {m['reads']} reads, stale sets (log) {m['staleSets']}, found by the writer {m['staleFound']}, "
                 f"reader fills {m['readerFills']}, refused {m['refused']}; rounds {[(e['staleSets'], e['staleFound'], e['changes']) for e in m['every']]}")
        if m["story"]:
            s.append(f"    story (round {m['storyRound']}, {m['story']['room']}): {m['story']['steps']}")
    s.append("")
    ev = data["eviction"]
    for work, w in ev["workloads"].items():
        for policy, p in w.items():
            s.append(f"eviction {work} {policy}: hit {p['hitPct']} % (mean {p['meanHitPct']}), ordinary requests {p['ordinaryHitPct']} % "
                     f"(mean {p['meanOrdinaryHitPct']}), keys kept {p['keysKept']}, evicted {p['evicted']}")
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))

    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld08-caching/code/make_hld08_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD08 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
