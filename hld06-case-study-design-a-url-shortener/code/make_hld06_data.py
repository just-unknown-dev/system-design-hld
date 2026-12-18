"""Turns HLD06's saved runs into the video's data file, so no scene retypes a number.

    python make_hld06_data.py
writes remotion/src/episodes/hld06/hld06Data.ts and output_data_summary.txt (the numbers the scripts say).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.

The rule for timed runs (HLD04's): every timed step ran three rounds, interleaved; the round that stands for a step
is its fastest by p99 (a pause on the laptop only ever adds delay). Every round is kept in the data file and drawn.
Counts (lookups, hits, rows, collisions) are exact.
"""
import ast
import hashlib
import json
import re
import math
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
APP = HERE / "app"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld06" / "hld06Data.ts"
SUMMARY = HERE / "output_data_summary.txt"

sys.path.insert(0, str(HERE))
sys.path.insert(0, str(APP))
from codes import hash_code, random_keys  # noqa: E402
from run_experiments import (BACK_AT, COLLISION_SEEDS, FAIL_SECONDS, ID_CREATORS, ID_METHODS, ID_ROUNDS,  # noqa: E402
                             KILL_AT, RATE, ROUNDS, SECONDS, WARM_CLICKS)


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def lines(path: Path) -> list[str]:
    return text(path).rstrip("\n").split("\n")


def jload(name: str):
    return json.loads(text(RUNS / name))


# ── k6 runs ───────────────────────────────────────────────────────────────────────────────────────

def k6(name: str) -> dict:
    """The numbers from a k6 JSON summary export, plus its key text lines, verbatim."""
    m = json.loads(text(RUNS / f"{name}.json"))["metrics"]
    d = m["http_req_duration"]
    out = lines(RUNS / f"{name}.txt")
    pick = lambda key: next((l.strip() for l in out if l.strip().startswith(key)), "")
    return {
        "requests": m["http_reqs"]["count"],
        "perSecond": round(m["http_reqs"]["rate"], 1),
        "failed": m["http_req_failed"]["passes"],  # k6 counts a failed request as a "pass" of this rate
        "dropped": m.get("dropped_iterations", {}).get("count", 0),
        "avgMs": round(d["avg"], 2),
        "medMs": round(d["med"], 2),
        "p90Ms": round(d["p(90)"], 2),
        "p95Ms": round(d["p(95)"], 2),
        "p99Ms": round(d["p(99)"], 2),
        "p999Ms": round(d.get("p(99.9)", d["max"]), 2),
        "maxMs": round(d["max"], 2),
        "text": {k: pick(k) for k in ("http_req_duration..", "http_reqs", "http_req_failed", "dropped_iterations")},
    }


def latency(name: str) -> dict:
    """An open-load run: k6's own numbers, and every request summarised by run_experiments.py (a histogram, the
    times lined up every half percent, each second of the run)."""
    lat = jload(f"{name}-latency.json")
    return {**k6(name), "redirected": lat["statuses"].get("302", 0), "statuses": lat["statuses"],
            "firstRequestUnixS": lat["firstRequestUnixS"], "histogram": lat["histogram"], "sorted": lat["sorted"],
            "seconds": lat["seconds"]}


def fastest(rounds: list[dict], key: str = "p99Ms") -> dict:
    """The round that stands for a step: the fastest by p99 (HLD04's rule)."""
    return min(rounds, key=lambda r: r[key])


def app_seconds(stat_lines: list[dict], t0: float) -> list[dict]:
    """The app's per-second counts (summed over its worker processes), as seconds from t0 (a run's first request).
    A line printed at time t counts the second before it."""
    by: dict[int, dict] = {}
    for l in stat_lines:
        d = by.setdefault(l["t"], {"redirects": 0, "hits": 0, "misses": 0, "db": 0, "cache_errors": 0})
        for k in d:
            d[k] += l.get(k, 0)
    out = []
    for t in sorted(by):
        d = by[t]
        if d["redirects"] == 0:
            continue
        looked = d["hits"] + d["misses"]
        out.append({"t": t - 1 - math.floor(t0), **d, "hitPct": round(100 * d["hits"] / looked, 1) if looked else 0.0})
    return out


def cpu_ms(cpu_usec: dict) -> dict:
    return {k: round(v / 1000) for k, v in cpu_usec.items()}


# ── the parts ─────────────────────────────────────────────────────────────────────────────────────

def estimate_part() -> dict:
    e = jload("estimate.json")
    seed = jload("seed.json")
    e["worksheet"] = lines(RUNS / "estimate.txt")
    e["measured"] = {k: seed[k] for k in ("links", "pool", "bytesPerLink", "totalBytes", "tableBytes", "indexBytes",
                                         "avgUrlChars", "avgRowBytes")}
    e["measuredStorage5yBytes"] = round(e["linksTotal"] * seed["bytesPerLink"])  # computed: 5 years at the measured size
    e["space6PerLinks"] = round(e["codeLength"]["space6"] / e["linksTotal"], 2)   # computed: 62^6 / links in 5 years
    return e


def collisions_part() -> dict:
    seeds = [jload(f"ids/collisions-seed-{s}.json") for s in COLLISION_SEEDS]
    rows = []
    for i, k in enumerate((4, 5, 6, 7)):
        per = [s["byLength"][i] for s in seeds]
        assert all(p["k"] == k for p in per)
        rows.append({"k": k, "space": per[0]["space"], "collisions": per[0]["collisions"],
                     "allSeeds": [p["collisions"] for p in per], "min": min(p["collisions"] for p in per),
                     "max": max(p["collisions"] for p in per), "expected": round(per[0]["expected"], 2),
                     "maxTries": max(p["maxTries"] for p in per)})
    n_big, space7 = 6_000_000_000, 62**7   # the estimate's 5 years of links, 7 characters
    # each example URL hashed by the episode's own codes.py: SHA-256 as a big number, then its 7-character code
    hashes = [{"url": u, "number": str(int.from_bytes(hashlib.sha256(u.encode()).digest())), "code": hash_code(u)}
              for u in seeds[0]["examples"]]
    return {"urls": seeds[0]["urls"], "seeds": list(COLLISION_SEEDS), "examples": seeds[0]["examples"],
            "exampleHashes": hashes, "byLength": rows,
            "atScale": {"links": n_big, "k": 7, "expectedCollisions": round(n_big * (n_big - 1) / (2 * space7)),  # computed
                        "chanceNextCollidesPct": round(100 * n_big / space7, 2)}}


def ids_part() -> dict:
    out: dict = {"seconds": None, "methods": list(ID_METHODS), "creators": list(ID_CREATORS)}
    for m in ID_METHODS:
        for c in ID_CREATORS:
            rounds = [{**jload(f"ids/round-{r}/{m}-{c:02d}.json"), "round": r} for r in range(1, ID_ROUNDS + 1)]
            best = max(rounds, key=lambda r: r["perSecond"])  # the fastest round: the most links a second
            out.setdefault(m, {})[str(c)] = {**best, "rounds": [{k: x[k] for k in ("round", "perSecond", "medMs", "p99Ms", "retries")}
                                                                for x in rounds]}
            out["seconds"] = best["seconds"]
    out["counterCodes"] = jload("ids/counter-codes.json")
    return out


def cache_part() -> dict:
    modes = {}
    for mode in ("none", "redis"):
        rounds = []
        for r in range(1, ROUNDS + 1):
            name = f"cache/round-{r}/{mode}"
            lat = latency(name)
            counts = jload(f"{name}-counts.json")
            looked = counts["redisHits"] + counts["redisMisses"]
            cpu = cpu_ms(counts["cpuUsec"])
            warm = counts["warmPerSecond"]
            rounds.append({**lat, "round": r, "dbLookups": counts["dbLookups"],
                           "dbPerSecond": round(counts["dbLookups"] / SECONDS),
                           "redisHits": counts["redisHits"], "redisMisses": counts["redisMisses"],
                           "hitPct": round(100 * counts["redisHits"] / looked, 1) if looked else 0.0,
                           "cpuMs": cpu, "dbCpuPct": round(100 * cpu["db"] / (SECONDS * 1000), 1),
                           "dbCpuMsPer1000": round(1000 * cpu["db"] / lat["redirected"], 1),
                           "appCpuMsPer1000": round(1000 * cpu["app"] / lat["redirected"], 1),
                           "redisCpuMsPer1000": round(1000 * cpu["redis"] / lat["redirected"], 1),
                           "appSeconds": app_seconds(counts["perSecond"], lat["firstRequestUnixS"]),
                           "warmSeconds": app_seconds(warm, min(l["t"] for l in warm) - 1) if warm else []})
        best = fastest(rounds)
        keep = ("round", "medMs", "p99Ms", "maxMs", "failed", "dropped", "hitPct", "dbLookups", "dbPerSecond", "dbCpuPct")
        modes[mode] = {**best, "rounds": [{k: x[k] for k in keep} for x in rounds]}
    warm = [json.loads(text(RUNS / f"cache/round-{r}/warm.json"))["metrics"] for r in range(1, ROUNDS + 1)]
    # the cache's TTL, read from the code (shortener.py: CACHE_TTL_MS = 3_600_000)
    ttl = re.search(r"^CACHE_TTL_MS = ([\d_]+)", text(Path(__file__).parent / "app" / "shortener.py"), re.M)
    return {"rate": RATE, "seconds": SECONDS, "warmClicks": WARM_CLICKS, "ttlMs": int(ttl.group(1).replace("_", "")),
            "traffic": jload("cache/traffic.json"),
            "warmRuns": [{"requests": m["http_reqs"]["count"], "perSecond": round(m["http_reqs"]["rate"], 1),
                          "failed": m["http_req_failed"]["passes"]} for m in warm], **modes}


def clicks_part() -> dict:
    modes = {}
    for mode in ("off", "sync", "queue"):
        rounds = []
        for r in range(1, ROUNDS + 1):
            name = f"clicks/round-{r}/{mode}"
            lat = latency(name)
            counts = jload(f"{name}-counts.json")
            rounds.append({**lat, "round": r, "rows": counts["rows"],
                           "lost": counts["redirected"] - counts["rows"] if mode != "off" else 0,
                           "drainSeconds": counts["drainSeconds"], "delay": counts["delayMs"],
                           "walSyncs": int(counts["wal"]["syncs"]), "walSyncMs": round(counts["wal"]["syncMs"]),
                           "walRecords": int(counts["wal"]["records"]), "cpuMs": cpu_ms(counts["cpuUsec"]),
                           "writerBatches": counts.get("writerBatches", 0), "biggestBatch": counts.get("biggestBatch", 0),
                           "clicksPerBatch": round(counts["rows"] / counts["writerBatches"], 1) if counts.get("writerBatches") else 0})
        best = fastest(rounds)
        keep = ("round", "medMs", "p99Ms", "maxMs", "dropped", "redirected", "rows", "lost", "walSyncs")
        modes[mode] = {**best, "rounds": [{k: x[k] for k in keep} for x in rounds],
                       "totalRedirected": sum(x["redirected"] for x in rounds), "totalRows": sum(x["rows"] for x in rounds),
                       "totalLost": sum(x["lost"] for x in rounds)}
    return {"rate": RATE, "seconds": SECONDS, "intended": RATE * SECONDS, **modes}


def failures_part() -> dict:
    w = jload("failures/writer-counts.json")
    lat = latency("failures/writer")
    t0 = lat["firstRequestUnixS"]
    writer = {
        "redirected": w["redirected"], "rows": w["rows"], "lost": w["redirected"] - w["rows"], "drainSeconds": w["drainSeconds"],
        "duplicatesSkipped": w["duplicatesSkipped"], "replayed": w["replayed"],
        "events": [{"t": round(e["t"] - t0, 1), "event": e["event"]} for e in w["events"]],
        "backlog": [{"t": round(b["t"] - t0, 1), "waiting": b["waiting"]} for b in w["backlog"]],
        "maxWaiting": max(b["waiting"] for b in w["backlog"]),
        "batches": [{"t": round(b["t"] - t0, 2), "batch": b["batch"], "written": b["written"], "replay": b["replay"]}
                    for b in w["batches"]],
        "biggestBatch": max(b["batch"] for b in w["batches"]),
        "latency": {k: lat[k] for k in ("requests", "failed", "dropped", "medMs", "p99Ms", "maxMs")},
        "seconds": lat["seconds"],
    }
    c = jload("failures/cache-counts.json")
    lat = latency("failures/cache")
    t1 = lat["firstRequestUnixS"]
    events = [{"t": round(e["t"] - t1, 1), "event": e["event"]} for e in c["events"]]
    by_t = {s["t"]: s for s in lat["seconds"]}
    seconds = [{**s, "p99Ms": by_t.get(s["t"], {}).get("p99Ms"), "medMs": by_t.get(s["t"], {}).get("medMs")}
               for s in app_seconds(c["perSecond"], t1) if 0 <= s["t"] < FAIL_SECONDS]
    kill, back = events[0]["t"], events[1]["t"]
    before = [s for s in seconds if 5 <= s["t"] < math.floor(kill)]
    during = [s for s in seconds if math.ceil(kill) + 1 <= s["t"] < math.floor(back)]
    after = [s for s in seconds if s["t"] >= math.ceil(back) + 1]
    avg = lambda xs, k: round(sum(s[k] for s in xs) / len(xs)) if xs else 0
    cache = {
        "events": events, "seconds": seconds, "dbLookups": c["dbLookups"],
        "latency": {k: lat[k] for k in ("requests", "failed", "dropped", "medMs", "p99Ms", "maxMs")},
        "dbPerSecondBefore": avg(before, "db"), "dbPerSecondDuring": avg(during, "db"),
        "dbPerSecondAfterFirst": after[0]["db"] if after else 0,
        "hitPctBefore": round(sum(s["hitPct"] for s in before) / len(before), 1) if before else 0.0,
        "cacheErrors": sum(s["cache_errors"] for s in seconds),
    }
    d = jload("failures/crash-demo.json")
    replay = [b for b in d["writerLog"] if b["replay"]]
    crash = {"clicks": d["clicks"], "savedBeforeCrash": d["savedBeforeCrash"], "rowsAfterCrash": d["rowsAfterCrash"],
             "pendingAfterCrash": d["pendingAfterCrash"], "replayedBatch": replay[0]["batch"] if replay else 0,
             "replayWritten": sum(b["written"] for b in replay), "replaySkipped": sum(b["skipped"] for b in replay),
             "rowsAfterRestart": d["rowsAfterRestart"], "pendingAfterRestart": d["pendingAfterRestart"],
             "writerLog": d["writerLog"]}
    return {"killAt": KILL_AT, "backAt": BACK_AT, "seconds": FAIL_SECONDS, "writer": writer, "cache": cache,
            "crash": crash}


def redirect_part() -> dict:
    out: dict = {s: lines(RUNS / f"redirect/{s}.txt") for s in ("301", "302", "307")}
    browser = {}
    for status in ("301", "302"):
        path = RUNS / f"redirect/browser-{status}-access-log.txt"
        if path.exists():
            log = [l for l in lines(path) if '"GET /' in l and "favicon" not in l]  # the browser's own icon request left out
            code = text(RUNS / f"redirect/browser-{status}-code.txt").strip()
            browser[status] = {"code": code, "opened": int(text(RUNS / f"redirect/browser-{status}-opened.txt").strip()),
                               "reachedUs": sum(1 for l in log if f'"GET /{code} ' in l),
                               "landed": sum(1 for l in log if '"GET /welcome' in l), "log": log}
    if browser:
        out["browser"] = browser
        note = text(RUNS / "redirect/browser.txt").strip().splitlines()
        out["browserNote"] = note
        out["browserVersion"] = next((l.split(":", 1)[1].strip() for l in note if l.startswith("User agent:")), "")
    return out


def change_part() -> dict:
    py = lines(RUNS / "change/pytest.txt")
    return {"pytest": [l for l in py if "::" in l],
            "summary": next((l.strip("= ") for l in reversed(py) if " passed" in l or " failed" in l), ""),
            "passed": sum(1 for l in py if "::" in l and "PASSED" in l),
            "failed": sum(1 for l in py if "::" in l and "FAILED" in l),
            "responses": lines(RUNS / "change/responses.txt"),
            "statuses": [int(l.split()[1]) for l in lines(RUNS / "change/responses.txt") if l.startswith("HTTP/1.1")],
            "oldPromoBefore": lines(RUNS / "change/old-promo-before.txt"),
            "oldPromoAfter": lines(RUNS / "change/old-promo-after.txt"),
            "cleanup": jload("change/cleanup.txt")}


# ── real code, for the code cards ────────────────────────────────────────────────────────────────

def py_block(path: Path, name: str) -> list[str]:
    """A function, class or top-level assignment from a Python file, by name, exactly as written."""
    src = text(path)
    for node in ast.parse(src).body:
        names = [node.name] if isinstance(node, (ast.FunctionDef, ast.ClassDef)) else \
            [t.id for t in getattr(node, "targets", []) if isinstance(t, ast.Name)]
        if name in names:
            return src.split("\n")[node.lineno - 1:node.end_lineno]
    raise KeyError(f"{name} in {path.name}")


def sql_block(path: Path, start: str) -> list[str]:
    """One statement from a .sql file: from the line that starts with `start` to the line that ends with ';'."""
    out, on = [], False
    for l in lines(path):
        on = on or l.startswith(start)
        if on:
            out.append(l)
            if l.rstrip().endswith(";"):
                break
    return out


def code_part() -> dict:
    sh, cw, cd, ib = APP / "shortener.py", APP / "click_writer.py", APP / "codes.py", APP / "ids_bench.py"
    schema = HERE / "db" / "schema.sql"
    return {
        "base62": py_block(cd, "base62"),
        "hashCode": py_block(cd, "hash_code"),
        "claim": py_block(sh, "CLAIM"),
        "resolve": py_block(sh, "resolve"),
        "cacheGet": py_block(sh, "cache_get"),
        "recordClick": py_block(sh, "record_click"),
        "create": py_block(sh, "create"),
        "reserved": py_block(sh, "RESERVED"),
        "writerInsert": py_block(cw, "INSERT"),
        "writerMain": py_block(cw, "main"),
        "idsCounter": py_block(ib, "COUNTER"),
        "idsHash": py_block(ib, "HASH"),
        "idsClaim": py_block(ib, "CLAIM"),
        "idsClaimBatch": py_block(ib, "CLAIM_BATCH"),
        "cleanup": py_block(APP / "cleanup.py", "DELETE"),
        "linksTable": sql_block(schema, "CREATE TABLE links"),
        "clicksTable": sql_block(schema, "CREATE TABLE clicks"),
        "keyPoolTable": sql_block(schema, "CREATE TABLE key_pool"),
    }


# Quoted verbatim from the primary sources in ../sources.md (read 2026-12-15).
QUOTES = {
    "rfc301": {"text": "any future references to this resource ought to use one of the enclosed URIs.",
               "source": "RFC 9110 §15.4.2, 301 Moved Permanently"},
    "rfc301Cache": {"text": "A 301 response is heuristically cacheable",
                    "source": "RFC 9110 §15.4.2"},
    "rfc302": {"text": "the client ought to continue to use the target URI for future requests.",
               "source": "RFC 9110 §15.4.3, 302 Found"},
    "rfc307": {"text": "the user agent MUST NOT change the request method if it performs an automatic redirection to that URI.",
               "source": "RFC 9110 §15.4.8, 307 Temporary Redirect"},
    "rfcOthers": {"text": "all other status codes are not heuristically cacheable.",
                  "source": "RFC 9110 §15.1"},
    "rfc410": {"text": "access to the target resource is no longer available at the origin server",
               "source": "RFC 9110 §15.5.11, 410 Gone"},
    "rfc404": {"text": "the origin server did not find a current representation for the target resource",
               "source": "RFC 9110 §15.5.5, 404 Not Found"},
    "pgSkipLocked": {"text": "With SKIP LOCKED, any selected rows that cannot be immediately locked are skipped.",
                     "source": "PostgreSQL 16 documentation, SELECT: The Locking Clause"},
    "redisPel": {"text": "a list of message IDs delivered but not yet acknowledged",
                 "source": "Redis documentation, XREADGROUP"},
    "redisStream": {"text": "A Redis stream is a data structure that acts like an append-only log",
                    "source": "Redis documentation, Redis Streams"},
}


def base62(n: int) -> str:
    digits = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
    out = ""
    while True:
        n, d = divmod(n, 62)
        out = digits[d] + out
        if n == 0:
            return out


def computed(est: dict, cache: dict, clicks: dict) -> dict:
    """Derived from the estimate and the measurements (tagged computed on screen)."""
    hit = cache["redis"]["hitPct"] / 100
    peak = est["peakReadsPerSEnvelope"]
    return {
        "birthday23Pct": round(100 * (1 - math.prod((365 - i) / 365 for i in range(23))), 1),  # 23 people, 365 days
        "space": {str(k): 62**k for k in range(1, 8)},
        "exampleCode": random_keys(1, seed=6)[0],  # the first code seed.py made (a real link in the runs' database)
        "poolKeys": random_keys(est["measured"]["links"] + 5, seed=6)[-5:],  # the key pool's first five (seed.py)
        "space7": 62**7,
        "base62Examples": [[n, base62(n)] for n in (0, 9, 10, 35, 36, 61, 62, 3843, 3844, 1_000_000)],
        "peakDbLookupsNoCache": peak,
        "peakDbLookupsWithCache": round(peak * (1 - hit)),
        "dbLookupsCutPct": round(100 * (1 - cache["redis"]["dbLookups"] / cache["none"]["dbLookups"]), 1),
        "dbCpuCutPct": round(100 * (1 - cache["redis"]["cpuMs"]["db"] / cache["none"]["cpuMs"]["db"]), 1),
        "syncOverOffP99": round(clicks["sync"]["p99Ms"] / clicks["off"]["p99Ms"], 1),  # how many times slower counting made it
        "syncOverQueueP99": round(clicks["sync"]["p99Ms"] / clicks["queue"]["p99Ms"], 1),
        "walSyncsPerClickSync": round(clicks["sync"]["walSyncs"] / clicks["sync"]["redirected"], 2),
        "walSyncsPerClickQueue": round(clicks["queue"]["walSyncs"] / clicks["queue"]["redirected"], 3),
    }


def summary(d: dict) -> str:
    """The numbers the scripts say, in one place (output_data_summary.txt)."""
    e, col, ids, c, k, f, ch, x = (d["estimate"], d["collisions"], d["ids"], d["cache"], d["clicks"], d["failures"],
                                   d["change"], d["computed"])
    out = ["HLD06 · Case Study: Design a URL Shortener · the numbers (from runs/, via make_hld06_data.py)",
           d["rule"], "",
           "ESTIMATE (assumptions: see the worksheet)", *("  " + l for l in e["worksheet"]),
           f"  measured: {e['measured']['links']:,} links take {e['measured']['totalBytes']:,} B = "
           f"{e['measured']['bytesPerLink']} B a link (table + primary key); 5 years at that size: "
           f"{e['measuredStorage5yBytes'] / 1e12:.2f} TB; 62^6 = {e['space6PerLinks']} x the links in 5 years", "",
           f"BIRTHDAY PROBLEM: {col['urls']:,} URLs, SHA-256 → k base62 characters (seeds {col['seeds']})"]
    for r in col["byLength"]:
        out.append(f"  k={r['k']}: space {r['space']:,}; collisions {r['collisions']:,} (seeds: {r['allSeeds']}); "
                   f"expected n(n-1)/2N {r['expected']:,}; most tries {r['maxTries']}")
    a = col["atScale"]
    out += [f"  at 6 billion links, 7 characters: expected collisions {a['expectedCollisions']:,}; "
            f"chance the next one collides {a['chanceNextCollidesPct']} %", "",
            f"ID GENERATION ({ids['seconds']} s a run, fastest of {ID_ROUNDS} rounds by links a second)"]
    for m in ID_METHODS:
        out.append(f"  {m:10s} " + "   ".join(f"x{cr}: {ids[m][str(cr)]['perSecond']:,}/s (median {ids[m][str(cr)]['medMs']} ms, "
                                                f"p99 {ids[m][str(cr)]['p99Ms']} ms, retries {ids[m][str(cr)]['retries']})"
                                                for cr in ID_CREATORS))
    out += [f"  counter's first codes: {ids['counterCodes']['first']}", "",
            f"CACHE: {RATE:,} clicks/s for {SECONDS} s, Zipf over {c['traffic']['links']:,} links "
            f"(top 1 % of links get {c['traffic']['top1PctShare']} % of clicks); redis warmed with {WARM_CLICKS:,} clicks"]
    for m in ("none", "redis"):
        r = c[m]
        out.append(f"  {m:5s} round {r['round']}: median {r['medMs']} ms, p99 {r['p99Ms']} ms, hit {r['hitPct']} %, "
                   f"db lookups {r['dbLookups']:,} ({r['dbPerSecond']:,}/s), db CPU {r['cpuMs']['db']:,} ms "
                   f"({r['dbCpuPct']} % of a CPU; {r['dbCpuMsPer1000']} ms per 1,000), app CPU {r['cpuMs']['app']:,} ms "
                   f"({r['appCpuMsPer1000']} ms per 1,000), failed {r['failed']}, dropped {r['dropped']}")
        out.append("        all rounds: " + "; ".join(f"r{y['round']} median {y['medMs']} p99 {y['p99Ms']} hit {y['hitPct']} "
                                                     f"db {y['dbLookups']:,}" for y in r["rounds"]))
    out += [f"  computed: lookups cut {x['dbLookupsCutPct']} %; db CPU cut {x['dbCpuCutPct']} %; at the 40,000/s peak: "
            f"{x['peakDbLookupsNoCache']:,} → {x['peakDbLookupsWithCache']:,} lookups/s", "",
            f"CLICKS: {RATE:,}/s for {SECONDS} s ({k['intended']:,} clicks), every click counted"]
    for m in ("off", "sync", "queue"):
        r = k[m]
        out.append(f"  {m:5s} round {r['round']}: median {r['medMs']} ms, p99 {r['p99Ms']} ms, max {r['maxMs']} ms, "
                   f"dropped {r['dropped']}, redirected {r['redirected']:,}, rows {r['rows']:,}, lost {r['lost']}, "
                   f"WAL syncs {r['walSyncs']:,} ({r['walSyncMs']:,} ms waiting)"
                   + (f", click→row median {r['delay']['medMs']} ms p99 {r['delay']['p99Ms']} ms" if r["delay"] else ""))
        out.append("        all rounds: " + "; ".join(f"r{y['round']} p99 {y['p99Ms']} dropped {y['dropped']} rows "
                                                     f"{y['rows']:,}/{y['redirected']:,}" for y in r["rounds"]))
    w, cc = f["writer"], f["cache"]
    out += [f"  computed: sync p99 is {x['syncOverOffP99']} x off's and {x['syncOverQueueP99']} x the queue's; WAL syncs per click: sync "
            f"{x['walSyncsPerClickSync']}, queue {x['walSyncsPerClickQueue']}", "",
            f"FAILURES ({RATE:,}/s for {FAIL_SECONDS} s, killed at {KILL_AT} s, started at {BACK_AT} s)",
            f"  writer: events {w['events']}; most waiting {w['maxWaiting']:,}; biggest batch {w['biggestBatch']:,}; "
            f"redirected {w['redirected']:,}, rows {w['rows']:,}, lost {w['lost']}; replayed {w['replayed']}, "
            f"duplicates skipped {w['duplicatesSkipped']}; drained {w['drainSeconds']} s after the run; "
            f"redirect p99 {w['latency']['p99Ms']} ms, failed {w['latency']['failed']}",
            f"  crash demo: {f['crash']['clicks']:,} clicks read and saved ({f['crash']['savedBeforeCrash']:,}), no XACK: "
            f"pending {f['crash']['pendingAfterCrash']:,}; after restart the writer replayed {f['crash']['replayedBatch']:,}: "
            f"written {f['crash']['replayWritten']}, skipped as duplicates {f['crash']['replaySkipped']:,}; rows "
            f"{f['crash']['rowsAfterRestart']:,}, pending {f['crash']['pendingAfterRestart']}",
            f"  cache:  events {cc['events']}; hit before {cc['hitPctBefore']} %; db lookups/s before {cc['dbPerSecondBefore']:,}, "
            f"during {cc['dbPerSecondDuring']:,}, first second after {cc['dbPerSecondAfterFirst']:,}; failed "
            f"{cc['latency']['failed']}; p99 {cc['latency']['p99Ms']} ms; cache errors {cc['cacheErrors']}", "",
            f"CHANGE REQUEST: pytest {ch['summary']} ({ch['passed']} passed, {ch['failed']} failed); cleanup {ch['cleanup']}"]
    if "browser" in d["redirect"]:
        b = d["redirect"]["browser"]
        out.append(f"301 vs 302 in a browser ({d['redirect']['browserVersion']}): " + "; ".join(
            f"{s}: opened {b[s]['opened']}, reached us {b[s]['reachedUs']}" for s in b))
    return "\n".join(out) + "\n"


# The data file's fields, written at its top as a comment (the types come from `as const`).
FIELDS = """HLD06 fields (every timed run: 3 rounds, interleaved; the round shown is the fastest by p99, `rounds` keeps all):
  environment[]   the laptop, Docker, image and package versions (runs/environment.txt)
  estimate        the worksheet (estimate.py): assume{…} (amber on screen), writesPerS(+Envelope), readsPerS(+Envelope),
                  peakReadsPerS(+Envelope), linksTotal, rawBytes, rowBytes, storageBytes, bandwidthBytesPerS,
                  codeLength{needed, space6, space7, headroom7}, worksheet[] (its lines), measured{links, bytesPerLink,
                  totalBytes, tableBytes, indexBytes, avgUrlChars} (seed.json: 1M links in Postgres),
                  measuredStorage5yBytes and space6PerLinks (computed)
  collisions      the birthday problem (collisions.py): urls, seeds, byLength[{k, space, collisions (seed 1), allSeeds,
                  min, max, expected (n(n-1)/2N), maxTries}], atScale{links: 6e9, expectedCollisions…} (computed)
  ids             links created a second (ids_bench.py): ids[method][creators] = {perSecond, medMs, p99Ms, maxMs,
                  retries, creates, rounds[]} (the round with the most links a second); counterCodes{first, count}
  redirect        the real answers, curl -i style: 301[], 302[], 307[] (lines); browser{301|302: {code, opened,
                  reachedUs, landed, log[]}}, browserVersion (the user agent) and browserNote[] (how), if the browser check was run
  cache           rate, seconds, warmClicks, traffic{top1PctShare…} (the Zipf curve), warmRuns[]; none / redis = the
                  fastest round: k6 numbers (medMs, p99Ms, maxMs, failed, dropped…), redirected, histogram[], sorted[]
                  (201 points), seconds[] (per second: requests, medMs, p99Ms), dbLookups (pg_stat_statements),
                  dbPerSecond, redisHits, redisMisses, hitPct, cpuMs{db, app, redis}, dbCpuPct (of one CPU),
                  db/app/redisCpuMsPer1000 (per 1,000 redirects), appSeconds[] (the app's own per-second counts:
                  redirects, hits, misses, db, cache_errors, hitPct), warmSeconds[] (the same during the warm-up)
  clicks          rate, seconds, intended; off (not counted) / sync / queue = the fastest round: k6 numbers, redirected, rows, lost,
                  drainSeconds, delay{medMs, p99Ms, maxMs} (click → row), walSyncs / walSyncMs / walRecords (pg_stat_wal),
                  cpuMs, writerBatches / biggestBatch / clicksPerBatch (the click writer's batches during the run);
                  totalRedirected / totalRows / totalLost over all rounds
  failures        killAt, backAt, seconds; writer{events[], backlog[] (queue length every 0.5 s), maxWaiting, batches[],
                  redirected, rows, lost, replayed, duplicatesSkipped, drainSeconds, latency, seconds[]};
                  cache{events[], seconds[] (per second: db, hits, misses, hitPct, cache_errors, medMs, p99Ms),
                  dbPerSecondBefore / During / AfterFirst, hitPctBefore, cacheErrors, latency}
                  (t = seconds from the run's first request, all in the Docker VM's clock);
                  crash{clicks, savedBeforeCrash, pendingAfterCrash, replayedBatch, replayWritten, replaySkipped,
                  rowsAfterRestart, pendingAfterRestart} (crash_demo.py: died after saving a batch, before XACK)
  change          pytest[] (the test lines), summary, passed, failed, responses[] (curl -i style), statuses[] (in order),
                  oldPromoBefore[] / oldPromoAfter[] (a link 40 days expired: before and after the cleanup), cleanup{graceDays, deleted}
  computed        derived numbers, tagged computed on screen: space{k: 62^k}, space7, base62Examples, peak lookups with and
                  without the cache, dbLookupsCutPct, dbCpuCutPct, syncOverOffP99, syncOverQueueP99, walSyncsPerClick*, birthday23Pct
                  (23 people: the chance two share a birthday)
  code            the real lines of the files, for code cards (found by name: py_block / sql_block)
  quotes          verbatim, with their source (see sources.md)"""


if __name__ == "__main__":
    est = estimate_part()
    cache = cache_part()
    clicks = clicks_part()
    data = {
        "environment": lines(RUNS / "environment.txt"),
        "rule": "Timed steps: 3 rounds, interleaved; each step's fastest round by p99 stands for it "
                "(ID methods: by links a second). Counts are exact.",
        "estimate": est,
        "collisions": collisions_part(),
        "ids": ids_part(),
        "redirect": redirect_part(),
        "cache": cache,
        "clicks": clicks,
        "failures": failures_part(),
        "change": change_part(),
        "computed": computed(est, cache, clicks),
        "code": code_part(),
        "quotes": QUOTES,
    }
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld06-case-study-design-a-url-shortener/code/make_hld06_data.py\n"
        "// from the saved runs in code/runs/ (one laptop: Intel Core i7-13700HX, Docker Desktop 29.9).\n"
        "// Don't edit by hand: rerun the script. Times in ms; sizes in bytes; *Pct in percent.\n"
        + "".join(f"// {l}\n" for l in FIELDS.split("\n")) + "\n"
        f"export const HLD06 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
    SUMMARY.write_text(summary(data), encoding="utf-8", newline="\n")
    print(f"wrote {TS}\nwrote {SUMMARY}")
