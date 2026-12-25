"""Turns HLD12's saved runs into the video's data file, so no scene retypes a number.

    python make_hld12_data.py
writes remotion/src/episodes/hld12/hld12Data.ts and output_data_summary.txt (the numbers the scripts say).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import csv
import io
import json
import math
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
APP = HERE / "app"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld12" / "hld12Data.ts"
sys.path.insert(0, str(HERE))
from run_experiments import (ALGORITHMS, BACK_AT, BENCH_CONNS, BENCH_KEYS, BENCH_N, BURST_CONNS, BURST_N,  # noqa: E402
                             FAIL_SECONDS, KILL_AT, MANNERS_WANT, ROUNDS, STEADY_KEYS, STEADY_RATE, STEADY_SECONDS)

LIMIT, WINDOW_MS = 100, 60_000
NAMES = {"fixed_window": "fixed window", "sliding_log": "sliding log", "sliding_window_counter": "sliding window counter",
         "token_bucket": "token bucket", "leaky_bucket": "leaky bucket"}


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def pct(values: list[float], p: float) -> float:
    v = sorted(values)
    return v[max(1, math.ceil(p / 100 * len(v))) - 1]


def most_in(times: list[float], span: float) -> int:
    """The most of these moments (ms) inside any `span` ms (a window (t - span, t])."""
    t, j, best = sorted(times), 0, 0
    for i, x in enumerate(t):
        while t[j] <= x - span:
            j += 1
        best = max(best, i - j + 1)
    return best


# ── the recorded trace ───────────────────────────────────────────────────────────────────────────

def trace() -> dict:
    plan = load("trace/plan.json")
    rec = {x["seq"]: x for x in load("trace/recorded.json")["requests"]}
    rep = load("trace/replay.json")
    copies = load("trace/copies.json")
    seconds = plan["seconds"]
    burst_end_ms = (plan["burstAtS"] + plan["burstSpanS"]) * 1000
    arrivals = [{"seq": s, "ms": rec[s]["arrivalMs"], "kind": rec[s]["kind"]} for s in sorted(rec)]
    out = {"seconds": seconds, "steadyPerS": plan["steadyPerS"], "burstAtS": plan["burstAtS"], "burstN": plan["burstN"],
           "burstSpanS": plan["burstSpanS"], "seed": plan["seed"], "requests": len(arrivals),
           "steady": sum(a["kind"] == "steady" for a in arrivals), "burst": sum(a["kind"] == "burst" for a in arrivals),
           "arrivals": [[round(a["ms"]), a["kind"][0]] for a in arrivals], "algorithms": {}}
    sets = {}
    for algo in ALGORITHMS:
        dec = {d["seq"]: d for d in rep["algorithms"][algo]["decisions"]}
        rows = [(a, dec[a["seq"]]) for a in arrivals]
        ok = [a for a, d in rows if d["allowed"]]
        no = [a for a, d in rows if not d["allowed"]]
        sets[algo] = {a["seq"] for a in ok}
        per = [{"t": t, "allowed": 0, "rejected": 0} for t in range(seconds + 1)]
        for a, d in rows:
            per[min(seconds, int(a["ms"] // 1000))]["allowed" if d["allowed"] else "rejected"] += 1
        steady_no_after = [a for a in no if a["kind"] == "steady" and a["ms"] >= burst_end_ms]
        x = {"allowed": len(ok), "rejected": len(no),
             "burstAllowed": sum(a["kind"] == "burst" for a in ok), "burstRejected": sum(a["kind"] == "burst" for a in no),
             "steadyRejected": sum(a["kind"] == "steady" for a in no), "steadyRejectedAfterBurst": len(steady_no_after),
             "lastSteadyRejectedS": round(max((a["ms"] for a in steady_no_after), default=0) / 1000, 1),
             "most60s": most_in([a["ms"] for a in ok], WINDOW_MS), "most1s": most_in([a["ms"] for a in ok], 1000),
             "luaVsPythonDiffer": rep["algorithms"][algo]["luaVsPythonDiffer"], "perSecond": per,
             "rejectedSeqs": [a["seq"] for a in no]}
        if algo == "leaky_bucket":
            delays = [d["delayMs"] for a, d in rows if d["allowed"]]
            served = [a["ms"] + d["delayMs"] for a, d in rows if d["allowed"]]
            x |= {"maxDelayMs": max(delays), "burstDelaysMs": [d["delayMs"] for a, d in rows if d["allowed"] and a["kind"] == "burst"],
                  "servedMost60s": most_in(served, WINDOW_MS), "servedMost1s": most_in(served, 1000),
                  "delayed": sum(1 for v in delays if v > 0)}
        out["algorithms"][algo] = x
    # the sliding window counter against the exact sliding log, request by request, on the same arrivals
    only_swc, only_log = sorted(sets["sliding_window_counter"] - sets["sliding_log"]), sorted(sets["sliding_log"] - sets["sliding_window_counter"])
    out["swc"] = {"onlySwc": only_swc, "onlyLog": only_log, "disagree": len(only_swc) + len(only_log),
                  "disagreeKinds": {k: sum(1 for q in only_swc + only_log if rec[q]["kind"] == k) for k in ("steady", "burst")},
                  "vsLogAllowed": out["algorithms"]["sliding_window_counter"]["allowed"] - out["algorithms"]["sliding_log"]["allowed"]}
    out["tokenVsLeakySameDecisions"] = sets["token_bucket"] == sets["leaky_bucket"]
    out["tokenVsLeakyDiffer"] = len(sets["token_bucket"] ^ sets["leaky_bucket"])
    # nginx's own leaky bucket, live, on the same requests
    ng = [(a, rec[a["seq"]]["nginx"]) for a in arrivals]
    ng_ok = {a["seq"] for a, n in ng if n["status"] != 429}
    leaky = {d["seq"]: d for d in rep["algorithms"]["leaky_bucket"]["decisions"]}
    held = [n["heldMs"] for a, n in ng if n["status"] != 429]
    out["nginx"] = {
        "allowed": len(ng_ok), "rejected": sum(1 for a, n in ng if n["status"] == 429),
        "statuses": {str(s): sum(1 for a, n in ng if n["status"] == s) for s in sorted({n["status"] for a, n in ng})},
        "limitReq": {k: sum(1 for a, n in ng if n["limitReq"] == k) for k in sorted({n["limitReq"] for a, n in ng})},
        "maxHeldMs": max(held), "burstHeldMs": [n["heldMs"] for a, n in ng if a["kind"] == "burst" and n["status"] != 429],
        "sameAsOurLeaky": sum(1 for a, n in ng if (n["status"] != 429) == leaky[a["seq"]]["allowed"]),
        "differFromOurLeaky": [a["seq"] for a, n in ng if (n["status"] != 429) != leaky[a["seq"]]["allowed"]],
        "maxHeldVsOurDelayMs": max(abs(n["heldMs"] - leaky[a["seq"]]["delayMs"]) for a, n in ng
                                   if n["status"] != 429 and leaky[a["seq"]]["allowed"]),
        "perSecond": [{"t": t, "allowed": sum(1 for a, n in ng if int(a["ms"] // 1000) == t and n["status"] != 429),
                       "rejected": sum(1 for a, n in ng if int(a["ms"] // 1000) == t and n["status"] == 429)}
                      for t in range(seconds + 1)]}
    out["copiesReached"] = sum(c.get("requests", 0) for c in copies.values())
    client = load("trace/client.json")["rows"]
    out["clientLateMs"] = {"med": round(statistics.median(r["sentMs"] - r["plannedMs"] for r in client), 2),
                           "max": round(max(r["sentMs"] - r["plannedMs"] for r in client), 2)}
    out["arrivalVsPlanMs"] = {"med": round(statistics.median(rec[s]["arrivalMs"] - plan["requests"][s]["t_ms"] for s in rec), 2)}
    return out


# ── the boundary, live ───────────────────────────────────────────────────────────────────────────

def edge() -> dict:
    e = load("edge/edge.json")
    out = {"n": e["n"], "halfMs": e["halfMs"], "rounds": e["rounds"], "algorithms": {}}
    for algo in ALGORITHMS:
        per = []
        for rnd in range(1, e["rounds"] + 1):
            rows = [x for x in e["rows"] if x["algorithm"] == algo and x["round"] == rnd]
            assert all(x["source"] == "redis" for x in rows), (algo, rnd, "a check that didn't reach Redis")
            ok = [x for x in rows if x["status"] == 200]
            when = sorted(x["checkedMs"] for x in ok)
            per.append({"round": rnd, "sent": len(rows), "allowed": len(ok), "rejected": sum(x["status"] == 429 for x in rows),
                        "other": sum(x["status"] not in (200, 429) for x in rows),
                        "allowedBefore": sum(1 for x in ok if x["checkedMs"] < 0), "allowedAfter": sum(1 for x in ok if x["checkedMs"] >= 0),
                        "checkedBeforeBoundary": sum(1 for x in rows if x["checkedMs"] is not None and x["checkedMs"] < 0),
                        "firstAllowedMs": when[0], "lastAllowedMs": when[-1], "allowedSpanMs": round(when[-1] - when[0], 1),
                        "maxLateMs": round(max(x["sentMs"] - x["plannedMs"] for x in rows), 1)})
        counts = [p["allowed"] for p in per]
        out["algorithms"][algo] = {"rounds": per, "allowed": counts, "min": min(counts), "max": max(counts),
                                   "chart": [[x["plannedMs"], x["checkedMs"], x["status"]] for x in e["rows"]
                                             if x["algorithm"] == algo and x["round"] == 1]}
    return out


def memory() -> dict:
    m = load("memory/memory.json")
    cases = {}
    for c in m["cases"]:
        cases[f'{c["algorithm"]}@{c["limit"]}'] = c
    log, swc = cases["sliding_log@100"], cases["sliding_window_counter@100"]
    return {"cases": cases, "computed": {"logOverSwc": round(log["bytesPerKey"] / swc["bytesPerKey"], 1)}}


def bench() -> dict:
    out = {"n": BENCH_N, "conns": BENCH_CONNS, "keys": BENCH_KEYS, "algorithms": {}}
    for algo in ALGORITHMS:
        rounds = []
        for rnd in range(1, ROUNDS + 1):
            rows = list(csv.DictReader(io.StringIO(text(RUNS / f"bench/round-{rnd}/{algo}.csv"))))
            r = rows[-1]
            rounds.append({"round": rnd, "rps": float(r["rps"]), "p50Ms": float(r["p50_latency_ms"]), "p99Ms": float(r["p99_latency_ms"])})
        best = max(rounds, key=lambda x: x["rps"])   # a pause on the laptop only ever lowers it
        out["algorithms"][algo] = {**best, "rounds": rounds}
    return out


def distributed() -> dict:
    out = {"n": BURST_N, "conns": BURST_CONNS, "rounds": ROUNDS, "modes": {}}
    for mode in ("local", "racy", "redis"):
        rounds = [load(f"distributed/round-{r}/{mode}.json") for r in range(1, ROUNDS + 1)]
        out["modes"][mode] = {"allowed": [b["allowed"] for b in rounds], "min": min(b["allowed"] for b in rounds),
                              "max": max(b["allowed"] for b in rounds),
                              "median": statistics.median(b["allowed"] for b in rounds),
                              "rejected": [b["rejected"] for b in rounds], "other": [b["other"] for b in rounds],
                              "spanMs": [b["spanMs"] for b in rounds],
                              "byCopy": [{k: v["allowed"] for k, v in b["byCopy"].items()} for b in rounds],
                              "requestsByCopy": [{k: v["requests"] for k, v in b["byCopy"].items()} for b in rounds],
                              "sources": [b.get("sources", {}) for b in rounds]}
    rc = load("distributed/racecount.json")   # one more racy burst, and the count Redis was left holding
    out["racecount"] = {"allowed": rc["allowed"], "storedCurr": int(rc["storedCount"]["curr"]),
                        "storedCount": rc["storedCount"], "spanMs": rc["spanMs"]}
    return out


def latency() -> dict:
    out = {"rate": STEADY_RATE, "seconds": STEADY_SECONDS, "keys": STEADY_KEYS, "rounds": ROUNDS, "modes": {}}
    for mode in ("none", "local", "redis"):
        rounds = [{"round": r, **load(f"latency/round-{r}/{mode}.json")} for r in range(1, ROUNDS + 1)]
        best = min(rounds, key=lambda x: x["p99Ms"])
        out["modes"][mode] = {**{k: best[k] for k in ("round", "requests", "statuses", "medMs", "p99Ms", "maxMs",
                                                      "checkMedUs", "checkP99Us", "checkMaxUs", "sortedMs", "sortedCheckUs")},
                              "every": [{k: x[k] for k in ("round", "medMs", "p99Ms", "checkMedUs", "checkP99Us")} for x in rounds]}
    m = out["modes"]
    out["computed"] = {"redisCheckMedMs": round(m["redis"]["checkMedUs"] / 1000, 3),
                       "redisCheckP99Ms": round(m["redis"]["checkP99Us"] / 1000, 3),
                       "addedMedMs": round(m["redis"]["medMs"] - m["none"]["medMs"], 3),
                       "addedP99Ms": round(m["redis"]["p99Ms"] - m["none"]["p99Ms"], 3)}
    return out


def failure() -> dict:
    out = {"seconds": FAIL_SECONDS, "killAt": KILL_AT, "backAt": BACK_AT, "modes": {}}
    for mode in ("open", "closed", "local"):
        f = load(f"failure/{mode}.json")
        t0 = f["t0Ms"]
        ev = {e["event"]: e["t"] for e in f["events"]}
        down, up = ev["Redis killed"], ev["Redis started"]
        per = []
        for t in range(f["seconds"]):
            row = {"t": t}
            for who in ("normal", "abusive"):
                xs = [x for x in f["rows"] if x["who"] == who and int((x["atMs"] - t0) // 1000) == t]
                row[who] = {"ok": sum(x["status"] == 200 for x in xs), "limited": sum(x["status"] == 429 for x in xs),
                            "unavailable": sum(x["status"] == 503 for x in xs), "failed": sum(x["status"] == 0 for x in xs)}
            per.append(row)

        def tally(who: str, a: float, b: float) -> dict:
            xs = [x for x in f["rows"] if x["who"] == who and a <= (x["atMs"] - t0) / 1000 < b]
            return {"sent": len(xs), "ok": sum(x["status"] == 200 for x in xs), "limited": sum(x["status"] == 429 for x in xs),
                    "unavailable": sum(x["status"] == 503 for x in xs), "failed": sum(x["status"] == 0 for x in xs),
                    "maxMs": round(max((x["ms"] for x in xs), default=0), 1)}

        out["modes"][mode] = {"events": f["events"], "downAt": down, "upAt": up, "perSecond": per,
                              "before": {w: tally(w, 0, down) for w in ("normal", "abusive")},
                              "during": {w: tally(w, down, up) for w in ("normal", "abusive")},
                              "after": {w: tally(w, up, f["seconds"] + 5) for w in ("normal", "abusive")},
                              "sources": {s: sum(1 for x in f["rows"] if x["source"] == s) for s in sorted({x["source"] for x in f["rows"]})}}
    return out


def change() -> dict:
    lines = text(RUNS / "change/pytest.txt").splitlines()
    tests = [l for l in lines if "::" in l and ("PASSED" in l or "FAILED" in l)]
    summary = next(l.strip("= ").strip() for l in reversed(lines) if " passed" in l or " failed" in l)
    v1, v2 = text(APP / "plans.json").splitlines(), text(APP / "plans_v2.json").splitlines()
    return {"pytest": [t.split("::")[1].replace(" PASSED", " ✓").split(" [")[0].strip() for t in tests],
            "passed": sum("PASSED" in t for t in tests), "failed": sum("FAILED" in t for t in tests), "summary": summary,
            "counts": {k: {"sent": b["n"], "allowed": b["allowed"], "rejected": b["rejected"]}
                       for k, b in (("free", load("change/free-customer.json")), ("pro", load("change/acme-pro.json")))},
            "curl": text(RUNS / "change/curl.txt").splitlines(),
            "plansV1": [l for l in v1 if '"standard"' in l or "default_plan" in l],
            "plansV2": [l for l in v2 if '"free"' in l or '"pro"' in l or "acme-pro" in l or "default_plan" in l]}


def manners() -> dict:
    m = load("manners/manners.json")
    return {"want": MANNERS_WANT, **m, "curl": text(RUNS / "manners/curl.txt").splitlines(),
            "computed": {"hammerSentPerPolite": round(m["hammer"]["sent"] / m["polite"]["sent"], 1),
                         "hammerSecondsSooner": round(m["polite"]["seconds"] - m["hammer"]["seconds"], 2)}}


def unit() -> dict:
    lines = text(RUNS / "unit/pytest.txt").splitlines()
    tests = [l for l in lines if "::" in l and ("PASSED" in l or "FAILED" in l)]
    return {"pytest": [t.split("::")[1].split(" PASSED")[0].split(" FAILED")[0] for t in tests],
            "passed": sum("PASSED" in t for t in tests), "failed": sum("FAILED" in t for t in tests),
            "summary": next(l.strip("= ").strip() for l in reversed(lines) if " passed" in l or " failed" in l)}


def estimate(mem: dict, b: dict, lat: dict) -> dict:
    """The back-of-the-envelope estimate (assumptions marked), with the measured numbers plugged in."""
    keys_total, active, peak = 10_000_000, 1_000_000, 50_000
    swc_b = mem["cases"]["sliding_window_counter@100"]["bytesPerKey"]
    log_b = mem["cases"]["sliding_log@100"]["bytesPerKey"]
    rps = b["algorithms"]["sliding_window_counter"]["rps"]
    busy = 0.5
    shards = math.ceil(peak / (rps * busy))
    w = [
        "TRAFFIC",
        f"API keys                 {keys_total:,} (assume)",
        f"active in the peak minute {active:,} (assume)",
        f"peak requests            {peak:,} / s (assume)",
        f"limiter checks           {peak:,} / s (one per request)",
        "MEMORY (active keys x bytes per key, measured)",
        f"two counters             {active:,} x {swc_b:,.0f} B = {active * swc_b / 1e6:,.0f} MB",
        f"a log of 100 times       {active:,} x {log_b:,.0f} B = {active * log_b / 1e9:,.1f} GB",
        "REDIS",
        f"one Redis (1 CPU)        {rps:,.0f} checks / s (measured)",
        f"keep each under {int(busy * 100)} % busy (assume)",
        f"Redis primaries          {peak:,} / ({rps:,.0f} x {busy}) = {peak / (rps * busy):.2f} -> {shards}",
    ]
    return {"apiKeys": keys_total, "activeKeys": active, "peakPerS": peak, "checksPerS": peak, "busyShare": busy,
            "swcBytesPerKey": swc_b, "logBytesPerKey": log_b, "swcMemoryBytes": round(active * swc_b),
            "logMemoryBytes": round(active * log_b), "redisChecksPerS": rps, "shards": shards,
            "shardsExact": round(peak / (rps * busy), 2), "worksheet": w}


def lines_of(path: Path) -> list[str]:
    return text(path).rstrip("\n").split("\n")


def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / classes / constants (or Class.method), by name."""
    src = text(path)
    lines = src.split("\n")
    tree = ast.parse(src)
    out = {}
    for node in tree.body:
        name = getattr(node, "name", None) or (node.targets[0].id if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name) else None)
        if name in names:
            out[name] = lines[node.lineno - 1:node.end_lineno]
        if isinstance(node, ast.ClassDef):
            for sub in node.body:
                if isinstance(sub, ast.FunctionDef) and f"{node.name}.{sub.name}" in names:
                    out[f"{node.name}.{sub.name}"] = lines[sub.lineno - 1:sub.end_lineno]
    return out


QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "rfc6585": {"text": 'The 429 status code indicates that the user has sent too many requests in a given amount of time ("rate limiting").',
                "source": "RFC 6585, Additional HTTP Status Codes (2012), §4"},
    "rfc6585RetryAfter": {"text": "MAY include a Retry-After header indicating how long to wait before making a new request.",
                          "source": "RFC 6585 (2012), §4"},
    "rfc6585Counting": {"text": "Note that this specification does not define how the origin server identifies the user, nor how it counts requests.",
                        "source": "RFC 6585 (2012), §4"},
    "rfc9110RetryAfter": {"text": 'Servers send the "Retry-After" header field to indicate how long the user agent ought to wait',
                          "source": "RFC 9110, HTTP Semantics (2022), §10.2.3"},
    "draftAbstract": {"text": "This document defines the RateLimit-Policy and RateLimit HTTP header fields for servers to advertise their quota policies",
                      "source": "draft-ietf-httpapi-ratelimit-headers-12 (an Internet-Draft, 20 November 2026), abstract"},
    "nginxLeaky": {"text": "The limitation is done using the “leaky bucket” method.",
                   "source": "nginx docs, ngx_http_limit_req_module"},
    "nginxBurst": {"text": "Excessive requests are delayed until their number exceeds the maximum burst size in which case the request is terminated with an error.",
                   "source": "nginx docs, ngx_http_limit_req_module"},
    "redisAtomic": {"text": "Redis guarantees the script's atomic execution.",
                    "source": "Redis docs, Scripting with Lua"},
    "redisBlocked": {"text": "While executing the script, all server activities are blocked during its entire runtime.",
                     "source": "Redis docs, Scripting with Lua"},
    "redisMemoryUsage": {"text": "The MEMORY USAGE command reports the number of bytes that a key and its value require to be stored in RAM.",
                         "source": "Redis docs, MEMORY USAGE"},
    "stripeToken": {"text": "We use the token bucket algorithm to do rate limiting.",
                    "source": "Stripe, Scaling your API with rate limiters (Paul Tarjan, 2017)"},
    "stripeRedis": {"text": "We implement our rate limiters using Redis.",
                    "source": "Stripe, Scaling your API with rate limiters (2017)"},
    "stripeFailOpen": {"text": "This means catching exceptions at all levels so that any coding or operational errors would fail open and the API would still stay functional.",
                       "source": "Stripe, Scaling your API with rate limiters (2017)"},
    "stripeBurst": {"text": "After analyzing our traffic patterns, we added the ability to briefly burst above the cap",
                    "source": "Stripe, Scaling your API with rate limiters (2017)"},
    "cloudflareError": {"text": "0.003% of requests have been wrongly allowed or rate limited",
                        "source": "Cloudflare blog, How we built rate limiting capable of scaling to millions of domains (2017)",
                        "requests": 400_000_000, "sources": 270_000},
    "cloudflareAssumes": {"text": "This algorithm assumes a constant rate of requests during the previous sampling period",
                          "source": "Cloudflare blog (2017)"},
    "githubLimit": {"text": "All of these requests count towards your personal rate limit of 5,000 requests per hour.",
                    "source": "GitHub Docs, Rate limits for the REST API"},
    "githubUnauth": {"text": "The primary rate limit for unauthenticated requests is 60 requests per hour.",
                     "source": "GitHub Docs, Rate limits for the REST API"},
}

FIELDS = """
HLD12 fields (one laptop: Intel Core i7-13700HX, Docker Desktop 29.9; times in ms, sizes in bytes). Every rule:
100 requests a minute (`rule`). Timed runs: 3 rounds, interleaved; the round shown is the fastest by p99, `every`
keeps all. Counts that vary from run to run (the boundary, the race) keep every round.
environment[]   the laptop, Docker, image and package versions (runs/environment.txt)
rule            limit, windowS: 100 a minute, the same for every algorithm
trace           the recorded trace (trace_plan.py, seeded): seconds, steadyPerS, burstAtS, burstN, burstSpanS, requests,
                steady, burst, arrivals[[ms, 's'|'b']] (as nginx saw them arrive, ms from the trace's start);
                algorithms[algo]: allowed, rejected, burstAllowed, burstRejected, steadyRejected,
                steadyRejectedAfterBurst, lastSteadyRejectedS, most60s / most1s (the most let through in any 60 s /
                any 1 s), luaVsPythonDiffer (0 = the Lua script and its Python twin agreed on every request),
                perSecond[{t, allowed, rejected}], rejectedSeqs[]; leaky_bucket also: maxDelayMs, burstDelaysMs[],
                delayed, servedMost60s / servedMost1s (counted when they leave the bucket);
                swc{onlySwc[] / onlyLog[] (requests only one of the two let through), disagree, disagreeKinds,
                vsLogAllowed} (the sliding window counter against the exact sliding log, same arrivals);
                tokenVsLeakySameDecisions, tokenVsLeakyDiffer; nginx{allowed, rejected, statuses, limitReq (PASSED /
                DELAYED / REJECTED, nginx's own), maxHeldMs, burstHeldMs[], sameAsOurLeaky, differFromOurLeaky[],
                maxHeldVsOurDelayMs, perSecond[]} (nginx's limit_req, live, on the same requests); copiesReached
                (requests the copies saw: nginx's 429s never got there); clientLateMs, arrivalVsPlanMs
edge            the boundary, live (Redis's clock): n before + n after a minute boundary within halfMs each,
                3 boundaries; algorithms[algo]: allowed[] (per round), min, max, rounds[{allowed, allowedBefore,
                allowedAfter, firstAllowedMs, lastAllowedMs, allowedSpanMs, maxLateMs…}], chart[[plannedMs,
                checkedMs, status]] (round 1)
memory          cases['<algo>@<limit>']: bytesPerKey (used_memory after − before, ÷ keys), memoryUsage (MEMORY USAGE of
                one key, SAMPLES 0), type, encoding, elements, keys; computed.logOverSwc
bench           redis-benchmark: n, conns, keys; algorithms[algo]: rps (checks a second, the best of 3 rounds), p50Ms,
                p99Ms, rounds[]
distributed     one key, n requests from conns connections through three copies, 3 rounds: modes local / racy /
                redis: allowed[], min, max, median, byCopy[], requestsByCopy[], spanMs[], sources[] (who decided: all
                `redis` = every check reached Redis); racecount (one more racy burst: allowed, storedCurr = the count
                Redis was left holding, storedCount)
latency         rate a second for seconds s over `keys` keys: modes none / local / redis (fastest round by p99):
                medMs, p99Ms, maxMs, checkMedUs, checkP99Us (the check inside the copy), sortedMs[], sortedCheckUs[],
                every[]; computed{redisCheckMedMs, redisCheckP99Ms, addedMedMs, addedP99Ms}
failure         Redis killed at ~killAt s, started at ~backAt s (events[] / downAt / upAt: the real moments): modes open /
                closed / local: perSecond[{t, normal{ok, limited, unavailable, failed}, abusive{…}}], before / during /
                after {normal, abusive}: sent, ok, limited, unavailable, failed, maxMs; sources (who decided)
manners         polite / hammer: want, ok, sent, rejected, seconds, waits[] (the Retry-After values the polite client
                obeyed); curl[] (the 1st, 100th and 101st answers); computed.hammerSentPerPolite, hammerSecondsSooner
change          the change request: pytest[], passed, failed, summary; counts.free / counts.pro {sent, allowed,
                rejected}; curl[]; plansV1[] / plansV2[] (the config lines that changed)
unit            the algorithms' tests: pytest[], passed, failed, summary
estimate        the worksheet[] and its numbers (assumptions: apiKeys, activeKeys, peakPerS, busyShare; measured:
                swcBytesPerKey, logBytesPerKey, redisChecksPerS; computed: swcMemoryBytes, logMemoryBytes, shards)
code            the real lines: lua[algo][], and Python by name (limiters.py, service.py)
quotes          verbatim, with sources (see sources.md)
"""


def main() -> None:
    mem, b, lat = memory(), bench(), latency()
    data = {
        "environment": [l for l in text(RUNS / "environment.txt").strip().splitlines() if not l.startswith("Starting")][:6],
        "rule": {"limit": LIMIT, "windowS": WINDOW_MS // 1000},
        "trace": trace(),
        "edge": edge(),
        "memory": mem,
        "bench": b,
        "distributed": distributed(),
        "latency": lat,
        "failure": failure(),
        "manners": manners(),
        "change": change(),
        "unit": unit(),
        "estimate": estimate(mem, b, lat),
        "code": {"lua": {a: lines_of(APP / "lua" / f"{a}.lua") for a in ALGORITHMS},
                 **functions(APP / "limiters.py", "RedisLimiter.check", "RacyRedisLimiter.check", "Limiter"),
                 **functions(APP / "service.py", "check", "rule_for"),
                 "plansV2": lines_of(APP / "plans_v2.json")},
        "quotes": QUOTES,
    }
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld12-case-study-design-a-rate-limiter/code/make_hld12_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD12 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
    s = summary(data)
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))


def summary(d: dict) -> list[str]:
    s = ["HLD12 · Case Study: Design a Rate Limiter · the numbers (from runs/, via make_hld12_data.py)",
         "Every rule: 100 requests a minute. Timed runs: 3 rounds, interleaved, the fastest by p99 shown. Counts exact.", ""]
    t = d["trace"]
    s.append(f"TRACE ({t['requests']} requests: {t['steady']} steady at {t['steadyPerS']}/s for {t['seconds']} s + a burst of "
             f"{t['burst']} in {t['burstSpanS']} s at {t['burstAtS']} s; arrivals as nginx recorded them)")
    for algo, x in t["algorithms"].items():
        extra = (f", max delay {x['maxDelayMs']} ms, delayed {x['delayed']}, served most 60 s {x['servedMost60s']} / 1 s {x['servedMost1s']}"
                 if algo == "leaky_bucket" else "")
        s.append(f"  {algo:24s} allowed {x['allowed']} rejected {x['rejected']}; burst {x['burstAllowed']} of {t['burst']}; "
                 f"steady rejected {x['steadyRejected']} (after the burst {x['steadyRejectedAfterBurst']}, last at "
                 f"{x['lastSteadyRejectedS']} s); most in 60 s {x['most60s']}, in 1 s {x['most1s']}; Lua vs Python differ "
                 f"{x['luaVsPythonDiffer']}{extra}")
    s.append(f"  swc vs its own exact count: {t['swc']}; token vs leaky same decisions: {t['tokenVsLeakySameDecisions']} "
             f"(differ {t['tokenVsLeakyDiffer']})")
    n = t["nginx"]
    s.append(f"  nginx limit_req live: allowed {n['allowed']}, rejected {n['rejected']}, {n['limitReq']}, max held {n['maxHeldMs']} ms; "
             f"same as our leaky bucket on {n['sameAsOurLeaky']} of {t['requests']} (differ: {n['differFromOurLeaky']}); "
             f"held vs our delay max diff {n['maxHeldVsOurDelayMs']} ms; copies reached {t['copiesReached']}")
    s.append(f"  client late: {t['clientLateMs']}; arrival vs plan: {t['arrivalVsPlanMs']}")
    s.append("")
    e = d["edge"]
    s.append(f"EDGE (live, {e['n']} in the last {e['halfMs']} ms of a minute + {e['n']} in the first {e['halfMs']} ms; {e['rounds']} boundaries)")
    for algo, x in e["algorithms"].items():
        s.append(f"  {algo:24s} allowed {x['allowed']}; " + "; ".join(
            f"r{p['round']}: {p['allowedBefore']}+{p['allowedAfter']} span {p['allowedSpanMs']} ms (first {p['firstAllowedMs']}, last {p['lastAllowedMs']}), "
            f"checked before {p['checkedBeforeBoundary']}, other {p['other']}, late max {p['maxLateMs']}" for p in x["rounds"]))
    s.append("")
    s.append("MEMORY")
    for k, c in d["memory"]["cases"].items():
        s.append(f"  {k:28s} {c['bytesPerKey']} B per key (MEMORY USAGE {c['memoryUsage']} B, {c['type']} {c['encoding']}, {c['elements']} elements, {c['keys']} keys)")
    s.append(f"  computed: {d['memory']['computed']}")
    s.append("BENCH (redis-benchmark, best of 3)")
    for algo, x in d["bench"]["algorithms"].items():
        s.append(f"  {algo:24s} {x['rps']:,.0f} checks/s (p50 {x['p50Ms']} p99 {x['p99Ms']} ms); rounds {[r['rps'] for r in x['rounds']]}")
    s.append("")
    s.append("DISTRIBUTED (one key, 1,000 requests at once, three copies)")
    for mode, x in d["distributed"]["modes"].items():
        s.append(f"  {mode:6s} allowed {x['allowed']} by copy {x['byCopy']} span {x['spanMs']} ms other {x['other']} sources {x['sources']}")
    s.append(f"  racecount: {d['distributed']['racecount']}")
    s.append("LATENCY (300/s, 20 s, 1,000 keys; fastest round by p99)")
    for mode, x in d["latency"]["modes"].items():
        s.append(f"  {mode:6s} round {x['round']}: med {x['medMs']} p99 {x['p99Ms']} ms; check med {x['checkMedUs']} p99 {x['checkP99Us']} us; every {x['every']}")
    s.append(f"  computed: {d['latency']['computed']}")
    s.append("")
    s.append("FAILURE (Redis killed, then started)")
    for mode, x in d["failure"]["modes"].items():
        s.append(f"  {mode:6s} down {x['downAt']} s, up {x['upAt']} s; before {x['before']}; during {x['during']}; after {x['after']}; sources {x['sources']}")
    s.append("")
    m = d["manners"]
    s.append(f"MANNERS: polite {m['polite']} | hammer {m['hammer']} | computed {m['computed']}")
    c = d["change"]
    s.append(f"CHANGE: {c['summary']}; counts {c['counts']}")
    s.append(f"UNIT: {d['unit']['summary']}")
    s.append("")
    s.append("ESTIMATE")
    s += [f"  {l}" for l in d["estimate"]["worksheet"]]
    return s


if __name__ == "__main__":
    main()
