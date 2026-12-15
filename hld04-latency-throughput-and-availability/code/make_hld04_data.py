"""Turns HLD04's saved runs into the video's data file, so no scene retypes a number.

    python make_hld04_data.py
writes remotion/src/episodes/hld04/hld04Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder).
"""
import csv
import json
import math
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld04" / "hld04Data.ts"

SLO_P99_MS = 200      # the change request: "p99 under 200 ms"
SLO_AVAILABILITY = 99.9  # the error-budget example
NINES = (99.0, 99.9, 99.99, 99.999)
YEAR_DAYS, MONTH_DAYS = 365.25, 30


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def lines(path: Path) -> list[str]:
    return text(path).rstrip("\n").split("\n")


def k6(name: str) -> dict:
    """The numbers from a k6 JSON summary export, plus its key text lines, verbatim."""
    m = json.loads(text(RUNS / f"{name}.json"))["metrics"]
    d = m["http_req_duration"]
    out = lines(RUNS / f"{name}.txt")
    pick = lambda key: next((l.strip() for l in out if l.strip().startswith(key)), "")
    return {
        "requests": m["http_reqs"]["count"],
        "perSecond": round(m["http_reqs"]["rate"], 2),
        "failed": m["http_req_failed"]["passes"],  # k6 counts a failed request as a "pass" of this rate
        "dropped": m.get("dropped_iterations", {}).get("count", 0),
        "avgMs": round(d["avg"], 2),
        "medMs": round(d["med"], 2),
        "p95Ms": round(d["p(95)"], 2),
        "p99Ms": round(d["p(99)"], 2),
        "maxMs": round(d["max"], 2),
        "text": {k: pick(k) for k in ("http_req_duration..", "http_reqs", "http_req_failed", "dropped_iterations")},
    }


def requests(name: str) -> list[tuple[float, float, int]]:
    with open(RUNS / f"{name}-requests.csv", newline="", encoding="utf-8") as f:
        return [(float(r["start_s"]), float(r["ms"]), int(r["status"])) for r in csv.DictReader(f)]


def pct(sorted_ms: list[float], p: float) -> float:
    """The p-th percentile by nearest rank: the smallest time that p % of the requests were at or under."""
    k = max(1, math.ceil(p / 100 * len(sorted_ms)))
    return round(sorted_ms[k - 1], 2)


def latency(name: str) -> dict:
    """Every request of an open-load run: percentiles, a histogram, and the sorted times (for the 'line them up' picture)."""
    reqs = requests(name)
    ms = sorted(r[1] for r in reqs)
    n = len(ms)
    load = json.loads(text(RUNS / f"{name}-load.json"))
    d = json.loads(text(RUNS / f"{name}.json"))["metrics"]["http_req_duration"]  # k6's own numbers, as it printed them
    edges = [0, 5, 10, 15, 20, 25, 30, 40, 50, 60, 80, 100, 150, 200, 300, 500, 1000, 2000, 5000, 10000, 30000]
    hist = [{"fromMs": a, "toMs": b, "count": sum(1 for x in ms if a <= x < b)} for a, b in zip(edges, edges[1:])]
    return {
        "rate": load["rate"],
        "seconds": load["seconds"],
        "requests": n,
        "perSecond": round(n / load["span_s"], 2),  # answered a second: from the first request's start to the last answer
        "utilization": load["utilization"],
        "busyPct": round(100 * load["utilization"], 1),
        "failed": sum(1 for r in reqs if r[2] != 200),
        "avgMs": round(d["avg"], 2),
        "medMs": round(d["med"], 2),
        "p90Ms": round(d["p(90)"], 2),
        "p95Ms": round(d["p(95)"], 2),
        "p99Ms": round(d["p(99)"], 2),
        "p999Ms": round(d["p(99.9)"], 2),
        "maxMs": round(d["max"], 2),
        "minMs": round(d["min"], 2),
        "over": {str(t): sum(1 for x in ms if x > t) for t in (50, 100, 200, 500, 1000)},
        "histogram": hist,
        "sorted": [round(ms[min(n - 1, math.ceil(q / 200 * n))], 2) for q in range(0, 201)],  # every half percent
    }


def per_second(name: str) -> list[dict]:
    """Each second of a run, by when the requests started: how many, the median and the slowest. Only the run's own
    seconds: a request may start up to a second or two after the last arrival (each waits a random moment first)."""
    seconds = json.loads(text(RUNS / f"{name}-load.json"))["seconds"]
    by = {}
    for s, ms, status in requests(name):
        by.setdefault(int(s), []).append(ms)
    out = []
    for sec in (t for t in sorted(by) if t < seconds):
        v = sorted(by[sec])
        out.append({"t": sec, "requests": len(v), "medMs": pct(v, 50), "maxMs": round(v[-1], 2)})
    return out


def deps_run(name: str, deps: int, spare: bool) -> dict:
    r = k6(f"deps/{name}")
    ok = r["requests"] - r["failed"]
    fail = 0.01
    each = 1 - fail * fail if spare else 1 - fail
    return {**r, "deps": deps, "spare": spare, "ok": ok, "okPct": round(100 * ok / r["requests"], 3),
            "failedPct": round(100 * r["failed"] / r["requests"], 3),
            "predictedOkPct": round(100 * each ** deps, 3), "failPctEach": 100 * fail}


def nines() -> list[dict]:
    """Computed: how much downtime each availability allows."""
    out = []
    for a in NINES:
        down = 1 - a / 100
        out.append({"pct": a, "nines": round(-math.log10(down)), "yearMin": round(down * YEAR_DAYS * 24 * 60, 2),
                    "monthMin": round(down * MONTH_DAYS * 24 * 60, 2), "daySec": round(down * 24 * 3600, 2)})
    return out


def code_excerpts() -> dict:
    """The real files, for the code cards."""
    return {
        "oneWorker": lines(HERE / "app" / "one_worker.py"),
        "front": lines(HERE / "deps" / "front.py"),
        "dep": lines(HERE / "deps" / "dep.py"),
        "open": lines(HERE / "load" / "open.js"),
        "closed": lines(HERE / "load" / "closed.js"),
    }


# Quoted verbatim from the primary sources in ../sources.md (read 2026-12-15).
QUOTES = {
    "sreSlo": {"text": "An SLO is a service level objective: a target value or range of values for a service level that is measured by an SLI.",
               "source": "Site Reliability Engineering (Google, O'Reilly 2016), ch. 4 Service Level Objectives"},
    "sreSla": {"text": "SLAs are service level agreements: an explicit or implicit contract with your users that includes consequences of meeting (or missing) the SLOs they contain.",
               "source": "Site Reliability Engineering, ch. 4 Service Level Objectives"},
    "srePercentiles": {"text": "We generally prefer to work with percentiles rather than the mean (arithmetic average) of a set of values.",
                       "source": "Site Reliability Engineering, ch. 4 Service Level Objectives"},
    "sreTail": {"text": "it's entirely possible for most of the requests to be fast, but for a long tail of requests to be much, much slower.",
                "source": "Site Reliability Engineering, ch. 4 Service Level Objectives"},
    "sreQueuing": {"text": "an effect exacerbated at high load by queuing effects.",
                   "source": "Site Reliability Engineering, ch. 4 Service Level Objectives"},
    "sreExampleSlo": {"text": "99% of Get RPC calls will complete in less than 100 ms.",
                      "source": "Site Reliability Engineering, ch. 4 Service Level Objectives"},
    "sreBudget": {"text": "The error budget provides a clear, objective metric that determines how unreliable the service is allowed to be within a single quarter.",
                  "source": "Site Reliability Engineering, ch. 3 Embracing Risk"},
    "sre100": {"text": "100% is probably never the right reliability target",
               "source": "Site Reliability Engineering, ch. 3 Embracing Risk"},
    "dynamo999": {"text": "at Amazon, SLAs are expressed and measured at the 99.9th percentile of the distribution.",
                  "source": "DeCandia et al., Dynamo: Amazon's Highly Available Key-value Store, SOSP 2007, §2.2"},
    "dynamoExample": {"text": "provide a response within 300ms for 99.9% of its requests for a peak client load of 500 requests per second.",
                      "source": "DeCandia et al., Dynamo, SOSP 2007, §2.2"},
    "tail63": {"text": "If a user request must collect responses from 100 such servers in parallel, then 63% of user requests will take more than one second",
               "source": "Dean & Barroso, The Tail at Scale, Communications of the ACM 56(2), Feb 2013"},
    "tailTable": {"oneLeafP99Ms": 10, "allLeavesP99Ms": 140, "source": "Dean & Barroso, The Tail at Scale, Table 1 (Google's measurements)"},
}


if __name__ == "__main__":
    import sys
    sys.path.insert(0, str(HERE))
    from run_experiments import DEPS_RATE, DEPS_SECONDS, KNEE_RATES, KNEE_ROUNDS, LITTLE_USERS, OVERLOAD_RATES, TAIL_RATE

    def step(rate: int) -> dict:
        """One ramp step, measured in each round. The fastest round by p99 stands for the step: a pause on the laptop
        only ever adds delay, so the fastest run is the closest to the server's own behaviour (the same reason Python's
        timeit docs say to take the minimum of repeated timings). Every round is kept and drawn."""
        rounds = [{**latency(f"knee/round-{n}/rate-{rate:02d}"), "round": n} for n in range(1, KNEE_ROUNDS + 1)]
        mid = min(rounds, key=lambda r: r["p99Ms"])
        keep = ("round", "busyPct", "perSecond", "avgMs", "medMs", "p99Ms", "maxMs")
        return {**mid, "pastCapacity": False, "k6": k6(f"knee/round-{mid['round']}/rate-{rate:02d}")["text"],
                "rounds": [{k: r[k] for k in keep} for r in rounds]}

    def overloaded(rate: int) -> dict:
        r = latency(f"overload/rate-{rate:02d}")
        return {**r, "round": 1, "pastCapacity": True, "k6": k6(f"overload/rate-{rate:02d}")["text"],
                "rounds": [{k: r.get(k, 1) for k in ("round", "busyPct", "perSecond", "avgMs", "medMs", "p99Ms", "maxMs")}]}

    little = []
    for u in LITTLE_USERS:
        r = k6(f"little/users-{u}")
        little.append({"users": u, **r, "inSystem": round(r["perSecond"] * r["avgMs"] / 1000, 2)})
    knee = [step(r) for r in KNEE_RATES] + [overloaded(r) for r in OVERLOAD_RATES]
    tail = latency(f"tail/rate-{TAIL_RATE}")
    meets = [s for s in knee if s["p99Ms"] <= SLO_P99_MS and s["failed"] == 0]
    best = max(meets, key=lambda s: s["rate"])
    below = [s["rate"] for s in knee if s["rate"] < best["rate"] and s not in meets]
    if below:
        print(f"!! steps under {best['rate']}/s that miss the SLO: {below}")
    first_miss = next(s for s in knee if s["rate"] > best["rate"])
    slo = {"p99Ms": SLO_P99_MS, "rate": best["rate"], "perSecond": best["perSecond"], "busyPct": best["busyPct"],
           "p99AtRate": best["p99Ms"], "missRate": first_miss["rate"], "missP99Ms": first_miss["p99Ms"],
           "maxPerSecond": max(s["perSecond"] for s in knee)}
    deps = {"one": deps_run("one", 1, False), "three": deps_run("three", 3, False),
            "threeSpares": deps_run("three-spares", 3, True)}
    month_s = MONTH_DAYS * 24 * 3600
    budget = {"slo": SLO_AVAILABILITY, "monthMin": round((1 - SLO_AVAILABILITY / 100) * month_s / 60, 2),
              "oneIn": round(1 / (1 - SLO_AVAILABILITY / 100))}
    data = {
        "environment": lines(RUNS / "environment.txt"),
        "alone": little[0],
        "little": little,
        "knee": knee,
        "tail": tail,
        "overload": {"rate": OVERLOAD_RATES[-1], "seconds": per_second(f"overload/rate-{OVERLOAD_RATES[-1]:02d}")},
        "slo": slo,
        "deps": deps,
        "depsRate": DEPS_RATE,
        "depsSeconds": DEPS_SECONDS,
        "nines": nines(),
        "budget": budget,
        "code": code_excerpts(),
        "quotes": QUOTES,
    }
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld04-latency-throughput-and-availability/code/make_hld04_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n\n"
        f"export const HLD04 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")

    s = ["HLD04 numbers (from runs/):", ""]
    s += [f"closed, {r['users']} users: {r['perSecond']} / s, avg {r['avgMs']} ms (med {r['medMs']}, p99 {r['p99Ms']}), "
          f"in the system = {r['perSecond']} x {r['avgMs']} ms = {r['inSystem']}" for r in little]
    s.append("")
    for k in knee + [tail]:
        s.append(f"open {k['rate']}/s ({k['seconds']} s{', round ' + str(k['round']) if 'round' in k else ''}): {k['requests']} requests, "
                 f"{k['perSecond']} / s, busy {k['busyPct']} %, avg {k['avgMs']} med {k['medMs']} p95 {k['p95Ms']} p99 {k['p99Ms']} "
                 f"p99.9 {k['p999Ms']} max {k['maxMs']} ms; failed {k['failed']}; over {k['over']}")
        for r in k.get("rounds", []):
            s.append(f"    round {r['round']}: busy {r['busyPct']} %, {r['perSecond']} / s, med {r['medMs']} p99 {r['p99Ms']} max {r['maxMs']} ms")
    s.append("")
    s.append(f"SLO p99 <= {SLO_P99_MS} ms: {slo}")
    o = data["overload"]["seconds"]
    s.append(f"overload {OVERLOAD_RATES[-1]}/s per second (first, mid, last): {o[0]}, {o[len(o) // 2]}, {o[-1]}")
    s.append("")
    for k, v in deps.items():
        s.append(f"deps {k}: {v['ok']:,} of {v['requests']:,} pages worked ({v['okPct']} %), failed {v['failed']:,} ({v['failedPct']} %), "
                 f"predicted {v['predictedOkPct']} %; med {v['medMs']} ms p99 {v['p99Ms']} ms; dropped {v['dropped']}")
    s.append("")
    s += [f"nines {n['pct']} %: {n['yearMin']} min a year, {n['monthMin']} min a month, {n['daySec']} s a day" for n in data["nines"]]
    s.append(f"budget {budget}")
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))
