"""Turns HLD11's saved runs into the video's data file, so no scene retypes a number.

    python make_hld11_data.py
writes remotion/src/episodes/hld11/hld11Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import csv
import json
import math
import statistics
import sys
from pathlib import Path

import os

HERE = Path(__file__).resolve().parent
RUNS = Path(os.environ.get("HLD11_RUNS", HERE / "runs"))          # HLD11_RUNS / HLD11_TS: a test copy
TS = Path(os.environ.get("HLD11_TS", HERE.parents[3] / "remotion" / "src" / "episodes" / "hld11" / "hld11Data.ts"))
sys.path.insert(0, str(HERE))
from run_experiments import (BURST_RATE, BURST_SECONDS, CASCADE_MODES, CASCADE_SECONDS, DEPLOY_MODES,  # noqa: E402
                             DEPLOY_SECONDS, DISCOVERY_AT, DISCOVERY_MODES, DISCOVERY_RATE, DISCOVERY_SECONDS,
                             HOP_CALLS, HOP_MODES, HOP_RATE, PAGE_MODES, PAGE_RATE, PAGE_SECONDS, ROUNDS, SLOW_FROM,
                             SLOW_S, SLOW_UNTIL, TRAFFIC)

ROUNDS = int(os.environ.get("HLD11_ROUNDS", ROUNDS))

ENDPOINTS = ("rooms", "book", "receipt", "notifications")     # traffic.js's scenarios
SLOW_MS = 1000           # an answer slower than this is drawn amber ("slow"), a failure rose
K6_TIMEOUT_S = 3         # traffic.js: people give up after 3 s


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def pct(sorted_values: list, p: float) -> float:
    """The p-th percentile by nearest rank."""
    k = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[k - 1]


def k6(name: str) -> dict:
    """k6's own summary of a run (the numbers it printed)."""
    m = load(f"{name}.json")["metrics"]
    d = m["http_req_duration"]
    return {"requests": m["http_reqs"]["count"], "failed": m["http_req_failed"]["passes"],
            "avgMs": round(d["avg"], 2), "medMs": round(d["med"], 2), "p95Ms": round(d["p(95)"], 2),
            "p99Ms": round(d["p(99)"], 2), "maxMs": round(d["max"], 2)}


def requests(name: str) -> list[dict]:
    with open(RUNS / f"{name}-requests.csv", newline="", encoding="utf-8") as f:
        return [{"t": float(r["start_unix"]), "ms": float(r["ms"]), "status": int(r["status"]),
                 "endpoint": r["scenario"], "tags": r["tags"]} for r in csv.DictReader(f)]


def ok(r: dict) -> bool:
    return 200 <= r["status"] < 300


# ---------------------------------------------------------------- one call: in-process vs over the network
def hops() -> dict:
    out = {"calls": HOP_CALLS, "rate": HOP_RATE, "rounds": ROUNDS, "modes": {}}
    for mode in HOP_MODES:
        runs = []
        for n in range(1, ROUNDS + 1):
            ns = sorted(load(f"hops/round-{n}/{mode}.json")["ns"])
            runs.append({"round": n, "medUs": round(pct(ns, 50) / 1000, 2), "p99Us": round(pct(ns, 99) / 1000, 2),
                         "maxUs": round(ns[-1] / 1000, 1), "calls": len(ns)})
        best = min(runs, key=lambda r: r["p99Us"])   # the fastest round by p99: a pause only ever adds delay
        out["modes"][mode.replace("-a", "A")] = {**best, "every": runs}
    m = out["modes"]
    out["answer"] = load(f"hops/round-1/direct.json")["answer"]
    out["computed"] = {
        "directTimesInproc": round(m["direct"]["medUs"] / m["inproc"]["medUs"]),
        "gatewayAuthTimesInproc": round(m["gatewayAuth"]["medUs"] / m["inproc"]["medUs"]),
        "addedByHopMs": round((m["direct"]["medUs"] - m["inproc"]["medUs"]) / 1000, 3),
        "addedByGatewayMs": round((m["gateway"]["medUs"] - m["direct"]["medUs"]) / 1000, 3),
        "addedByAuthMs": round((m["gatewayAuth"]["medUs"] - m["gateway"]["medUs"]) / 1000, 3),
    }
    return out


# ---------------------------------------------------------------- a page from three owners
def page_run(name: str) -> dict:
    """One page run from its per-request file, the page requests only. k6's own totals (`k6()`) also count the
    logins setup() makes before the test (600 requests = 400 pages + 200 logins), so they are not used here."""
    rs = [r for r in requests(name) if r["endpoint"] == "page"]
    ms = sorted(r["ms"] for r in rs)
    return {"requests": len(rs), "failed": sum(not ok(r) for r in rs), "medMs": round(pct(ms, 50), 2),
            "p99Ms": round(pct(ms, 99), 2), "maxMs": round(ms[-1], 2)}


def page() -> dict:
    out = {"rate": PAGE_RATE, "seconds": PAGE_SECONDS, "rounds": ROUNDS, "modes": {}}
    for mode in PAGE_MODES:
        runs = [{"round": n, **page_run(f"page/round-{n}/{mode}")} for n in range(1, ROUNDS + 1)]
        best = min(runs, key=lambda r: r["p99Ms"])
        keep = ("round", "medMs", "p99Ms", "maxMs", "failed")
        out["modes"][mode] = {**best, "every": [{k: r[k] for k in keep} for r in runs]}
    m = out["modes"]
    out["computed"] = {"seqMinusMonolithMs": round(m["seq"]["medMs"] - m["monolith"]["medMs"], 2),
                       "parMinusMonolithMs": round(m["par"]["medMs"] - m["monolith"]["medMs"], 2),
                       "seqMinusParMs": round(m["seq"]["medMs"] - m["par"]["medMs"], 2)}
    return out


# ---------------------------------------------------------------- the gateway's front door
def door() -> dict:
    def rooms_answered(stats: dict) -> int:
        return sum(v for k, v in stats["counts"].items() if k.startswith("GET /rooms "))

    kinds = {}
    for r in requests("door/auth"):
        kind = dict(t.split("=", 1) for t in r["tags"].split("&") if "=" in t).get("kind", "?")
        kinds.setdefault(kind, {}).setdefault(str(r["status"]), 0)
        kinds[kind][str(r["status"])] += 1
    c = load("door/auth-counts.json")
    burst = requests("door/burst")
    t0 = burst[0]["t"]
    b = load("door/burst-counts.json")
    return {"auth": {"perKind": sum(kinds["valid"].values()), "kinds": kinds,
                     "serviceSaw": rooms_answered(c["after"]) - rooms_answered(c["before"]),
                     "authChecks": {k.split()[-1]: v for k, v in c["auth"]["counts"].items() if k.startswith("GET /check")}},
            "burst": {"rate": BURST_RATE, "seconds": BURST_SECONDS, "sent": len(burst),
                      "accepted": sum(1 for r in burst if ok(r)), "rejected": sum(1 for r in burst if r["status"] == 429),
                      "other": sum(1 for r in burst if not ok(r) and r["status"] != 429),
                      "serviceSaw": rooms_answered(b["after"]) - rooms_answered(b["before"]),
                      "dots": [[round(r["t"] - t0, 3), r["status"]] for r in burst]}}


# ---------------------------------------------------------------- traffic runs: deploys and the cascade
def lanes(reqs: list[dict], t0: float, seconds: int) -> dict:
    """Per endpoint, per second from t0: [ok, slow (ok but over SLOW_MS), failed]."""
    out = {}
    for e in ENDPOINTS:
        rows = [[0, 0, 0] for _ in range(seconds)]
        for r in reqs:
            i = math.floor(r["t"] - t0)
            if r["endpoint"] == e and 0 <= i < seconds:
                rows[i][2 if not ok(r) else 1 if r["ms"] > SLOW_MS else 0] += 1
        out[e] = rows
    return out


def traffic_round(name: str, seconds: int) -> dict:
    """One traffic run: every request (k6), the lifecycle log, the services' counters, what the database holds."""
    reqs = requests(name)
    c = load(f"{name}-counts.json")
    t0 = math.floor(reqs[0]["t"])                     # the run's second 0
    life = [{**e, "t": round(e["t"] - t0, 3)} for e in c["lifecycle"]]
    per = {}
    for e in ENDPOINTS:
        rs = [r for r in reqs if r["endpoint"] == e]
        bad = [r for r in rs if not ok(r)]
        ms = sorted(r["ms"] for r in rs)
        per[e] = {"requests": len(rs), "failed": len(bad), "slow": sum(1 for r in rs if ok(r) and r["ms"] > SLOW_MS),
                  "statuses": {str(s): sum(1 for r in rs if r["status"] == s) for s in sorted({r["status"] for r in rs})},
                  "medMs": round(pct(ms, 50), 2), "p99Ms": round(pct(ms, 99), 2), "maxMs": round(ms[-1], 2),
                  "firstFailS": round(bad[0]["t"] - t0, 3) if bad else None,
                  "lastFailEndS": round(max(r["t"] + r["ms"] / 1000 for r in bad) - t0, 3) if bad else None}
    made = {m["status"]: {"count": m["count"], "charged": m["charged"]} for m in c["bookingsMade"]}
    return {"t0": t0, "lifecycle": [e for e in life if e["event"] != "sample"],
            "samples": [e for e in life if e["event"] == "sample"], "endpoints": per,
            "lanes": lanes(reqs, t0, seconds), "made": made,
            # bookings' own counters (its container is new for every cascade run; the others' counters add up across runs)
            "bookingsCounts": {k.replace("(?P<bid>\\d+)", "<id>"): v for k, v in c["stats"].get("bookings", {}).get("counts", {}).items()},
            "seen201": per["book"]["statuses"].get("201", 0), "seen202": per["book"]["statuses"].get("202", 0)}


def median_round(runs: list[dict], key) -> dict:
    """The round drawn on screen: the median by `key` (with three rounds, the middle one)."""
    return sorted(runs, key=key)[len(runs) // 2]


def deploy() -> dict:
    out = {"seconds": DEPLOY_SECONDS, "rates": {e: TRAFFIC[k] for e, k in zip(ENDPOINTS, TRAFFIC)},
           "clientTimeoutS": K6_TIMEOUT_S, "rounds": ROUNDS, "modes": {}}
    for mode, (_, service) in DEPLOY_MODES.items():
        runs = []
        for n in range(1, ROUNDS + 1):
            r = traffic_round(f"deploy/round-{n}/{mode}", DEPLOY_SECONDS)
            stop = next(e["t"] for e in r["lifecycle"] if e["host"] == service and e["event"] == "stopping")
            up = next(e["t"] for e in r["lifecycle"] if e["host"] == service and e["event"] == "listening" and e["t"] > stop)
            fails = [p for p in r["endpoints"].values() if p["failed"]]
            r.update({"round": n, "stoppingAtS": stop, "listeningAtS": up, "downMs": round((up - stop) * 1000),
                      "failed": sum(p["failed"] for p in r["endpoints"].values()),
                      "firstFailS": min((p["firstFailS"] for p in fails), default=None),
                      "lastFailEndS": max((p["lastFailEndS"] for p in fails), default=None)})
            r["failWindowMs"] = round((r["lastFailEndS"] - r["firstFailS"]) * 1000) if fails else 0
            runs.append(r)
        mid = median_round(runs, lambda r: r["failed"])
        out["modes"][mode] = {
            "service": service, "shown": mid["round"],
            **{k: mid[k] for k in ("endpoints", "lanes", "lifecycle", "stoppingAtS", "listeningAtS", "downMs",
                                   "failed", "firstFailS", "lastFailEndS", "failWindowMs", "made")},
            "every": [{"round": r["round"], "downMs": r["downMs"], "failed": r["failed"], "failWindowMs": r["failWindowMs"],
                       "failedBy": {e: p["failed"] for e, p in r["endpoints"].items()}} for r in runs],
            "endpointsFailedEveryRound": sorted({e for r in runs for e, p in r["endpoints"].items() if p["failed"]}),
            "endpointsNeverFailed": [e for e in ENDPOINTS if all(r["endpoints"][e]["failed"] == 0 for r in runs)],
            "failedTotal": sum(r["failed"] for r in runs)}
    m = out["modes"]
    out["computed"] = {"monolithTimesPaymentsFailed": round(m["monolith"]["failed"] / max(1, m["payments"]["failed"]), 1)}
    return out


def m_workers() -> int:
    """Worker threads per service, as the running services reported them."""
    return int(next(l for l in text(RUNS / "env" / "environment.txt").splitlines()
                    if l.startswith("workers per service")).split()[-1])


def pool(samples: list[dict]) -> list[list]:
    """bookings' worker pool, twice a second: [t, busy, waiting, onPayments]."""
    return [[e["t"], e["busy"], e["waiting"], e.get("onPayments", 0)] for e in samples if e["host"] == "bookings"]


def cascade() -> dict:
    out = {"seconds": CASCADE_SECONDS, "rates": {e: TRAFFIC[k] for e, k in zip(ENDPOINTS, TRAFFIC)},
           "slowFromS": SLOW_FROM, "slowUntilS": SLOW_UNTIL, "slowS": SLOW_S,
           "timeoutS": float(CASCADE_MODES["timeout"]["PAYMENTS_TIMEOUT"]), "clientTimeoutS": K6_TIMEOUT_S,
           "slowMs": SLOW_MS, "rounds": ROUNDS, "modes": {}}
    for mode in CASCADE_MODES:
        runs = []
        for n in range(1, ROUNDS + 1):
            r = traffic_round(f"cascade/round-{n}/{mode}", CASCADE_SECONDS)
            slow = [e["t"] for e in r["lifecycle"] if e["event"] == "slow"]
            p = pool(r["samples"])
            confirmed = r["made"].get("confirmed", {"count": 0, "charged": 0})
            pending = r["made"].get("payment_pending", {"count": 0, "charged": 0})
            stuck = next((x[0] for x in p if x[0] >= slow[0] and x[3] >= m_workers()), None)
            r.update({"round": n, "slowOnS": slow[0], "slowOffS": slow[-1], "pool": p,
                      "allStuckAfterS": round(stuck - slow[0], 2) if stuck is not None else None,
                      "maxBusy": max((x[1] for x in p), default=0), "maxWaiting": max((x[2] for x in p), default=0),
                      "maxOnPayments": max((x[3] for x in p), default=0),
                      "failed": sum(q["failed"] for q in r["endpoints"].values()),
                      "confirmed": confirmed["count"], "confirmedCharged": confirmed["charged"],
                      "pending": pending["count"], "pendingCharged": pending["charged"],
                      # bookings that were confirmed (and charged) although the person had given up waiting: computed
                      "gaveUpButBooked": confirmed["count"] - r["seen201"]})
            runs.append(r)
        mid = median_round(runs, lambda r: (r["endpoints"]["rooms"]["failed"], r["failed"]))
        out["modes"][mode] = {
            "shown": mid["round"],
            **{k: mid[k] for k in ("endpoints", "lanes", "slowOnS", "slowOffS", "pool", "allStuckAfterS", "maxBusy", "maxWaiting",
                                   "maxOnPayments", "failed", "made", "confirmed", "confirmedCharged", "pending",
                                   "pendingCharged", "gaveUpButBooked", "seen201", "seen202", "bookingsCounts")},
            "every": [{"round": r["round"], "failed": r["failed"],
                       "failedBy": {e: q["failed"] for e, q in r["endpoints"].items()},
                       "p99By": {e: q["p99Ms"] for e, q in r["endpoints"].items()},
                       "maxWaiting": r["maxWaiting"], "allStuckAfterS": r["allStuckAfterS"], "pending": r["pending"],
                       "pendingCharged": r["pendingCharged"],
                       "gaveUpButBooked": r["gaveUpButBooked"]} for r in runs]}
    return out


# ---------------------------------------------------------------- service discovery
def timeline(d: dict, step: float = 0.25) -> dict:
    """Calls per copy per `step` seconds ([ok, failed]) from the first call; the registry's changes on that clock."""
    t0 = d["startedAt"]
    n = math.ceil(d["seconds"] / step)
    rows = {c: [[0, 0] for _ in range(n)] for c in sorted({c[1] for c in d["calls"]})}
    for t, copy, good, ms in d["calls"]:
        i = math.floor((t - t0) / step)
        if 0 <= i < n:
            rows[copy][i][0 if good else 1] += 1
    return {"stepS": step, "killS": round(d["killedAt"] - t0, 3), "copies": rows,
            "events": [[round(t - t0, 3), kind, name] for t, kind, name in d["events"] if kind != "LIST"]}


def discovery() -> dict:
    out = {"rate": DISCOVERY_RATE, "seconds": DISCOVERY_SECONDS, "at": DISCOVERY_AT, "rounds": ROUNDS,
           "clientTimeoutS": 1, "modes": {}}
    for mode, (how, ttl) in DISCOVERY_MODES.items():
        runs = []
        for n in range(1, ROUNDS + 1):
            d = load(f"discovery/round-{n}/{mode}.json")
            k = d["killedAt"]
            gone = next((e[0] for e in d["events"] if e[1] == "DELETE" and e[2] == d["victim"]), None)
            failed = [c for c in d["calls"] if not c[2]]
            runs.append({"round": n, "removedAfterMs": round((gone - k) * 1000) if gone is not None else None,
                         "failedCalls": len(failed), "calls": len(d["calls"]),
                         "lastFailAfterMs": round((failed[-1][0] - k) * 1000) if failed else None,
                         "failedMaxMs": max((c[3] for c in failed), default=None), "timeline": timeline(d)})
        mid = median_round(runs, lambda r: r["failedCalls"])
        out["modes"][mode] = {"how": how, "leaseTtl": ttl, "shown": mid["round"], "timeline": mid["timeline"],
                              **{k: mid[k] for k in ("removedAfterMs", "failedCalls", "calls", "lastFailAfterMs",
                                                     "failedMaxMs")},
                              "every": [{k: r[k] for k in ("round", "removedAfterMs", "failedCalls", "calls",
                                                           "lastFailAfterMs")} for r in runs]}
    return out


# ---------------------------------------------------------------- environment, code and quotes
def environment() -> dict:
    lines = text(RUNS / "env" / "environment.txt").splitlines()
    get = lambda prefix: next(l for l in lines if l.startswith(prefix))
    pkg = lambda name: next(l.split("==")[1] for l in lines if l.lower().startswith(name.lower() + "=="))
    return {"laptop": "Intel Core i7-13700HX", "docker": get("Docker engine").split()[-1],
            "vm": get("Docker VM"), "python": get("Python").split()[1], "postgres": get("postgres").split()[-1],
            "nginx": get("nginx version").split("/")[-1], "k6": next(l for l in lines if l.startswith("k6 v")).split()[1],
            "etcd": get("etcd Version").split(";")[0].split()[-1], "psycopg": pkg("psycopg"),
            "workers": int(get("workers per service").split()[-1]), "rows": get("rows: ").removeprefix("rows: "),
            # people in the traffic runs: k6 logs in this many (load/common.js)
            "users": int(next(l for l in (HERE / "load" / "common.js").read_text(encoding="utf-8").splitlines()
                              if l.startswith("export const USERS")).split("=")[1].strip(" ;")),
            "serviceCpus": 1, "serviceMemoryMb": 256}


def boundary() -> dict:
    b = load("env/boundary.json")
    rows = lambda r: r["stdout"].strip().splitlines()
    return {"denied": {"role": b[0]["role"], "sql": b[0]["sql"], "exit": b[0]["exit"],
                       "error": next(l for l in b[0]["stderr"].splitlines() if l.startswith("ERROR"))},
            "own": {"role": b[1]["role"], "sql": b[1]["sql"], "count": int(rows(b[1])[2].strip())},
            "monolith": {"role": b[2]["role"], "sql": b[2]["sql"], "count": int(rows(b[2])[2].strip())}}


def functions(path: Path, *names: str) -> dict:
    """The real lines of these functions, methods (Class.method) or constants, by name, for the code cards."""
    src = text(path)
    lines = src.split("\n")
    found = {}

    def visit(body, prefix=""):
        for node in body:
            name = getattr(node, "name", None) or (node.targets[0].id if isinstance(node, ast.Assign) else None)
            if name and prefix + name in names:
                found[prefix + name] = lines[node.lineno - 1 - len(getattr(node, "decorator_list", [])):node.end_lineno]
            if isinstance(node, ast.ClassDef):
                visit(node.body, node.name + ".")
    visit(ast.parse(src).body)
    missing = set(names) - set(found)
    assert not missing, f"{path.name}: {missing}"
    return {k: found[k] for k in names}


def lines_with(path: Path, *needles: str) -> list:
    """Real lines of a file, found by their text (config files, SQL)."""
    lines = text(path).split("\n")
    return [next(l for l in lines if n in l) for n in needles]


def code() -> dict:
    app = HERE / "app"
    gw = HERE / "gateway"
    service = text(app / "service.py").split("\n")
    wire_at = next(i for i, l in enumerate(service) if "bookings.wire(PaymentsClient" in l)
    return {
        "monolithWire": lines_with(app / "monolith.py", "bookings.wire(payments, notifications)"),
        "serviceWire": service[wire_at:wire_at + 3],
        **{f"bookings.{k}": v for k, v in functions(app / "bookings.py", "book", "page").items()},
        **{f"payments.{k}": v for k, v in functions(app / "payments.py", "quote", "charge").items()},
        **functions(app / "clients.py", "PaymentsClient.charge", "PaymentsClient.quote"),
        **{f"registry.{k}": v for k, v in functions(app / "registry.py", "Registration.join", "Registration.keep_alive",
                                                    "Registration.leave", "members").items()},
        "nginxAuth": lines_with(gw / "nginx.conf", "auth_request /_auth;", "auth_request_set", "proxy_pass http://auth/check;"),
        "nginxLimit": lines_with(gw / "nginx.conf", "limit_req_zone", "limit_req zone=", "limit_req_status"),
        "nginxRoute": lines_with(gw / "routes-services.conf", "~^/api/(rooms|bookings)", "~^/api/payments",
                                 "~^/api/notifications") + lines_with(gw / "nginx.conf", "proxy_pass http://$backend;"),
        "nginxDiscovery": lines_with(gw / "nginx.conf", "resolver 127.0.0.11") +
                          lines_with(gw / "routes-services.conf", "server payments:8000 resolve;"),
        "sqlOwners": lines_with(HERE / "db" / "init.sql", "GRANT USAGE ON SCHEMA payments TO payments_svc;",
                                "CREATE ROLE monolith"),
        "composeTimeout": lines_with(HERE / "compose.yaml", "PAYMENTS_TIMEOUT: ${PAYMENTS_TIMEOUT:-}"),
    }


def gateway_settings() -> dict:
    conf = text(HERE / "gateway" / "nginx.conf")
    import re
    rate = int(re.search(r"rate=(\d+)r/s", conf).group(1))
    burst = int(re.search(r"burst=(\d+)", conf).group(1))
    status = int(re.search(r"limit_req_status (\d+);", conf).group(1))
    connect = re.search(r"proxy_connect_timeout (\d+)s;", conf).group(1)
    valid = re.search(r"resolver 127\.0\.0\.11 valid=(\d+)s", conf).group(1)
    return {"limitPerSecond": rate, "burst": burst, "limitStatus": status, "connectTimeoutS": int(connect),
            "dnsValidS": int(valid)}


QUOTES = {
    "fowlerLewis": {"source": "James Lewis and Martin Fowler, \"Microservices\", martinfowler.com, 25 March 2014",
                    "url": "https://martinfowler.com/articles/microservices.html", "year": 2014,
                    "definition": "an approach to developing a single application as a suite of small services, each running in its own process",
                    "deploy": "independently deployable by fully automated deployment machinery",
                    "capability": "splitting up into services organized around business capability",
                    "data": "Microservices prefer letting each service manage its own database"},
    "monolithFirst": {"source": "Martin Fowler, \"MonolithFirst\", martinfowler.com, 3 June 2015",
                      "url": "https://martinfowler.com/bliki/MonolithFirst.html", "year": 2015,
                      "stories": "Almost all the successful microservice stories have started with a monolith that got too big and was broken up"},
    "conway": {"source": "Melvin E. Conway, \"How Do Committees Invent?\", Datamation, April 1968",
               "url": "http://www.melconway.com/Home/Committees_Paper.html", "year": 1968,
               "law": "organizations which design systems … are constrained to produce designs which are copies of the communication structures of these organizations"},
    "vogels": {"source": "Werner Vogels, \"Modern applications at AWS\", All Things Distributed, 28 August 2019",
               "url": "https://www.allthingsdistributed.com/2019/08/modern-applications-at-aws.html", "year": 1998,
               "release": "Back in 1998, every Amazon development team worked on the same application, and every release of that application had to be coordinated across every team.",
               "independent": "we stopped using a single release pipeline and began enabling each team to release independently."},
    "segment": {"source": "Alexandra Noonan, \"Goodbye Microservices\", Segment engineering blog, 10 July 2018",
                "url": "https://www.twilio.com/en-us/blog/developers/best-practices/goodbye-microservices", "year": 2018,
                "services": 140,
                "sharedLibs": "Testing and deploying changes to these shared libraries impacted all of our destinations.",
                "consolidate": "The first item on the list was to consolidate the now over 140 services into a single service."},
    "authRequest": {"source": "nginx docs, ngx_http_auth_request_module",
                    "url": "https://nginx.org/en/docs/http/ngx_http_auth_request_module.html",
                    "rule": "If the subrequest returns a 2xx response code, the access is allowed. If it returns 401 or 403, the access is denied with the corresponding error code."},
    "resolve": {"source": "nginx docs, ngx_http_upstream_module (server … resolve)",
                "url": "https://nginx.org/en/docs/http/ngx_http_upstream_module.html#resolve",
                "rule": "monitors changes of the IP addresses that correspond to a domain name of the server, and automatically modifies the upstream configuration without the need of restarting nginx"},
    "dockerDns": {"source": "Docker docs, Networking overview", "url": "https://docs.docker.com/engine/network/",
                  "rule": "Containers that attach to a custom network use Docker's embedded DNS server."},
    "etcdLease": {"source": "etcd v3.6 docs, etcd API (Lease API)", "url": "https://etcd.io/docs/v3.6/learning/api/",
                  "liveness": "Leases are a mechanism for detecting client liveness.",
                  "expire": "A lease expires if the etcd cluster does not receive a keepAlive within a given TTL period.",
                  "delete": "When a lease expires or is revoked, all keys attached to that lease will be deleted."},
}

FIELDS = """HLD11's numbers, generated by series/07-system-design-hld/hld11-microservices-api-gateways-and-service-discovery/
code/make_hld11_data.py from code/runs/ (never edit by hand: re-run the generator). One laptop (Intel Core i7-13700HX,
Docker Desktop); every service 1 CPU and 8 worker threads. Timed runs: 3 rounds, interleaved; a timed panel shows the
fastest round by p99 (a laptop's pauses only ever add delay) and `every[]` holds all rounds. Traffic and discovery runs:
the round drawn is the median round by failures (`shown`); `every[]` holds all rounds' counts.

env          laptop, docker, vm, python, postgres, nginx, k6, etcd, psycopg (versions read from the running stack),
             workers (per service), rows (the seed), users (people in the traffic runs), serviceCpus, serviceMemoryMb
gateway      the gateway's settings read from nginx.conf: limitPerSecond, burst, limitStatus (429), connectTimeoutS,
             dnsValidS (how long a looked-up address is trusted)
boundary     who may read what (psql as each service's login): denied {role, sql, exit, error} = payments asking for
             bookings' table; own {role, sql, count} = payments' own table; monolith {role, sql, count}
hops         one call to payments.quote() (plain arithmetic), `calls` calls at `rate` a second after a warm-up, per
             mode: modes.inproc (a function call), direct (HTTP to the payments container), gateway (HTTP through the
             gateway, no checks), gatewayAuth (through the gateway's front door: the auth check, the limit, the route):
             medUs, p99Us, maxUs (microseconds), round, every[]; answer (what quote() returned, every call checked);
             computed.directTimesInproc, gatewayAuthTimesInproc (median ratios), addedByHopMs, addedByGatewayMs,
             addedByAuthMs (median differences)
page         a booking's page (the booking, its payment, its messages) at `rate` a second for `seconds` s, k6's
             per-request file, page requests only (not setup()'s logins), nearest-rank percentiles:
             modes.monolith (one process), seq (three services, one call after another), par (all at once):
             medMs, p99Ms, maxMs, failed, round, every[]; computed.seqMinusMonolithMs, parMinusMonolithMs, seqMinusParMs
door.auth    `perKind` requests for the room list with each kind of token (none, forged, expired, valid), each with a
             different token: kinds.<kind>.<status> = count (k6); serviceSaw = room lists the bookings service itself
             answered meanwhile (its own counter); authChecks.<status> = the auth service's answers (its own counter)
door.burst   one token sending `rate` a second for `seconds` s: sent, accepted, rejected (429), other, serviceSaw,
             dots[] = [t (s from the first request), status] per request
deploy       steady traffic (rates: rooms, book, receipt, notifications a second; people give up after clientTimeoutS)
             for `seconds` s with a deploy (a new container) about 12 s in; modes.monolith (the whole app) and
             modes.payments (payments alone): service, shown (round drawn), endpoints.<e> {requests, failed, slow,
             statuses, medMs, p99Ms, maxMs, firstFailS, lastFailEndS}, lanes.<e>[second] = [ok, slow, failed],
             lifecycle[] {t, host, event} (the run's clock), stoppingAtS, listeningAtS, downMs (old process stopping
             -> new one listening), failed, firstFailS, lastFailEndS, failWindowMs, made.<status> {count, charged}
             (bookings made during the run, psql), every[] {round, downMs, failed, failWindowMs, failedBy},
             endpointsFailedEveryRound / endpointsNeverFailed (over all rounds), failedTotal;
             computed.monolithTimesPaymentsFailed
cascade      the same traffic for `seconds` s; from slowFromS to slowUntilS every charge takes slowS s; bookings waits
             for payments forever (modes["no-timeout"]) or timeoutS s, then holds the room, payment pending
             (modes.timeout): shown, endpoints / lanes as deploy (slowMs = what counts as slow), slowOnS / slowOffS
             (the switch's real times), pool[] = [t, busy, waiting, onPayments] (bookings' 8 workers, twice a second:
             busy, requests waiting for a worker, workers waiting on payments), allStuckAfterS (from the switch to the
             first sample with every worker waiting on payments; null if that never happened), maxBusy, maxWaiting,
             maxOnPayments,
             failed, made, confirmed / confirmedCharged, pending / pendingCharged (held rooms that payments charged
             anyway: their quote got through in time but not their charge), seen201 / seen202 (what k6 got),
             gaveUpButBooked (computed: confirmed - seen201, people who gave up but were booked and charged),
             bookingsCounts (the bookings service's own answers, by route and status; GET /rooms includes the 5
             readiness checks made through the gateway just before the run), every[]
discovery    three payments copies registered in etcd; a caller (discovery.py) reads the list once, watches it, calls
             the copies round robin at `rate` a second for `seconds` s (timeout clientTimeoutS s, no retries); at `at`
             s payments-2 crashes (kill -9) or stops gracefully: modes["crash-ttl10" | "crash-ttl2" | "stop-ttl10"]:
             how, leaseTtl, shown, removedAfterMs (kill -> its key deleted), failedCalls, calls, lastFailAfterMs,
             failedMaxMs, timeline {stepS, killS, copies.<copy>[step] = [ok, failed], events[] = [t, kind, name]},
             every[]
code         real lines by name (monolithWire, serviceWire, bookings.book, bookings.page, payments.quote,
             payments.charge, PaymentsClient.charge, PaymentsClient.quote, registry.Registration.join / keep_alive /
             leave, registry.members, nginxAuth, nginxLimit, nginxRoute, nginxDiscovery, sqlOwners, composeTimeout)
quotes       verbatim, with sources (see sources.md)
"""


def main() -> None:
    data = {"env": environment(), "gateway": gateway_settings(), "boundary": boundary(), "hops": hops(),
            "page": page(), "door": door(), "deploy": deploy(), "cascade": cascade(), "discovery": discovery(),
            "code": code(), "quotes": QUOTES}
    TS.parent.mkdir(parents=True, exist_ok=True)
    header = "\n".join("// " + l if l else "//" for l in FIELDS.strip().split("\n"))
    TS.write_text(f"{header}\nexport const HLD11 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
                  encoding="utf-8", newline="\n")
    (HERE / "output_data_summary.txt").write_text(summary(data), encoding="utf-8", newline="\n") \
        if "HLD11_TS" not in os.environ else None
    print(summary(data))
    print(f"wrote {TS}")


def summary(d: dict) -> str:
    """The numbers the script says, in plain text."""
    h, p, dr, de, ca, di = d["hops"], d["page"], d["door"], d["deploy"], d["cascade"], d["discovery"]
    L = [f"HLD11 · numbers the script uses (from code/runs/, made by make_hld11_data.py). {d['env']['laptop']}, "
         f"Docker {d['env']['docker']}, nginx {d['env']['nginx']}, etcd {d['env']['etcd']}, Python {d['env']['python']}, "
         f"Postgres {d['env']['postgres']}, k6 {d['env']['k6']}; {d['env']['workers']} workers and 1 CPU per service.", ""]
    L.append(f"Boundary: {d['boundary']['denied']['role']} -> {d['boundary']['denied']['error']}; own table count "
             f"{d['boundary']['own']['count']}; monolith role count {d['boundary']['monolith']['count']}")
    L.append(f"Hops ({h['calls']} calls at {h['rate']}/s, fastest round by p99):")
    for m, v in h["modes"].items():
        L.append(f"  {m:12} median {v['medUs']:>8} us  p99 {v['p99Us']:>8} us  rounds (median) "
                 + ", ".join(str(r["medUs"]) for r in v["every"]))
    L.append(f"  computed: {h['computed']}")
    L.append(f"Page ({p['rate']}/s, {p['seconds']} s, fastest round by p99):")
    for m, v in p["modes"].items():
        L.append(f"  {m:9} median {v['medMs']} ms  p99 {v['p99Ms']} ms  failed {v['failed']}  rounds "
                 + ", ".join(f"{r['medMs']}/{r['p99Ms']}" for r in v["every"]))
    L.append(f"  computed: {p['computed']}")
    L.append(f"Door: auth kinds {dr['auth']['kinds']}; bookings answered {dr['auth']['serviceSaw']}; auth service "
             f"answered {dr['auth']['authChecks']}")
    b = dr["burst"]
    L.append(f"      burst {b['rate']}/s x {b['seconds']} s: sent {b['sent']}, accepted {b['accepted']}, rejected "
             f"{b['rejected']}, other {b['other']}, bookings answered {b['serviceSaw']}")
    for m, v in de["modes"].items():
        L.append(f"Deploy {m} (round {v['shown']} shown): down {v['downMs']} ms, failed {v['failed']} "
                 f"({ {e: x['failed'] for e, x in v['endpoints'].items()} }), failures over {v['failWindowMs']} ms; "
                 f"never failed: {v['endpointsNeverFailed']}; rounds {[r['failed'] for r in v['every']]}, "
                 f"total {v['failedTotal']}")
    L.append(f"  computed: {de['computed']}")
    for m, v in ca["modes"].items():
        L.append(f"Cascade {m} (round {v['shown']} shown): failed { {e: x['failed'] for e, x in v['endpoints'].items()} }; "
                 f"p99 { {e: x['p99Ms'] for e, x in v['endpoints'].items()} }; max busy {v['maxBusy']}, max waiting "
                 f"{v['maxWaiting']}, max on payments {v['maxOnPayments']}; confirmed {v['confirmed']} (charged "
                 f"{v['confirmedCharged']}), k6 saw 201 x {v['seen201']} 202 x {v['seen202']}, gave up but booked "
                 f"{v['gaveUpButBooked']}; pending {v['pending']} (charged {v['pendingCharged']})")
        L.append("  rounds: " + "; ".join(f"{r['failedBy']} waiting {r['maxWaiting']} pending {r['pending']}/"
                                           f"{r['pendingCharged']} gaveUp {r['gaveUpButBooked']}" for r in v["every"]))
    for m, v in di["modes"].items():
        L.append(f"Discovery {m} (round {v['shown']} shown): on the list {v['removedAfterMs']} ms after the kill, "
                 f"{v['failedCalls']} of {v['calls']} calls failed; rounds "
                 + ", ".join(f"{r['removedAfterMs']} ms/{r['failedCalls']}" for r in v["every"]))
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    main()
