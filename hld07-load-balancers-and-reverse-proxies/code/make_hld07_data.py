"""Turns HLD07's saved runs into the video's data file, so no scene retypes a number.

    python make_hld07_data.py
writes remotion/src/episodes/hld07/hld07Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder).
"""
import csv
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld07" / "hld07Data.ts"
COPIES = ("app-1", "app-2", "app-3")


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def lines(path: Path) -> list[str]:
    return text(path).rstrip("\n").split("\n")


def summary(name: str) -> dict:
    return json.loads(text(RUNS / f"{name}-summary.json"))


def seconds(name: str) -> list[dict]:
    with open(RUNS / f"{name}-seconds.csv", newline="", encoding="utf-8") as f:
        return [{k: (float(v) if "." in v else int(v)) for k, v in r.items()} for r in csv.DictReader(f)]


def k6text(name: str) -> dict:
    """k6's own summary lines, verbatim, for terminal cards."""
    out = lines(RUNS / f"{name}.txt")
    pick = lambda key: next((l.strip() for l in out if l.strip().startswith(key)), "")
    return {k: pick(k) for k in ("http_req_duration..", "http_reqs", "http_req_failed", "http_req_tls_handshaking",
                                 "dropped_iterations")}


def k6json(name: str) -> dict:
    return json.loads(text(RUNS / f"{name}.json"))["metrics"]


def round_names(part: str) -> list[str]:
    return sorted(p.name for p in (RUNS / part).iterdir() if p.is_dir() and p.name.startswith("round-"))


def run_row(s: dict) -> dict:
    """The fields every run shows: totals, and each copy's requests, share and times."""
    keep = ("requests", "perSecond", "failed", "medMs", "p99Ms", "maxMs")
    return {**{k: s[k] for k in keep}, **({"work": s["work"]} if "work" in s else {}),
            # other agents' Compose stacks that were up on the same laptop at the run's start or end (not ours)
            "otherStacks": [p for p in s.get("otherStacks", []) if p != "just-asset-store"],
            "copies": {c: {k: v[k] for k in ("requests", "sharePct", "medMs", "p99Ms", "maxMs")}
                       for c, v in s["copies"].items()}}


def by_rounds(part: str, name: str, key: str = "p99Ms", best=min, extra=()) -> dict:
    """One method or mode, measured once per round (rounds interleaved). It is shown by its fastest round by `key`
    (best=max for throughput): a pause on the laptop only ever adds delay, so the fastest of repeated runs is the
    closest to the system's own behaviour (the rule HLD04 used, after Python's timeit docs). Every round is kept."""
    rounds = []
    for r in round_names(part):
        if not (RUNS / part / r / f"{name}-summary.json").exists():
            continue
        s = summary(f"{part}/{r}/{name}")
        rounds.append({"round": int(r.split("-")[1]), **run_row(s), **{k: s[k] for k in extra}})
    shown = best(rounds, key=lambda x: x[key])
    rule = ("fastest" if best is min else "best") + f" round by {key}"
    return {**shown, "rule": rule, "rounds": rounds}


def middle_round(part: str, name: str, key) -> tuple[dict, list[dict]]:
    """Counts that depend on timing (which requests were in flight when the copy failed): three rounds, shown by
    the middle one (the median of the three by `key`), every round's counts kept beside it."""
    runs = [summary(f"{part}/{r}/{name}") | {"round": int(r.split("-")[1])} for r in round_names(part)]
    runs.sort(key=key)
    return runs[len(runs) // 2], sorted(runs, key=lambda x: x["round"])


def code_excerpts() -> dict:
    up = HERE / "lb" / "upstreams"
    return {
        **{name.replace("-", "_"): lines(up / f"{name}.conf") for name in (
            "round-robin", "least-conn", "random-two", "weighted", "hash-3", "hash-4", "consistent-3", "consistent-4",
            "failover", "failover-no-retry", "failover-retry-post")},
        "nginx": lines(HERE / "lb" / "nginx.conf"),
        "activeHealthCheck": lines(HERE / "lb" / "active-health-check.conf"),
        "app": lines(HERE / "app" / "app.py"),
        "machine": lines(HERE / "app" / "machine.sh"),
        "traffic": lines(HERE / "load" / "traffic.js"),
        "clients": lines(HERE / "load" / "clients.js"),
    }


# Quoted verbatim from the primary sources in ../sources.md (read 2026-12-15).
QUOTES = {
    "nginxNextUpstreamDefault": {"text": "proxy_next_upstream error timeout;",
                                 "source": "nginx docs, ngx_http_proxy_module, proxy_next_upstream (Default)"},
    "nginxRoundRobin": {"text": "By default, requests are distributed between the servers using a weighted round-robin balancing method.",
                        "source": "nginx docs, ngx_http_upstream_module"},
    "nginxLeastConn": {"text": "a request is passed to the server with the least number of active connections, taking into account weights of servers.",
                       "source": "nginx docs, ngx_http_upstream_module, least_conn"},
    "nginxRandomTwo": {"text": "The optional two parameter instructs nginx to randomly select two servers and then choose a server using the specified method.",
                       "source": "nginx docs, ngx_http_upstream_module, random"},
    "nginxHash": {"text": "Note that adding or removing a server from the group may result in remapping most of the keys to different servers.",
                  "source": "nginx docs, ngx_http_upstream_module, hash"},
    "nginxConsistent": {"text": "The method ensures that only a few keys will be remapped to different servers when a server is added to or removed from the group.",
                        "source": "nginx docs, ngx_http_upstream_module, hash … consistent"},
    "nginxMaxFails": {"text": "By default, the number of unsuccessful attempts is set to 1.",
                      "source": "nginx docs, ngx_http_upstream_module, server … max_fails"},
    "nginxFailTimeout": {"text": "By default, the parameter is set to 10 seconds.",
                         "source": "nginx docs, ngx_http_upstream_module, server … fail_timeout"},
    "nginxNonIdempotent": {"text": "normally, requests with a non-idempotent method (POST, LOCK, PATCH) are not passed to the next server if a request has been sent to an upstream server",
                           "source": "nginx docs, ngx_http_proxy_module, proxy_next_upstream"},
    "nginxReadTimeout": {"text": "Defines a timeout for reading a response from the proxied server.",
                         "default": "proxy_read_timeout 60s;", "source": "nginx docs, ngx_http_proxy_module"},
    "nginxHealthCheckPlus": {"text": "This module is available as part of our commercial subscription.",
                             "source": "nginx docs, ngx_http_upstream_hc_module (active health checks)"},
    "haproxyChecks": {"text": "periodically check the servers' status (known as health checks);",
                      "source": "HAProxy 3.2 Starter Guide, 3.2 How HAProxy works"},
    "envoyActive": {"text": "Active health checking can be configured on a per upstream cluster basis.",
                    "source": "Envoy docs, Health checking"},
    "awsHealthy": {"text": "The load balancer also monitors the health of its registered targets and ensures that it routes traffic only to healthy targets.",
                   "source": "AWS, Elastic Load Balancing User Guide, How Elastic Load Balancing works"},
    "awsNlb": {"text": "Routes each individual TCP connection to a single target for the life of the connection.",
               "source": "AWS, Elastic Load Balancing User Guide, Network Load Balancers routing"},
    "awsNodes": {"text": "When you enable an Availability Zone for your load balancer, Elastic Load Balancing creates a load balancer node in the Availability Zone.",
                 "source": "AWS, Elastic Load Balancing User Guide"},
    "awsDns": {"text": "The Amazon DNS servers return one or more IP addresses to the client. These are the IP addresses of the load balancer nodes for your load balancer.",
               "source": "AWS, Elastic Load Balancing User Guide, Request routing"},
    "awsTtl": {"text": "The DNS entry also specifies the time-to-live (TTL) of 60 seconds.",
               "source": "AWS, Elastic Load Balancing User Guide, Request routing"},
    "vrrp": {"text": "The Virtual Router Redundancy Protocol (VRRP) is designed to eliminate the single point of failure inherent in the static default-routed environment.",
             "source": "RFC 5798 (VRRP version 3), March 2010, §1.2"},
    "maglev": {"text": "Maglev is Google's network load balancer.",
               "more": ["It is a large distributed software system that runs on commodity Linux servers.",
                        "Maglev has been serving Google's traffic since 2008."],
               "source": "Eisenbud et al., Maglev: A Fast and Reliable Software Network Load Balancer, NSDI 2016"},
    "karger": {"text": "Our caching protocols are based on a special kind of hashing that we call consistent hashing.",
               "more": ["When the range of the hash function (p in the example) changed, almost every item would be hashed to a new location."],
               "source": "Karger, Lehman, Leighton, Levine, Lewin, Panigrahy, Consistent Hashing and Random Trees, STOC 1997"},
    "akamai": {"text": "on August 20, 1998, Dr. Leighton and Mr. Lewin incorporated Akamai",
               "source": "Akamai, Company history (akamai.com)"},
    "twoChoices": {"text": "Having d=2 choices leads to exponential improvements in the expected time a customer spends in the system over d=1",
                   "source": "Mitzenmacher, The Power of Two Choices in Randomized Load Balancing, IEEE TPDS 12(10), 2001"},
}


def environment() -> dict:
    env = lines(RUNS / "env" / "environment.txt")
    work = next(l for l in env if l.startswith("one request's work"))
    return {
        "lines": env,
        # the time one request's work takes on one copy (median of 50, in the container): "about 8 ms"
        "workMs": float(re.search(r"median ([\d.]+) ms", work).group(1)),
        "activeHealthCheckTest": lines(RUNS / "env" / "active-health-check-test.txt"),
        # the load balancer's certificate, read from compose.yaml (certs: openssl req -x509 -newkey rsa:2048 -days 30)
        "tls": {"key": "RSA", "bits": int(re.search(r"-newkey rsa:(\d+)", text(HERE / "compose.yaml")).group(1)),
                "selfSigned": " req -x509 " in text(HERE / "compose.yaml"),
                "days": int(re.search(r"-x509 .*?-days (\d+)", text(HERE / "compose.yaml")).group(1))},
        # one real answer each way in (env/answers.txt): url, status line, body
        "answers": {key: dict(zip(("url", "status", "body"), block.split("\n")))
                    for key, block in zip(("http", "https", "l4"),
                                          text(RUNS / "env" / "answers.txt").strip().split("\n\n"))},
    }


def layers() -> dict:
    """How the request reaches a copy (the copies do no work): straight, L4, L7, TLS reused, TLS new."""
    extra = ("newConnections", "connMedMs", "tlsMedMs", "totalMedMs", "reusedMedMs")
    out = {m: by_rounds("layers", m, key="totalMedMs", extra=extra)
           for m in ("direct", "l4", "l7", "l7-tls", "l7-tls-new")}
    out = {"direct": out["direct"], "l4": out["l4"], "l7": out["l7"], "tls": out["l7-tls"], "tlsNew": out["l7-tls-new"]}
    # computed: what the hop through nginx added to the median (each mode's fastest round)
    out["addedL7Ms"] = round(out["l7"]["totalMedMs"] - out["direct"]["totalMedMs"], 2)
    out["addedL4Ms"] = round(out["l4"]["totalMedMs"] - out["direct"]["totalMedMs"], 2)
    out["tlsNewVsReused"] = round(out["tlsNew"]["totalMedMs"] / out["tls"]["reusedMedMs"], 1)
    # the copies' work in these runs, read from run_experiments.py (layers(): fresh(COPIES, WORK=0))
    body = text(HERE / "run_experiments.py").split("def layers()", 1)[1]
    out["work"] = int(re.search(r"fresh\(COPIES, WORK=(\d+)\)", body).group(1))
    return out


def slow() -> dict:
    out = {"equal": by_rounds("slow", "equal-round-robin")}
    for m, key in (("round-robin", "roundRobin"), ("least-conn", "leastConn"), ("random-two", "randomTwo")):
        out[key] = by_rounds("slow", m)
    s = summary("slow/round-1/round-robin")
    out["rate"], out["seconds"] = s["rate"], s["seconds"]
    out["slowCopy"], out["slowFactor"] = "app-3", 4
    return out


def weights() -> dict:
    out = {"fastCopy": "app-1", "fastFactor": 2}
    for m, key in (("round-robin", "roundRobin"), ("weighted", "weighted"), ("least-conn", "leastConn")):
        out[key] = {"flatOut": by_rounds("weights", f"{m}-flat-out", key="perSecond", best=max),
                    "open": by_rounds("weights", m)}
    s = summary("weights/round-1/round-robin")
    out["rate"], out["seconds"] = s["rate"], s["seconds"]
    out["flatOutUsers"] = summary("weights/round-1/round-robin-flat-out")["users"]
    return out


def hashing() -> dict:
    with open(RUNS / "hash" / "users.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    configs = [c for c in rows[0] if c != "user"]
    users = {c: "".join(r[c][-1] for r in rows) for c in configs}   # copy number per user, in user order
    share = {c: {f"app-{k}": users[c].count(str(k)) for k in sorted(set(users[c]))} for c in configs}

    def moved(a: str, b: str) -> dict:
        n = sum(1 for x, y in zip(users[a], users[b]) if x != y)
        return {"from": a, "to": b, "users": n, "pct": round(100 * n / len(rows), 1)}

    return {
        "users": len(rows),
        "map": users,      # "1312...": the copy each user (u0001, u0002, ...) landed on, per configuration
        "share": share,
        "moved": {"hashAdd": moved("hash-3", "hash-4"), "hashRemove": moved("hash-3", "hash-2"),
                  "consistentAdd": moved("consistent-3", "consistent-4"),
                  "consistentRemove": moved("consistent-3", "consistent-2")},
        # computed: what a perfect hash would move. Plain (hash mod n): a user stays only if hash mod 3 = hash mod 4
        # (3 of every 12 values), or hash mod 3 = hash mod 2 (2 of every 6). Consistent: only the new copy's share
        # (1 in 4), or the removed copy's users (1 in 3).
        "expectedPct": {"hashAdd": 75.0, "hashRemove": round(100 * 4 / 6, 1), "consistentAdd": 25.0,
                        "consistentRemove": round(100 / 3, 1)},
    }


def l4l7() -> dict:
    out = {}
    for mode in ("l4", "l7"):
        rounds = []
        for r in round_names("l4l7"):
            s = summary(f"l4l7/{r}/{mode}")
            shares = sorted((v["sharePct"] for v in s["copies"].values()), reverse=True)
            rounds.append({"round": int(r.split("-")[1]), **run_row(s), "clients": s["clients"],
                           "busiestSharePct": shares[0], "quietestSharePct": shares[-1]})
        out[mode] = {**rounds[0], "rule": "round 1 shown; every round's split kept", "rounds": rounds,
                     "busiestRange": [min(x["busiestSharePct"] for x in rounds), max(x["busiestSharePct"] for x in rounds)],
                     "quietestRange": [min(x["quietestSharePct"] for x in rounds), max(x["quietestSharePct"] for x in rounds)]}
    out["clientsPerSecond"] = {"busy": 40, "medium": 20, "quiet": 10}   # load/clients.js
    return out


def failure_run(s: dict) -> dict:
    keep = ("requests", "perSecond", "failed", "slow", "slowMs", "medMs", "p99Ms", "maxMs", "statuses", "events",
            "bookings", "nginx", "how", "upstream", "before", "otherStacks")
    return {**{k: s[k] for k in keep}, "round": s.get("round"),
            "copies": {c: {k: v[k] for k in ("requests", "sharePct", "medMs", "p99Ms", "maxMs")}
                       for c, v in s["copies"].items()},
            **per_second(s["name"]),
            # nginx's own log lines, verbatim, and the same with each copy's address replaced by its name
            "nginxSample": [l["raw"] for l in s["nginxSample"]],
            "nginxSampleNamed": [named(l["raw"], s["addresses"]) for l in s["nginxSample"]],
            # from nginx's log (every error it sent): the errors users got when the copy failed (within 3 s of it)
            # and later ones (nginx tries a copy it marked down again after fail_timeout, with one real request)
            "errorsAtFailure": sum(1 for t in s["nginx"]["errorsAtS"] if fail_at(s) <= t < fail_at(s) + 3),
            "laterErrorsAtS": [t for t in s["nginx"]["errorsAtS"] if t >= fail_at(s) + 3]}


def fail_at(s: dict) -> float:
    return next(e["atS"] for e in s["events"] if e["action"] in ("crash", "kill", "pause"))


def named(line: str, addresses: dict) -> str:
    for addr, copy in addresses.items():
        line = line.replace(addr, f"{copy}:8000")
    return line


def per_second(name: str) -> dict:
    """A run second by second, in the shape the kit's OutageChart takes ({seconds, ok, slow, failed, totals}), plus
    which copy answered how many each second (`byCopy`) and each second's median / p99 / slowest."""
    rows = seconds(name)
    col = lambda k: [r[k] for r in rows]
    return {"outage": {"seconds": col("t"), "ok": col("ok"), "slow": col("slow"), "failed": col("failed"),
                       "totals": {k: sum(col(k)) for k in ("ok", "slow", "failed")}},
            "byCopy": {c: col(c) for c in COPIES if c in rows[0]},
            "secondMedMs": col("medMs"), "secondP99Ms": col("p99Ms"), "secondMaxMs": col("maxMs")}


def fail() -> dict:
    first = summary("fail/round-1/frozen")
    # the settings of the runs (run_experiments.py) and of nginx (lb/upstreams/failover*.conf; nginx's defaults)
    out = {"rate": first["rate"], "postPct": first["postPct"], "failAtS": first["failAtS"],
           "frozenForS": first["backAfterS"], "failTimeoutS": 10, "maxFails": 1, "readTimeoutS": 2,
           "connectTimeoutS": 1, "defaultTimeoutS": 60}
    picks = {
        "crashNoRetry": ("crash-no-retry", lambda r: r["failed"]),
        "crash": ("crash", lambda r: r["failed"]),
        "frozen": ("frozen", lambda r: r["bookings"]["failedButBooked"]),
        "frozenRetryPost": ("frozen-retry-post", lambda r: r["bookings"]["bookedTwice"]),
    }
    for key, (name, by) in picks.items():
        shown, rounds = middle_round("fail", name, by)
        out[key] = {**failure_run(shown), "rule": "the middle of three rounds",
                    "rounds": [{"round": r["round"], "failed": r["failed"], "slow": r["slow"],
                                "p99Ms": r["p99Ms"], "bookings": r["bookings"], "nginx": r["nginx"]} for r in rounds]}
    out["gone"] = failure_run(summary("fail/gone"))
    return out


def build() -> tuple[dict, list[str]]:
    data = {
        "environment": environment(),
        "layers": layers(),
        "slow": slow(),
        "weights": weights(),
        "hash": hashing(),
        "l4l7": l4l7(),
        "fail": fail(),
        "code": code_excerpts(),
        "quotes": QUOTES,
    }
    return data, describe(data)


def describe(d: dict) -> list[str]:
    """output_data_summary.txt: the numbers the script says, by field."""
    out = ["HLD07 numbers (from runs/; every timed method shown by its fastest round by p99 unless said):", ""]
    out += ["environment:"] + ["  " + l for l in d["environment"]["lines"]] + [""]
    L = d["layers"]
    for m in ("direct", "l4", "l7", "tls", "tlsNew"):
        x = L[m]
        out.append(f"layers.{m}: total median {x['totalMedMs']} ms (request {x['medMs']}, connect+TLS median "
                   f"{x['connMedMs']} over {x['newConnections']} new connections, TLS {x['tlsMedMs']}, reused "
                   f"{x['reusedMedMs']}), p99 {x['p99Ms']}; rounds " + ", ".join(str(r['totalMedMs']) for r in x["rounds"]))
    out.append(f"layers.addedL7Ms {L['addedL7Ms']} · addedL4Ms {L['addedL4Ms']} · tlsNewVsReused {L['tlsNewVsReused']}x")
    out.append("")
    S = d["slow"]
    for k in ("equal", "roundRobin", "leastConn", "randomTwo"):
        x = S[k]
        out.append(f"slow.{k} ({S['rate']}/s, round {x['round']}): {x['requests']} requests, med {x['medMs']} p99 "
                   f"{x['p99Ms']} max {x['maxMs']} ms, failed {x['failed']}; " +
                   "; ".join(f"{c} {v['requests']} ({v['sharePct']} %, p99 {v['p99Ms']})" for c, v in x["copies"].items()))
        out.append("    rounds p99: " + ", ".join(f"{r['p99Ms']}" for r in x["rounds"]))
    out.append("")
    W = d["weights"]
    for k in ("roundRobin", "weighted", "leastConn"):
        f, o = W[k]["flatOut"], W[k]["open"]
        out.append(f"weights.{k}: flat out {f['perSecond']}/s (rounds " + ", ".join(str(r['perSecond']) for r in f["rounds"]) +
                   f"); at {W['rate']}/s med {o['medMs']} p99 {o['p99Ms']} max {o['maxMs']} (rounds " +
                   ", ".join(str(r['p99Ms']) for r in o["rounds"]) + "); " +
                   "; ".join(f"{c} {v['requests']} ({v['sharePct']} %)" for c, v in o["copies"].items()))
    out.append("")
    H = d["hash"]
    for k, v in H["moved"].items():
        out.append(f"hash.moved.{k}: {v['users']} of {H['users']} users ({v['pct']} %), expected {H['expectedPct'][k]} % (computed)")
    out.append("hash.share: " + json.dumps(H["share"]))
    out.append("")
    for m in ("l4", "l7"):
        x = d["l4l7"][m]
        out.append(f"l4l7.{m}: busiest copy {x['busiestSharePct']} % (range {x['busiestRange']}), quietest "
                   f"{x['quietestSharePct']} % (range {x['quietestRange']}); " +
                   "; ".join(f"{c} {v['requests']} ({v['sharePct']} %)" for c, v in x["copies"].items()))
    out.append("")
    F = d["fail"]
    for k in ("crashNoRetry", "crash", "frozen", "frozenRetryPost", "gone"):
        x = F[k]
        out.append(f"fail.{k} (round {x.get('round')}): {x['requests']} requests, failed {x['failed']}, slow (> {x['slowMs']} ms) "
                   f"{x['slow']}, p99 {x['p99Ms']} max {x['maxMs']}; statuses {x['statuses']}")
        out.append(f"    bookings {x['bookings']}")
        out.append(f"    nginx {x['nginx']}; events " + ", ".join(f"{e['action']} at {e['atS']} s" for e in x["events"]))
        for r in x.get("rounds", []):
            out.append(f"    round {r['round']}: failed {r['failed']}, slow {r['slow']}, bookings {r['bookings']}")
    return out


if __name__ == "__main__":
    data, summary_lines = build()
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld07-load-balancers-and-reverse-proxies/code/make_hld07_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n\n"
        f"export const HLD07 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
    (HERE / "output_data_summary.txt").write_text("\n".join(summary_lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(summary_lines))
