"""Turns HLD03's saved runs into the video's data file, so no scene retypes a number.

    python make_hld03_data.py
writes remotion/src/episodes/hld03/hld03Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder and reads HLD01's saved runs).
"""
import csv
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
HLD01_RUNS = HERE.parents[1] / "hld01-what-is-high-level-design" / "code" / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld03" / "hld03Data.ts"


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def lines(path: Path) -> list[str]:
    return text(path).rstrip("\n").split("\n")


def k6(name: str, metric: str = "http_req_duration") -> dict:
    """The numbers from a k6 JSON summary export, plus its key text lines, verbatim."""
    m = json.loads(text(RUNS / f"{name}.json"))["metrics"]
    d = m[metric]
    out = lines(RUNS / f"{name}.txt")
    pick = lambda key: next(l.strip() for l in out if l.strip().startswith(key))
    return {
        "requests": m["http_reqs"]["count"],
        "perSecond": round(m["http_reqs"]["rate"], 1),
        "failed": m["http_req_failed"]["passes"],  # k6 counts a failed request as a "pass" of this rate
        "medMs": round(d["med"], 3),
        "p95Ms": round(d["p(95)"], 3),
        "p99Ms": round(d["p(99)"], 3),
        "text": {k: pick(k) for k in ("http_req_duration..", "http_reqs")},
    }


def session_run(name: str) -> dict:
    """One users.js run: its totals, each second's pages (from the run's first second) and its events."""
    base = RUNS / "sessions" / name
    s = json.loads(text(base.with_name(f"{name}-summary.json")))
    rows = list(csv.DictReader(open(base.with_name(f"{name}-per-second.csv"), encoding="utf-8")))
    t0 = int(rows[0]["unix_second"])
    copies = [c for c in rows[0] if c.startswith("app-")]
    seconds = [{"t": int(r["unix_second"]) - t0, "ok": int(r["ok"]), "loggedOut": int(r["logged_out"]),
                "failed": int(r["failed"]), "copies": {c: int(r[c]) for c in copies}} for r in rows]
    events = [{"t": round(float(t) - t0, 2), "what": what}
              for t, what in (l.split(" ", 1) for l in lines(base.with_name(f"{name}-events.txt")) if l)]
    pct = lambda part, whole: round(100 * part / whole, 1) if whole else 0.0
    return {
        "setup": s["setup"],
        "pages": s["pages"],
        "ok": s["ok"],
        "loggedOut": s["logged_out"],
        "loggedOutPct": pct(s["logged_out"], s["pages"]),
        "failed": s["failed"],
        "users": s["users"],
        "usersLoggedOut": s["users_logged_out"],
        "logins": s["logins"],
        "servedBy": s["served_by"],
        "servedPct": {c: pct(n, sum(s["served_by"].values())) for c, n in s["served_by"].items()},
        "redisSessions": s["redis_sessions"],
        "seconds": seconds,
        "events": events,
    }


def after(run: dict, t: float) -> dict:
    """The pages from second t on (after an event): how many, how many logged out, and each copy's share."""
    rows = [r for r in run["seconds"] if r["t"] >= t]
    pages = sum(r["ok"] + r["loggedOut"] + r["failed"] for r in rows)
    out = sum(r["loggedOut"] for r in rows)
    served = {c: sum(r["copies"].get(c, 0) for r in rows) for c in run["servedBy"]}
    total = sum(served.values())
    return {"from": t, "pages": pages, "loggedOut": out, "loggedOutPct": round(100 * out / pages, 1) if pages else 0.0,
            "servedPct": {c: round(100 * n / total, 1) if total else 0.0 for c, n in served.items()}}


def hld01_outage() -> dict:
    """HLD01's outage runs (a copy killed mid-run), for the scale-up-is-one-point-of-failure beat."""
    out = {}
    for name in ("1-copy", "3-copies"):
        m = json.loads(text(HLD01_RUNS / "outage" / f"{name}.json"))["metrics"]
        out[name] = {"requests": m["http_reqs"]["count"], "failed": m["http_req_failed"]["passes"]}
    return out


def code_excerpts() -> dict:
    """The real files, for the code cards."""
    sticky = lines(HERE / "lb" / "sticky-3.conf")
    rr = lines(HERE / "lb" / "rr-3.conf")
    upstream = lambda conf: conf[conf.index("    upstream booking {"):conf.index("        keepalive 32;")] + ["    }"]
    return {
        "sessions": lines(HERE / "app" / "sessions.py"),
        "web": lines(HERE / "app" / "web.py"),
        "rrUpstream": upstream(rr),
        "stickyUpstream": upstream(sticky),
        "stickyLine": next(l.strip() for l in sticky if l.strip().startswith("sticky ")),
    }


# Quoted verbatim from the primary sources in ../sources.md (read 2026-12-13).
QUOTES = {
    "twelveFactorStateless": {"text": "Twelve-factor processes are stateless and share-nothing.",
                              "source": "The Twelve-Factor App, VI. Processes (Adam Wiggins, last updated 2017)"},
    "twelveFactorSticky": {"text": "Sticky sessions are a violation of twelve-factor and should never be used or relied upon.",
                           "source": "The Twelve-Factor App, VI. Processes"},
    "twelveFactorStore": {"text": "Session state data is a good candidate for a datastore that offers time-expiration, such as Memcached or Redis.",
                          "source": "The Twelve-Factor App, VI. Processes"},
    "awsAlb": {"text": "you can use the sticky session feature (also known as session affinity) to enable the load balancer to bind a user's session to a specific target.",
               "source": "AWS, Application Load Balancer target group attributes: Sticky sessions", "cookie": "AWSALB"},
    "nginxConsistent": {"text": "The method ensures that only a few keys will be remapped to different servers when a server is added to or removed from the group.",
                        "source": "nginx, ngx_http_upstream_module: hash ... consistent"},
    "redisEx": {"text": "Set the specified expire time, in seconds (a positive integer).", "source": "Redis, SET command: EX"},
    "stackOverflow": {"source": "Nick Craver, \"Stack Overflow: The Architecture - 2016 Edition\" (17 Feb 2016)",
                      "day": "February 9th, 2016", "httpRequests": "209,420,973", "pageLoads": "66,294,789",
                      "sqlServers": 4, "webServers": 11, "primaryWebServers": 9, "redisServers": 2,
                      "oneWebServer": "we're down to needing only 1 web server."},
}

if __name__ == "__main__":
    scale_up = [{"cpus": c, **k6(f"scale/up-{c}-cpu")} for c in (1, 2, 4, 8)]
    scale_out = [{"copies": n, **k6(f"scale/out-{n}-copies")} for n in (1, 2, 3, 4)]
    names = ["memory-1-copy", "memory-add-copy", "memory-2-copies", "memory-3-copies", "sticky-3-copies", "sticky-kill",
             "sticky-deploy", "sticky-add-copy", "redis-add-copy", "redis-3-copies", "redis-kill", "redis-deploy", "redis-add-4th"]
    sessions = {n: session_run(n) for n in names}
    added = lambda run: next(e["t"] for e in run["events"] if "added" in e["what"])
    for n in ("memory-add-copy", "sticky-add-copy", "redis-add-copy", "redis-add-4th"):
        r = sessions[n]
        new = next(e["what"].split()[0] for e in r["events"] if "added" in e["what"])
        if new not in r["servedBy"]:  # the added copy answered nothing at all: it still counts, as 0
            r["servedBy"][new] = 0
            r["servedPct"][new] = 0.0
            for s in r["seconds"]:
                s["copies"][new] = 0
        # The second the new copy joined is split between the two, so it counts in neither.
        joined = int(added(r))
        r["before"] = {k: v for k, v in after({**r, "seconds": [s for s in r["seconds"] if s["t"] < joined]}, 0).items() if k != "from"}
        r["after"] = after(r, joined + 1)  # from the first whole second after the new copy joined
    cost = {s: k6(f"cost/{s}", "http_req_duration{page:me}") for s in ("memory", "redis")}
    data = {
        "environment": lines(RUNS / "environment.txt"),
        "scaleUp": scale_up,
        "scaleOut": scale_out,
        "sessions": sessions,
        "cost": cost,
        "hld01Outage": hld01_outage(),
        "hld01OneCopyPerS": round(json.loads(text(HLD01_RUNS / "capacity" / "flat-out-1-copy.json"))["metrics"]["http_reqs"]["rate"], 1),
        "code": code_excerpts(),
        "quotes": QUOTES,
        "usersPerRun": sessions["memory-1-copy"]["users"],
    }
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld03-scaling-101-vertical-horizontal-and-stateless/code/make_hld03_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n\n"
        f"export const HLD03 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")

    s = sessions
    summary = ["HLD03 numbers (from runs/):", ""]
    summary += [f"scale up, 1 copy, {r['cpus']} CPU: {r['perSecond']:,.1f} / s (med {r['medMs']} ms, p99 {r['p99Ms']} ms), failed {r['failed']}" for r in scale_up]
    summary += [f"scale out, {r['copies']} copies x 1 CPU: {r['perSecond']:,.1f} / s (med {r['medMs']} ms, p99 {r['p99Ms']} ms), failed {r['failed']}" for r in scale_out]
    summary.append("")
    for n, r in s.items():
        summary.append(f"{n}: {r['loggedOut']:,} of {r['pages']:,} pages logged out ({r['loggedOutPct']} %), "
                       f"{r['usersLoggedOut']} of {r['users']} users; failed {r['failed']}; logins {r['logins']:,}; "
                       f"served {r['servedPct']}; redis sessions {r['redisSessions']}; events {[(e['t'], e['what']) for e in r['events']]}")
        if "after" in r:
            summary.append(f"   before: {r['before']}")
            summary.append(f"   after:  {r['after']}")
    summary.append("")
    summary += [f"cost, logins in {k}: med {v['medMs']} ms, p95 {v['p95Ms']} ms, p99 {v['p99Ms']} ms, {v['perSecond']} / s" for k, v in cost.items()]
    summary.append(f"HLD01 outage: {data['hld01Outage']}; HLD01 one copy flat out {data['hld01OneCopyPerS']} / s")
    (HERE / "output_data_summary.txt").write_text("\n".join(summary) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(summary))
