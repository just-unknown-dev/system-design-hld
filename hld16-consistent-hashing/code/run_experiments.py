"""Runs every HLD16 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml (and hld03-app, built from HLD03's folder), and the
HLD01, HLD03 and HLD04 folders beside this one. Python 3.10+ on the host, standard library only.
    python run_experiments.py                  # everything (about 45 minutes)
    python run_experiments.py --only add       # one group: env, keys, add, remove, replicas
"""
import argparse
import csv
import json
import math
import os
import subprocess
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"

ROUNDS = 3                      # timed runs are repeated, interleaved (a laptop pauses now and then)
RATE = 100                      # day views a second at peak (more than Postgres answers flat out: the cache must
                                # carry it), every one of the 2,400 answers equally likely
BEFORE, AFTER = 20, 90          # seconds of steady peak load before the change, and after it
TIERS = {"four": ["cache-1", "cache-2", "cache-3", "cache-4"], "five": [f"cache-{i}" for i in range(1, 6)]}
ALL_CACHES = TIERS["five"]
ROUTINGS = ("mod", "ring")      # hash % N, and the ring with VNODES virtual nodes per node
VNODES = 100
DEAD = "cache-3"                # the node that dies in the remove runs
SAMPLE_KEYS = ["day:2027-01-14:6", "day:2026-12-01:4"]   # two answers whose placement is shown on screen
SERVICE_ENV = {"ROUTING": "ring", "VNODES": str(VNODES), "REPLICAS": "1", "NODES": ",".join(TIERS["four"]),
               "DB_POOL": "10"}


def run(*args: str, env: dict | None = None, save: str | None = None, check: bool = True) -> str:
    """Run a command in this folder; optionally save its own output (stdout) under runs/."""
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **(env or {})}, capture_output=True, text=True,
                       encoding="utf-8")
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


current_env = dict(SERVICE_ENV)


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, env=current_env, **kw)


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def psql(sql: str) -> str:
    return compose("exec", "-T", "db", "psql", "-qtAU", "postgres", "-d", "booking", "-F", "\t", "-c", sql)


def call(method: str, path: str, body: dict | None = None, timeout: int = 300) -> dict:
    """Ask our service, from inside its container (nothing is published to the host)."""
    data = json.dumps(body).encode() if body is not None else (b"{}" if method == "POST" else None)
    code = ("import urllib.request, sys; "
            f"r = urllib.request.Request('http://localhost:8000{path}', data={data!r}, method={method!r}); "
            f"sys.stdout.write(urllib.request.urlopen(r, timeout={timeout}).read().decode())")
    return json.loads(compose("exec", "-T", "app", "python", "-c", code))


def redis_cli(node: str, *args: str, check: bool = True) -> str:
    return compose("exec", "-T", node, "redis-cli", *args, check=check).strip()


def fresh() -> None:
    """A fresh stack: an empty database seeded with HLD04's busy office, five empty cache nodes, our service."""
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    compose("up", "-d", "--wait", "db", *ALL_CACHES, "app")
    psql("VACUUM ANALYZE")


def service(**settings) -> None:
    """(Re)start our service with these settings; every cache node up and empty; the database's counters at zero."""
    current_env.clear()
    current_env.update(SERVICE_ENV, **{k.upper(): str(v) for k, v in settings.items()})
    compose("up", "-d", "--wait", *ALL_CACHES)                 # a node killed by the last run comes back, empty
    compose("up", "-d", "--wait", "--force-recreate", "--no-deps", "app")
    for n in ALL_CACHES:
        redis_cli(n, "FLUSHALL")
        redis_cli(n, "CONFIG", "RESETSTAT")


def dbsize() -> dict:
    """How many answers each cache node holds right now (redis-cli DBSIZE; a dead node: None)."""
    out = {}
    for n in ALL_CACHES:
        r = redis_cli(n, "DBSIZE", check=False)
        out[n] = int(r) if r.isdigit() else None
    return out


def cache_info() -> dict:
    """Each node's own hit and miss count (redis-cli INFO stats)."""
    out = {}
    for n in ALL_CACHES:
        text = redis_cli(n, "INFO", "stats", check=False)
        vals = dict(l.strip().split(":", 1) for l in text.splitlines() if ":" in l)
        out[n] = {"hits": int(vals["keyspace_hits"]), "misses": int(vals["keyspace_misses"])} if vals else None
    return out


def db_calls() -> dict:
    """pg_stat_statements: how many day-view queries Postgres ran since the last reset, and their total time."""
    rows = psql("SELECT calls, round(total_exec_time::numeric, 2) FROM pg_stat_statements "
                "WHERE query LIKE '%WITH hours AS%'")
    calls = [l.split("\t") for l in rows.splitlines() if l.strip()]
    return {"calls": sum(int(c) for c, _ in calls), "totalMs": sum(float(t) for _, t in calls)}


class CpuSampler:
    """The database container's CPU, sampled every 0.5 s by a loop inside that container: its own cgroup counter, with
    the time since the machine started (/proc/uptime, the same for every container). The service's container then
    reads its clock and /proc/uptime together, which turns those times into the clock of the service's log and k6's,
    so the database's load can be drawn second by second. (Alpine's `date` has no sub-second time.)"""

    def __init__(self, name: str) -> None:
        self.file = f"/tmp/cpu-{name.replace('/', '-')}.log"
        loop = (f"echo $$ > /tmp/cpu.pid; while :; do "
                f"echo \"$(cut -d' ' -f1 /proc/uptime) $(grep usage_usec /sys/fs/cgroup/cpu.stat | cut -d' ' -f2)\"; "
                f"sleep 0.5; done > {self.file}")
        compose("exec", "-d", "db", "sh", "-c", loop)

    def read(self) -> list[list[float]]:
        out = compose("exec", "-T", "db", "sh", "-c", f"kill $(cat /tmp/cpu.pid); cat {self.file}", check=False)
        offset = float(compose("exec", "-T", "app", "python", "-c",
                               "import time; u = float(open('/proc/uptime').read().split()[0]); print(time.time() - u)"))
        rows = []
        for line in out.splitlines():
            parts = line.split()
            if len(parts) == 2:
                rows.append([float(parts[0]) + offset, int(parts[1]) / 1e6])
        return rows


def k6_rows(name: str) -> list[tuple[float, float, int]]:
    """Every request of a run from k6's raw rows: (start, unix seconds; time in ms; status). k6's raw file is deleted."""
    raw = RUNS / f"{name}.csv"
    rows = []
    with open(raw, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration":
                ms = float(r["metric_value"])
                rows.append(((int(r["timestamp"]) - ms) / 1000, ms, int(r["status"] or 0)))  # it ended at its timestamp
    raw.unlink()
    return sorted(rows)


def pct(values: list[float], p: float) -> float | None:
    """The p-th percentile by nearest rank."""
    if not values:
        return None
    v = sorted(values)
    return v[max(1, math.ceil(p / 100 * len(v))) - 1]


def per_second(t0: float, reqs, log, cpu) -> list[dict]:
    """The run cut into 1-second slices from BEFORE seconds before the change to AFTER after it."""
    out = []
    for s in range(-BEFORE + 2, AFTER - 2):
        a, b = t0 + s, t0 + s + 1
        ms = [m for st, m, _ in reqs if a <= st < b]
        lg = [e for e in log if a <= e[0] < b]
        hits = sum(1 for e in lg if e[3].startswith("hit"))
        db = sum(1 for e in lg if e[6] > 0)
        busy = None
        inside = [c for c in cpu if a - 0.3 <= c[0] <= b + 0.3]
        if len(inside) >= 2:
            busy = round(100 * (inside[-1][1] - inside[0][1]) / (inside[-1][0] - inside[0][0]), 1)
        out.append({"s": s, "requests": len(ms), "hits": hits, "lookups": len(lg),
                    "hitPct": round(100 * hits / len(lg), 2) if lg else None,
                    "errors": sum(1 for e in lg if e[3] == "error"), "dbQueries": db,
                    "medMs": round(pct(ms, 50), 2) if ms else None, "p99Ms": round(pct(ms, 99), 2) if ms else None,
                    "maxMs": round(max(ms), 2) if ms else None, "dbCpuPct": busy})
    return out


def window(t0: float, reqs, log, a: float, b: float) -> dict:
    """Totals and latency over [t0 + a, t0 + b)."""
    ms = [m for st, m, _ in reqs if t0 + a <= st < t0 + b]
    lg = [e for e in log if t0 + a <= e[0] < t0 + b]
    hits = [e for e in lg if e[3].startswith("hit")]
    return {"from": a, "to": b, "requests": len(ms), "failed": sum(1 for st, m, c in reqs
                                                                  if t0 + a <= st < t0 + b and c != 200),
            "lookups": len(lg), "hits": len(hits), "hitPct": round(100 * len(hits) / len(lg), 2) if lg else None,
            "misses": sum(1 for e in lg if e[3] == "miss"), "errors": sum(1 for e in lg if e[3] == "error"),
            "hitsAfterError": sum(1 for e in lg if e[3] == "hit after error"),
            "dbQueries": sum(1 for e in lg if e[6] > 0),
            "medMs": pct(ms, 50), "p99Ms": pct(ms, 99), "p999Ms": pct(ms, 99.9), "maxMs": max(ms) if ms else None,
            "routeUsMed": pct([e[4] for e in lg], 50), "cacheMsMed": pct([e[5] for e in hits], 50),
            "dbMsMed": pct([e[6] for e in lg if e[6] > 0], 50), "dbMsP99": pct([e[6] for e in lg if e[6] > 0], 99)}


def live(event: str, routing: str, n: int, replicas: int = 1) -> None:
    """One run at peak load: BEFORE s steady, then the change (a fifth node joins, or cache-3 dies), then AFTER s."""
    tier = TIERS["five"] if replicas > 1 else TIERS["four"]
    name = f"{event}/round-{n}/{routing}" + (f"-r{replicas}" if replicas > 1 else "")
    service(routing=routing, replicas=replicas, nodes=",".join(tier))
    warmed = call("POST", "/warm")
    placement = {k: call("GET", f"/placement?key={k}") for k in SAMPLE_KEYS}
    held = {k: {node: redis_cli(node, "EXISTS", k) == "1" for node in ALL_CACHES} for k in SAMPLE_KEYS}
    before_size = dbsize()
    psql("SELECT pg_stat_statements_reset()")
    call("POST", "/reset")
    cpu = CpuSampler(name)
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
    k6 = subprocess.Popen(["docker", "compose", "run", "--rm", "-T", "-e", f"RATE={RATE}", "-e",
                           f"DURATION={BEFORE + AFTER}s", "-e", "K6_CSV_TIME_FORMAT=unix_milli", "k6", "run",
                           "--no-color", "-q", f"--summary-export=/runs/{name}.json", f"--out=csv=/runs/{name}.csv",
                           "reads.js"], cwd=HERE, env={**os.environ, **current_env}, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, encoding="utf-8")
    while not call("GET", "/stats")["counts"]:          # the first request has arrived: the clock starts
        time.sleep(0.2)
    time.sleep(BEFORE)
    if event == "add":
        call("POST", "/nodes", {"nodes": TIERS["five"]})
    else:
        compose("kill", DEAD)                            # SIGKILL: the node dies, and its memory with it
    out, _ = k6.communicate()
    (RUNS / f"{name}.txt").write_text(out, encoding="utf-8", newline="\n")
    if k6.returncode != 0:
        raise SystemExit(f"k6 failed: {name}\n{out}")
    stats = call("GET", "/stats")
    log = call("GET", "/log")["log"]
    samples = cpu.read()
    reqs = k6_rows(name)
    events = stats["events"]
    if event == "add":
        t0 = next(t for t, w in events if w.startswith("members"))
    else:
        t0 = min((e[0] for e in log if e[3] in ("error", "hit after error")), default=None) or \
            next(t for t, w in events if w.startswith("dropped"))
    k6sum = json.loads((RUNS / f"{name}.json").read_text(encoding="utf-8"))["metrics"]
    result = {
        "k6": {"requests": k6sum["http_reqs"]["count"], "failed": k6sum["http_req_failed"]["passes"],
               "dropped": k6sum.get("dropped_iterations", {}).get("count", 0), "p99Ms": k6sum["http_req_duration"]["p(99)"],
               "maxMs": k6sum["http_req_duration"]["max"]},
        "event": event, "routing": routing, "replicas": replicas, "round": n, "rate": RATE, "before": BEFORE,
        "after": AFTER, "vnodes": VNODES, "tier": tier, "warm": warmed, "placement": placement, "held": held,
        "t0": t0, "events": [[round(t - t0, 4), w] for t, w in events],
        "dbsizeBefore": before_size, "dbsizeAfter": dbsize(), "cacheInfo": cache_info(), "db": db_calls(),
        "counts": stats["counts"],
        "steady": window(t0, reqs, log, -BEFORE + 5, 0), "after10": window(t0, reqs, log, 0, 10),
        "after30": window(t0, reqs, log, 0, 30), "afterAll": window(t0, reqs, log, 0, AFTER - 2),
        "seconds": per_second(t0, reqs, log, samples),
        "dbCpuSamples": len(samples),
    }
    save_json(f"{name}-summary.json", result)
    a = result["after30"]
    print(f"   {name}: hit {result['steady']['hitPct']} % -> {a['hitPct']} % in 30 s, db {a['dbQueries']}, "
          f"p99 {a['p99Ms']} ms, max {a['maxMs']} ms", flush=True)


def env() -> None:
    fresh()
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        compose("exec", "-T", "app", "python", "-V").strip(),
        compose("exec", "-T", "db", "postgres", "--version").strip(),
        compose("exec", "-T", "cache-1", "redis-server", "--version").strip(),
        compose("run", "--rm", "-T", "k6", "version").strip(),
        "driver: " + compose("run", "--rm", "-T", "driver", "python", "-V").strip(),
        *compose("exec", "-T", "app", "pip", "freeze").strip().splitlines(),
        "rows: " + psql("SELECT (SELECT count(*) FROM rooms) || ' rooms, ' || (SELECT count(*) FROM bookings) "
                        "|| ' bookings'").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def keys() -> None:
    """A million keys, counted with the service's own routing code (load/keys.py, in the Python 3.14 container)."""
    compose("run", "--rm", "-T", "driver", "python", "keys.py", "--out", "/runs/keys", save="keys/keys.txt")


def capacity() -> None:
    """How fast Postgres answers the day view flat out: the first /warm of a fresh stack computes all 2,400 answers,
    ten at a time (the service's pool), with nothing cached."""
    fresh()
    service(routing="ring")
    psql("SELECT pg_stat_statements_reset()")
    warmed = call("POST", "/warm")
    save_json("capacity/warm.json", {"warm": warmed, "db": db_calls(),
                                     "perSecond": round(2400 / warmed["computeS"], 2)})


def add() -> None:
    fresh()
    for n in range(1, ROUNDS + 1):
        for routing in ROUTINGS:
            live("add", routing, n)


def remove() -> None:
    fresh()
    for n in range(1, ROUNDS + 1):
        for routing in ROUTINGS:
            live("remove", routing, n)


def replicas() -> None:
    """Every answer on 3 nodes of 5 (the ring, 100 virtual nodes each); cache-3 dies at peak."""
    fresh()
    for n in range(1, ROUNDS + 1):
        live("remove", "ring", n, replicas=3)


GROUPS = {"env": env, "keys": keys, "capacity": capacity, "add": add, "remove": remove, "replicas": replicas}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    args = a.parse_args()
    # Every folder is made here, by us, before any container writes: k6 runs as a non-root user and can't write
    # into a folder that a root container (the driver) made first.
    for folder in ("keys", "capacity"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    for folder in ("add", "remove"):
        for n in range(1, ROUNDS + 1):
            (RUNS / folder / f"round-{n}").mkdir(parents=True, exist_ok=True)
    try:
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            GROUPS[name]()
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2", check=False)
    print("done", flush=True)
