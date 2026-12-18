"""Runs every HLD08 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml (and hld03-app, built from HLD03's folder), and the
HLD01, HLD03 and HLD04 folders beside this one. Python 3.10+ on the host, standard library only.
    python run_experiments.py                  # everything (about 35 minutes)
    python run_experiments.py --only stampede  # one group: env, compare, stampede, hotkey, jitter, prices, race, eviction
"""
import argparse
import csv
import json
import os
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"

ROUNDS = 3                                   # timed runs are repeated, interleaved (a laptop pauses now and then)
COMPARE_RATE, COMPARE_SECONDS = 40, 45       # the day view, 20 different days, Postgres alone vs cache-aside
HOT_RATE, HOT_SECONDS, HOT_TTL = 200, 30, 5  # a hot key (today's day view): how often does it reach Redis?
# The stampede: this week's view (five days in one query, about five times the day view's work), the office's busiest
# page, expiring every 10 s while 50 requests a second ask for it
STAMPEDE_PATH, STAMPEDE_KEY = "/week?start=2026-11-09&people=4", "week:2026-11-09:4"
STAMPEDE_RATE, STAMPEDE_SECONDS, STAMPEDE_TTL = 50, 40, 10
STAMPEDE_MODES = ("aside", "lock", "stale", "early")
JITTER_RATE, JITTER_SECONDS, JITTER = 200, 30, 0.2  # a warmer stores the 20 days at once, TTL 5 s; then every TTL ± 20 %
PRICE_SECONDS, PRICE_RATE, PRICE_READERS, PRICE_EVERY = 60, 400, 16, 0.5  # reads a second (all readers), a change every 0.5 s
PRICE_MODES = {"ttl-60": ("ttl", 60), "ttl-1": ("ttl", 1), "delete": ("delete", 60),
               "write-through": ("write-through", 60), "lease": ("lease", 60)}
RACE_SECONDS, RACE_READERS, RACE_ROOMS, RACE_MODES = 20, 16, 1, ("delete", "write-through", "lease")
EVICTION_MAXMEMORY, EVICTION_SEEDS = "4mb", (1, 2, 3)
DAYS = ["11-02", "11-03", "11-04", "11-05", "11-06", "11-09", "11-10", "11-11", "11-12", "11-13",
        "11-16", "11-17", "11-18", "11-19", "11-20", "11-23", "11-24", "11-25", "11-26", "11-27"]
SERVICE_ENV = {"READ": "aside", "TTL": "60", "JITTER": "0", "LOCAL_TTL": "0", "WRITE": "ttl", "PRICE_TTL": "60",
               "DB_POOL": "10", "EVENTS": "0"}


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


def service(**settings) -> None:
    """(Re)start our service with these settings, an empty cache, and the database's counters at zero."""
    current_env.clear()
    current_env.update(SERVICE_ENV, **{k.upper(): str(v) for k, v in settings.items()})
    compose("up", "-d", "--wait", "--force-recreate", "--no-deps", "app")
    compose("exec", "-T", "redis", "redis-cli", "FLUSHALL")
    compose("exec", "-T", "redis", "redis-cli", "CONFIG", "RESETSTAT")
    psql("SELECT pg_stat_statements_reset()")
    time.sleep(1)


def fresh() -> None:
    """A fresh stack: an empty database seeded with HLD04's busy office and our prices, an empty Redis."""
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    compose("up", "-d", "--wait", "db", "redis", "app")
    psql("VACUUM ANALYZE")                   # the seed has just been loaded: settle the tables and their statistics
    for _ in range(2):
        warm(*DAYS)                          # every day view once from Postgres (its own cache), once from Redis


def psql(sql: str) -> str:
    return compose("exec", "-T", "db", "psql", "-qtAU", "postgres", "-d", "booking", "-F", "\t", "-c", sql)


def get(path: str) -> dict:
    """GET a JSON answer from our service, from inside its container (nothing is published to the host)."""
    code = ("import urllib.request, json, sys; "
            f"sys.stdout.write(urllib.request.urlopen('http://localhost:8000{path}', timeout=60).read().decode())")
    return json.loads(compose("exec", "-T", "app", "python", "-c", code))


def cpu_s(service_name: str) -> float:
    """CPU seconds a container has used so far (its cgroup's own count)."""
    out = compose("exec", "-T", service_name, "cat", "/sys/fs/cgroup/cpu.stat")
    return int(next(l.split()[1] for l in out.splitlines() if l.startswith("usage_usec"))) / 1e6


def redis_info() -> dict:
    out = compose("exec", "-T", "redis", "redis-cli", "INFO", "all")
    info = {}
    for line in out.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.strip().split(":", 1)
            info[k] = v
    keep = ("keyspace_hits", "keyspace_misses", "evicted_keys", "expired_keys", "used_memory", "redis_version")
    return {**{k: info.get(k) for k in keep},
            "commands": {k[8:]: v for k, v in info.items() if k.startswith("cmdstat_")}}


def db_stats() -> list[dict]:
    """pg_stat_statements: every query the database ran since the last reset, with its count and total time."""
    rows = psql("SELECT calls, round(total_exec_time::numeric, 2), round(mean_exec_time::numeric, 3), "
                "regexp_replace(left(query, 70), '\\s+', ' ', 'g') FROM pg_stat_statements ORDER BY calls DESC")
    return [{"calls": int(c), "totalMs": float(t), "meanMs": float(m), "query": q}
            for c, t, m, q in (l.split("\t") for l in rows.splitlines() if l.strip())]


def k6(script: str, name: str, env: dict) -> None:
    """One k6 run: its summary (.json, .txt) and every request (k6's raw rows, turned into -requests.csv)."""
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
    args = ["run", "--rm", "-T", *(x for k, v in env.items() for x in ("-e", f"{k}={v}")),
            "-e", "K6_CSV_TIME_FORMAT=unix_milli", "k6", "run", "--no-color", "-q",
            f"--summary-export=/runs/{name}.json", f"--out=csv=/runs/{name}.csv", script]
    compose(*args, save=f"{name}.txt")
    requests_from_raw(name)


def requests_from_raw(name: str) -> None:
    """Every request of a run from k6's raw rows: (start, unix seconds; time in ms; status). Saved as
    <name>-requests.csv; k6's raw file (many MB) is deleted."""
    raw = RUNS / f"{name}.csv"
    rows = []
    with open(raw, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration":
                ms = float(r["metric_value"])
                rows.append(((int(r["timestamp"]) - ms) / 1000, ms, int(r["status"] or 0)))  # it ended at its timestamp
    rows.sort()
    with open(RUNS / f"{name}-requests.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["start_unix", "ms", "status"])
        w.writerows((f"{s:.4f}", round(ms, 3), st) for s, ms, st in rows)
    raw.unlink()


def measured(name: str, script: str, env: dict) -> None:
    """A k6 run plus everything the service, the database and Redis counted during it."""
    db0, app0 = cpu_s("db"), cpu_s("app")
    t0 = time.time()
    k6(script, name, env)
    t1 = time.time()
    save_json(f"{name}-counts.json", {
        "service": get("/stats"), "dbStatements": db_stats(), "redis": redis_info(),
        "dbCpuS": round(cpu_s("db") - db0, 3), "appCpuS": round(cpu_s("app") - app0, 3),
        "wallS": round(t1 - t0, 3), "settings": dict(current_env)})
    save_json(f"{name}-queries.json", get("/queries")["queries"])
    print(f"   {name}: {get('/stats')['counts']}", flush=True)


def warm_path(path: str) -> None:
    """Ask for one page once (the cache holds it from now on)."""
    compose("exec", "-T", "app", "python", "-c",
            f"import urllib.request; urllib.request.urlopen('http://localhost:8000{path}', timeout=60).read()")


def warm(*days: str) -> None:
    """Ask for these days once each, one after another (the cache holds them from now on)."""
    paths = ", ".join(f"'/day?date=2026-{d}&people=4'" for d in days)
    code = ("import urllib.request\n"
            f"for p in [{paths}]: urllib.request.urlopen('http://localhost:8000' + p, timeout=60).read()")
    compose("exec", "-T", "app", "python", "-c", code)


def env() -> None:
    fresh()
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        compose("exec", "-T", "app", "python", "-V").strip(),
        compose("exec", "-T", "db", "postgres", "--version").strip(),
        compose("exec", "-T", "redis", "redis-server", "--version").strip(),
        compose("run", "--rm", "-T", "k6", "version").strip(),
        *compose("exec", "-T", "app", "pip", "freeze").strip().splitlines(),
        "shared_buffers: " + psql("SHOW shared_buffers").strip(),   # Postgres's own cache
        "Redis maxmemory-policy: " + compose("exec", "-T", "redis", "redis-cli", "CONFIG", "GET", "maxmemory-policy").split()[-1],
        "rows: " + psql("SELECT (SELECT count(*) FROM rooms) || ' rooms, ' || (SELECT count(*) FROM bookings) "
                        "|| ' bookings, ' || (SELECT count(*) FROM prices) || ' prices'").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def compare() -> None:
    """The day view (20 different days) at the same open load: Postgres alone vs cache-aside. Interleaved rounds."""
    fresh()
    service(read="none")                     # a warm-up at the same load, not kept: Postgres, the app and k6 settle
    compose("run", "--rm", "-T", "-e", f"RATE={COMPARE_RATE}", "-e", "DURATION=10s", "k6", "run", "--no-color", "-q",
            "days.js")
    for n in range(1, ROUNDS + 1):
        for mode in ("none", "aside"):
            service(read=mode, ttl=60)
            measured(f"compare/round-{n}/{mode}", "days.js", {"RATE": COMPARE_RATE, "DURATION": f"{COMPARE_SECONDS}s"})


def stampede() -> None:
    """This week's view, cached for STAMPEDE_TTL seconds, STAMPEDE_RATE requests a second: no protection, then the
    fixes. Interleaved rounds."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode in STAMPEDE_MODES:
            service(read=mode, ttl=STAMPEDE_TTL)
            warm_path(STAMPEDE_PATH)
            measured(f"stampede/round-{n}/{mode}", "hot.js",
                     {"RATE": STAMPEDE_RATE, "DURATION": f"{STAMPEDE_SECONDS}s", "URL_PATH": STAMPEDE_PATH})


def hotkey() -> None:
    """A hot key (today's day view, HOT_RATE a second): how often does it reach Redis, without and with a copy in the
    service's own memory for 1 s? (Redis's own count of GET calls.)"""
    fresh()
    for name, local_ttl in (("no-local", 0), ("local-1s", 1)):
        service(read="aside", ttl=HOT_TTL, local_ttl=local_ttl)
        warm("11-09")
        measured(f"hotkey/{name}", "hot.js", {"RATE": HOT_RATE, "DURATION": f"{HOT_SECONDS}s"})


def jitter() -> None:
    """A cache warmer fills all 20 days at the same moment (POST /warm), each with the same TTL; then with every TTL
    spread by ± 20 %. 200 day views a second over the 20 days: when do the database's queries come?"""
    fresh()
    for j in (0, JITTER):
        service(read="aside", ttl=HOT_TTL, jitter=j)
        compose("exec", "-T", "app", "python", "-c",
                "import urllib.request; urllib.request.urlopen(urllib.request.Request("
                "'http://localhost:8000/warm', data=b'', method='POST'), timeout=60).read()")
        measured(f"jitter/jitter-{int(j * 100)}", "days.js", {"RATE": JITTER_RATE, "DURATION": f"{JITTER_SECONDS}s"})


def prices() -> None:
    """The change request: readers keep reading prices while an admin changes them. How stale can a read be?"""
    fresh()
    for name, (write, ttl) in PRICE_MODES.items():
        service(write=write, price_ttl=ttl)
        compose("run", "--rm", "-T", "driver", "python", "prices.py", "--name", f"prices/{name}",
                "--seconds", str(PRICE_SECONDS), "--rate", str(PRICE_RATE), "--readers", str(PRICE_READERS),
                "--every", str(PRICE_EVERY), save=f"prices/{name}.txt")
        save_json(f"prices/{name}-counts.json", {"service": get("/stats"), "dbStatements": db_stats(),
                                                 "redis": redis_info(), "settings": dict(current_env)})
        print(f"   prices/{name}: {get('/stats')['counts']}", flush=True)


def stale_sets(events: list) -> dict:
    """From the service's log of every price event [time, thread, what, room, version, seq], find each stale set: a
    reader's fill that Redis applied (seq: Redis's own order, see Recorder in service.py) after the writer's delete or
    write-through of a newer version. Nothing would ever fix that cached price but the next change or its TTL.
    Also keeps the story of the first one whose clock times agree with Redis's order (to draw it on a time line):
    the reader's query start, the writer's save(s) and delete(s) in between, the reader's fill."""
    writer = next(e[1] for e in events if e[2] == "saved")
    done: dict[str, int] = {}                    # room -> newest version deleted / written through, in Redis's order
    found, fills = [], 0
    for t, tid, what, room, v, seq in sorted((e for e in events if e[5] is not None), key=lambda e: e[5]):
        if tid == writer and what in ("deleted", "wrote"):
            done[room] = max(done.get(room, 0), v)
        elif tid != writer and what == "stored":
            fills += 1
            if v < done.get(room, 0):
                found.append((t, tid, room, v, seq, done[room]))
    story = None
    for t5, tid, room, v, seq, newer in found:
        reads = [e for e in events if e[1] == tid and e[2] == "read" and e[3] == room and e[4] == v and e[0] <= t5]
        if not reads:
            continue
        t2 = max(e[0] for e in reads)
        steps = sorted((e for e in events if e[3] == room and t2 <= e[0] <= t5 and
                        ((e[1] == tid and e[2] in ("read", "stored")) or
                         (e[1] == writer and e[2] in ("saved", "deleted", "wrote")))), key=lambda e: e[0])
        last_delete = max((e for e in steps if e[1] == writer and e[2] in ("deleted", "wrote")), key=lambda e: e[5],
                          default=None)
        if last_delete and last_delete[5] < seq and last_delete[0] < t5:  # the clock agrees with Redis's order
            story = {"room": room, "storedVersion": v, "newerVersion": newer,
                     "steps": [{"ms": round((e[0] - t2) * 1000, 3), "who": "writer" if e[1] == writer else "reader",
                                "what": e[2], "version": e[4], "seq": e[5]} for e in steps]}
            break
    return {"events": len(events), "readerFills": fills,
            "refused": sum(1 for e in events if e[2] == "refused"),
            "changes": sum(1 for e in events if e[2] == "saved"),
            "staleSets": len(found), "firstStory": story}


def race() -> None:
    """The stress test for the stale set: readers' fills racing the writer's deletes. Interleaved rounds."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for write in RACE_MODES:
            service(write=write, price_ttl=60, events=1)
            name = f"race/round-{n}/{write}"
            compose("run", "--rm", "-T", "driver", "python", "race.py", "--name", name, "--seconds", str(RACE_SECONDS),
                    "--readers", str(RACE_READERS), "--rooms", str(RACE_ROOMS), "--seed", str(n), save=f"{name}.txt")
            save_json(f"{name}-counts.json", {"service": get("/stats"), "settings": dict(current_env),
                                              "log": stale_sets(get("/events")["events"])})  # the raw log: ~5 MB, not kept
            print(f"   {name}: {get('/stats')['counts']}", flush=True)


def eviction() -> None:
    """Redis with less memory than the data: least recently used vs least frequently used, with and without a scan."""
    fresh()
    for seed in EVICTION_SEEDS:
        for scan in (False, True):
            for policy in ("allkeys-lru", "allkeys-lfu"):
                name = f"eviction/{'scan' if scan else 'zipf'}-{policy[8:]}-{seed}"
                compose("run", "--rm", "-T", "-e", f"MAXMEMORY={EVICTION_MAXMEMORY}", "driver", "python", "eviction.py",
                        "--name", name, "--policy", policy, "--seed", str(seed), *(["--scan"] if scan else []),
                        save=f"{name}.txt")
                print("   " + (RUNS / f"{name}.txt").read_text(encoding="utf-8").strip(), flush=True)


GROUPS = {"env": env, "compare": compare, "stampede": stampede, "hotkey": hotkey, "jitter": jitter,
          "prices": prices, "race": race, "eviction": eviction}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    args = a.parse_args()
    # Every folder is made here, by us, before any container writes: k6 runs as a non-root user and can't write
    # into a folder that a root container (the driver) made first.
    for folder in ("hotkey", "jitter", "prices", "eviction"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    for folder in ("compare", "stampede", "race"):
        for n in range(1, ROUNDS + 1):
            (RUNS / folder / f"round-{n}").mkdir(parents=True, exist_ok=True)
    try:
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            GROUPS[name]()
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2", check=False)
    print("done", flush=True)
