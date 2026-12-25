"""Runs every HLD14 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml (and hld03-app, built from HLD03's folder), and the
HLD01, HLD03 and HLD04 folders beside this one. Python 3.10+ on the host, standard library only.
    python run_experiments.py                  # everything (about 30 minutes)
    python run_experiments.py --only lag       # one group: env, replicas, lag, stale, monotonic, sync, stall, failover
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

ROUNDS = 3                     # timed runs are repeated, interleaved (a laptop pauses now and then)
# The change request: 95 % reads (the day view), 5 % writes, flat out, with 0, 1 and 2 read replicas
MIX_VUS, MIX_SECONDS, MIX_WRITE_PCT = 24, 20, 5
REPLICA_SETS = {"0": "", "1": "replica1", "2": "replica1,replica2"}
# Replication lag, per write: a probe write every 20 ms, watched on replica1; the write load: 4 writers, 100 bookings
# per transaction; "slow": replica1 limited to a quarter of a CPU (docker update --cpus), watched every 10 ms (a
# watcher asking every millisecond would take a good part of that quarter CPU itself)
LAG_SECONDS, LAG_WRITERS, LAG_BATCH, SLOW_CPUS = 20, 4, 100, 0.25
LAG_MODES = {"idle": {"writers": 0, "poll": 1}, "busy": {"writers": LAG_WRITERS, "poll": 1},
             "slow": {"writers": LAG_WRITERS, "poll": 10}}
# Stale reads: 1,000 people each save a booking and list their bookings straight away, while the write load runs;
# reads from the near replica, then from the far one (replica2, its changes 25 ms away), then the fixes, on the far one
STALE_TRIES, STALE_USERS, STALE_WRITERS = 1000, 4, LAG_WRITERS
STICKY_MS, WAIT_MS = 1000, 1000
STALE_MODES = {"near": {"READS": "replicas", "REPLICAS": "replica1"},
               "far": {"READS": "replicas", "REPLICAS": "replica2"},
               "sticky": {"READS": "sticky", "REPLICAS": "replica2"},
               "lsn": {"READS": "lsn", "REPLICAS": "replica2"},
               "remote-apply": {"READS": "replicas", "REPLICAS": "replica2", "WRITE_COMMIT": "remote_apply",
                                "standbys": "replica2"}}
# Monotonic reads: replica2 is 25 ms away (link); each person reads 5 times, 10 ms apart, from either replica
MONO_TRIES, MONO_READS, MONO_GAP_MS = 1000, 5, 10
MONO_MODES = ("replicas", "pinned")
# Synchronous replication: commits one after another, each its own transaction
SYNC_COUNT = 1000
SYNC_MODES = {"async": ("", "on"), "sync-near": ("replica1", "on"), "apply-near": ("replica1", "remote_apply"),
              "sync-far": ("replica2", "on")}
# Writes when the synchronous replica freezes: 4 writers for 12 s, replica1 paused from 4 s to 8 s
STALL_SECONDS, STALL_PAUSE, STALL_RESUME, STALL_WRITERS = 12, 4, 8, 4
STALL_MODES = {"first": "replica1", "any": "ANY 1 (replica1, replica2)"}
# Failover: 8 writers flat out; 3 s in, the primary is killed; a replica is promoted after 3 failed checks 100 ms
# apart. (synchronous_standby_names, the replica promoted, what dies): the near replica; the far one, when the
# primary's data center goes dark (the primary and its link to replica2 die together); the same, with replica2
# synchronous
FAILOVER_ROUNDS, FAILOVER_WRITERS, FAILOVER_KILL_AFTER = 5, 8, 3
FAILOVER_MODES = {"async-near": ("", "replica1", ("primary",)),
                  "async-far": ("", "replica2", ("primary", "link")),
                  "sync-far": ("replica2", "replica2", ("primary", "link"))}
DELAY_MS = 25                  # the link to replica2, each way
SERVICE_ENV = {"READS": "primary", "REPLICAS": "replica1,replica2", "STICKY_MS": str(STICKY_MS),
               "WAIT_MS": str(WAIT_MS), "WRITE_COMMIT": "on", "POOL": "4", "DELAY_MS": str(DELAY_MS)}
STACK = ("primary", "replica1", "replica2", "link", "app")
DAYS = ["11-02", "11-03", "11-04", "11-05", "11-06", "11-09", "11-10", "11-11", "11-12", "11-13",
        "11-16", "11-17", "11-18", "11-19", "11-20", "11-23", "11-24", "11-25", "11-26", "11-27"]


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
lanes = iter(range(1, 100))    # every driver run on a stack books in its own lane (slots never clash)


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, env=current_env, **kw)


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def psql(sql: str, on: str = "primary") -> str:
    return compose("exec", "-T", on, "psql", "-qtAU", "postgres", "-d", "booking", "-F", "\t", "-c", sql)


def get(path: str) -> dict:
    """GET a JSON answer from our service, from inside its container (nothing is published to the host)."""
    code = ("import urllib.request, sys; "
            f"sys.stdout.write(urllib.request.urlopen('http://localhost:8000{path}', timeout=60).read().decode())")
    return json.loads(compose("exec", "-T", "app", "python", "-c", code))


def cpu_s(service_name: str) -> float:
    """CPU seconds a container has used so far (its cgroup's own count)."""
    out = compose("exec", "-T", service_name, "cat", "/sys/fs/cgroup/cpu.stat")
    return int(next(l.split()[1] for l in out.splitlines() if l.startswith("usage_usec"))) / 1e6


def container(service_name: str) -> str:
    return compose("ps", "-q", service_name).strip()


def caught_up() -> None:
    """Wait until both replicas have replayed everything the primary has written."""
    for _ in range(600):
        rows = psql("SELECT application_name, pg_current_wal_lsn() = replay_lsn FROM pg_stat_replication")
        states = dict(l.split("\t") for l in rows.splitlines() if l.strip())
        if states.get("replica1") == "t" and states.get("replica2") == "t":
            return
        time.sleep(0.2)
    raise SystemExit(f"replicas never caught up: {rows}")


def service(**settings) -> None:
    """(Re)start our service with these settings."""
    current_env.clear()
    current_env.update(SERVICE_ENV, **{k.upper(): str(v) for k, v in settings.items()})
    compose("up", "-d", "--wait", "--force-recreate", "--no-deps", "app")
    time.sleep(0.5)


def standbys(names: str) -> None:
    """Which replica(s) the primary waits for before it says "done" (empty: none, asynchronous replication)."""
    psql(f"ALTER SYSTEM SET synchronous_standby_names = '{names}'")
    psql("SELECT pg_reload_conf()")
    want = {"": "async", "replica1": "sync", "replica2": "sync"}.get(names, "quorum")
    for _ in range(100):
        rows = psql("SELECT application_name, sync_state FROM pg_stat_replication")
        states = dict(l.split("\t") for l in rows.splitlines() if l.strip())
        if (names in ("", ) and set(states.values()) == {"async"}) or \
                (names in ("replica1", "replica2") and states.get(names) == "sync") or \
                (want == "quorum" and set(states.values()) == {"quorum"}):
            return
        time.sleep(0.1)
    raise SystemExit(f"standbys {names!r} never took: {rows}")


def fresh() -> None:
    """A fresh stack: an empty primary seeded with HLD04's busy office, two replicas copied from it."""
    global lanes
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    current_env.clear()
    current_env.update(SERVICE_ENV)
    compose("up", "-d", "--wait", *STACK)
    psql("VACUUM ANALYZE")                   # the seed has just been loaded: settle the tables and their statistics
    caught_up()
    lanes = iter(range(1, 100))


def driver(script: str, *args: str, save: str | None = None) -> str:
    return compose("run", "--rm", "-T", "driver", "python", script, *args, save=save)


def k6_requests(name: str) -> None:
    """Every request of a k6 run from its raw rows: (start, unix seconds; ms; status; kind). Saved as
    <name>-requests.csv; k6's raw file (many MB) is deleted."""
    raw = RUNS / f"{name}.csv"
    rows = []
    with open(raw, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration":
                ms = float(r["metric_value"])
                kind = "write" if r["method"] == "POST" else "read"
                rows.append(((int(r["timestamp"]) - ms) / 1000, ms, int(r["status"] or 0), kind))
    rows.sort()
    with open(RUNS / f"{name}-requests.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["start_unix", "ms", "status", "kind"])
        w.writerows((f"{s:.4f}", round(ms, 3), st, k) for s, ms, st, k in rows)
    raw.unlink()


def env() -> None:
    fresh()
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        compose("exec", "-T", "app", "python", "-V").strip(),
        compose("exec", "-T", "primary", "postgres", "--version").strip(),
        compose("run", "--rm", "-T", "k6", "version").strip(),
        *compose("exec", "-T", "app", "pip", "freeze").strip().splitlines(),
        *("primary " + l for l in psql(
            "SELECT name || ' = ' || setting FROM pg_settings WHERE name IN ('wal_level', 'max_wal_senders', "
            "'hot_standby', 'synchronous_commit', 'synchronous_standby_names', 'shared_buffers', 'fsync', "
            "'max_standby_streaming_delay') ORDER BY name").splitlines()),
        *("replication " + l.replace("\t", " | ") for l in psql(
            "SELECT application_name, state, sync_state, client_addr FROM pg_stat_replication "
            "ORDER BY application_name").splitlines()),
        "replica1 in recovery: " + psql("SELECT pg_is_in_recovery()", on="replica1").strip(),
        "replica2 primary_conninfo host: " + psql(
            "SELECT regexp_replace(setting, '.*host=([a-z0-9]+).*', '\\1') FROM pg_settings "
            "WHERE name = 'primary_conninfo'", on="replica2").strip(),
        "rows: " + psql("SELECT (SELECT count(*) FROM rooms) || ' rooms, ' || (SELECT count(*) FROM bookings) "
                        "|| ' bookings'").strip(),
        f"link: {DELAY_MS} ms each way to replica2",
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


# ---------------------------------------------------------------- the change request: read replicas
def replicas() -> None:
    """95 % reads, 5 % writes, flat out: reads on the primary (0 replicas), then spread over 1 and 2 replicas;
    every write on the primary. Interleaved rounds."""
    fresh()
    service(reads="replicas", replicas="replica1,replica2")  # a warm-up on every server, not kept
    compose("run", "--rm", "-T", "-e", f"VUS={MIX_VUS}", "-e", "DURATION=8s", "-e", f"LANE={next(lanes)}",
            "k6", "run", "--no-color", "-q", "mix.js")
    service(reads="primary")
    compose("run", "--rm", "-T", "-e", f"VUS={MIX_VUS}", "-e", "DURATION=5s", "-e", f"LANE={next(lanes)}",
            "k6", "run", "--no-color", "-q", "mix.js")
    for n in range(1, ROUNDS + 1):
        for count, names in REPLICA_SETS.items():
            service(reads="replicas" if names else "primary", replicas=names)
            name = f"replicas/round-{n}/{count}"
            cpu0 = {s: cpu_s(s) for s in ("primary", "replica1", "replica2", "app")}
            t0 = time.time()
            compose("run", "--rm", "-T", "-e", f"VUS={MIX_VUS}", "-e", f"DURATION={MIX_SECONDS}s",
                    "-e", f"WRITE_PCT={MIX_WRITE_PCT}", "-e", f"LANE={next(lanes)}", "-e",
                    "K6_CSV_TIME_FORMAT=unix_milli", "k6", "run", "--no-color", "-q",
                    f"--summary-export=/runs/{name}.json", f"--out=csv=/runs/{name}.csv", "mix.js",
                    save=f"{name}.txt")
            wall = time.time() - t0
            cpu1 = {s: cpu_s(s) for s in cpu0}
            k6_requests(name)
            save_json(f"{name}-counts.json", {"service": get("/stats"), "wallS": round(wall, 3),
                                              "cpuS": {s: round(cpu1[s] - cpu0[s], 3) for s in cpu0},
                                              "settings": dict(current_env)})
            print(f"   {name}: {get('/stats')['byServer']}", flush=True)


# ---------------------------------------------------------------- replication lag
def lag() -> None:
    """A write on the primary, then: how long until replica1 shows it? Idle, under the write load, and under the
    write load with replica1 cut to a quarter of a CPU. Interleaved rounds."""
    fresh()
    replica1 = container("replica1")
    for n in range(1, ROUNDS + 1):
        for mode, m in LAG_MODES.items():
            if mode == "slow":
                run("docker", "update", "--cpus", str(SLOW_CPUS), replica1)
            try:
                driver("lag.py", "--name", f"lag/round-{n}/{mode}", "--seconds", str(LAG_SECONDS),
                       "--writers", str(m["writers"]), "--batch", str(LAG_BATCH), "--poll-ms", str(m["poll"]),
                       "--replica", "replica1", "--lane", str(next(lanes)), save=f"lag/round-{n}/{mode}.txt")
            finally:
                if mode == "slow":
                    run("docker", "update", "--cpus", "1", replica1)
            caught_up()
            print("   " + (RUNS / f"lag/round-{n}/{mode}.txt").read_text(encoding="utf-8").strip(), flush=True)


# ---------------------------------------------------------------- stale reads and read-your-writes
def stale() -> None:
    """Save, then read straight away, under the write load: from the near replica, from the far one, then three
    fixes (on the far one)."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode, m in STALE_MODES.items():
            standbys(m.get("standbys", ""))
            service(reads=m["READS"], replicas=m["REPLICAS"], write_commit=m.get("WRITE_COMMIT", "on"))
            name = f"stale/round-{n}/{mode}"
            driver("stale.py", "--name", name, "--tries", str(STALE_TRIES), "--users", str(STALE_USERS),
                   "--writers", str(STALE_WRITERS), "--batch", str(LAG_BATCH), "--lane", str(next(lanes)),
                   save=f"{name}.txt")
            save_json(f"{name}-counts.json", {"service": get("/stats"), "settings": dict(current_env)})
            caught_up()
            print("   " + (RUNS / f"{name}.txt").read_text(encoding="utf-8").strip(), flush=True)
    standbys("")


def monotonic() -> None:
    """Two replicas, one far away: a person's reads spread over both, then pinned to one."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode in MONO_MODES:
            service(reads=mode, replicas="replica1,replica2")
            name = f"monotonic/round-{n}/{mode}"
            driver("stale.py", "--name", name, "--tries", str(MONO_TRIES), "--users", str(STALE_USERS),
                   "--reads", str(MONO_READS), "--gap-ms", str(MONO_GAP_MS), "--lane", str(next(lanes)),
                   save=f"{name}.txt")
            save_json(f"{name}-counts.json", {"service": get("/stats"), "settings": dict(current_env)})
            print("   " + (RUNS / f"{name}.txt").read_text(encoding="utf-8").strip(), flush=True)


# ---------------------------------------------------------------- synchronous replication
def sync() -> None:
    """What a commit costs: asynchronous, synchronous with the near replica (flushed, applied), with the far one."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode, (names, commit) in SYNC_MODES.items():
            standbys(names)
            name = f"sync/round-{n}/{mode}"
            driver("commits.py", "--name", name, "--commit", commit, "--count", str(SYNC_COUNT),
                   "--lane", str(next(lanes)), save=f"{name}.txt")
            print("   " + (RUNS / f"{name}.txt").read_text(encoding="utf-8").strip(), flush=True)
    standbys("")


def stall() -> None:
    """The synchronous replica freezes (docker pause) for 4 s: with only replica1 named, every write waits; with
    ANY 1 (replica1, replica2), replica2's answer is enough."""
    for mode, names in STALL_MODES.items():
        fresh()
        standbys(names)
        name = f"stall/{mode}"
        args = ["docker", "compose", "run", "--rm", "-T", "driver", "python", "-u", "commits.py", "--name", name,
                "--threads", str(STALL_WRITERS), "--seconds", str(STALL_SECONDS), "--lane", str(next(lanes))]
        p = subprocess.Popen(args, cwd=HERE, env={**os.environ, **current_env}, stdout=subprocess.PIPE, text=True,
                             encoding="utf-8")
        assert p.stdout.readline().strip() == "ready"
        t0 = time.time()
        replica1 = container("replica1")
        time.sleep(max(0.0, t0 + STALL_PAUSE - time.time()))
        run("docker", "pause", replica1)
        paused = time.time() - t0
        time.sleep(max(0.0, t0 + STALL_RESUME - time.time()))
        run("docker", "unpause", replica1)
        resumed = time.time() - t0
        out = p.stdout.read()
        p.wait()
        (RUNS / f"{name}.txt").write_text(out, encoding="utf-8", newline="\n")
        save_json(f"{name}-host.json", {"pausedAtS": round(paused, 3), "resumedAtS": round(resumed, 3),
                                        "note": "seconds after the driver printed ready (host clock)"})
        print(f"   {name}: paused {paused:.2f} s, resumed {resumed:.2f} s; {out.strip()}", flush=True)


# ---------------------------------------------------------------- failover
def failover() -> None:
    """Kill the primary (SIGKILL) under a write load and promote a replica: the near one; the far one with its link
    cut at the same moment (asynchronous, then synchronous); 5 rounds each, interleaved, every round on a fresh stack.
    After a round that lost bookings, the old primary is started again: does it still have them?"""
    for n in range(1, FAILOVER_ROUNDS + 1):
        for mode, (names, promote, kill) in FAILOVER_MODES.items():
            fresh()
            standbys(names)
            name = f"failover/{mode}-{n}"
            args = ["docker", "compose", "run", "--rm", "-T", "driver", "python", "-u", "failover.py", "--name", name,
                    "--writers", str(FAILOVER_WRITERS), "--promote", promote, "--lane", str(next(lanes))]
            p = subprocess.Popen(args, cwd=HERE, env={**os.environ, **current_env}, stdout=subprocess.PIPE,
                                 text=True, encoding="utf-8")
            assert p.stdout.readline().strip() == "ready"
            time.sleep(FAILOVER_KILL_AFTER)
            compose("kill", "-s", "SIGKILL", *kill)
            out = p.stdout.read()
            p.wait()
            (RUNS / f"{name}.txt").write_text(out, encoding="utf-8", newline="\n")
            result = json.loads((RUNS / f"{name}.json").read_text(encoding="utf-8"))
            if result["lostNames"]:
                compose("start", "primary")              # the old primary comes back, alone, on its own disk
                for _ in range(100):
                    p = subprocess.run(["docker", "compose", "exec", "-T", "primary", "psql", "-qtAU", "postgres",
                                        "-d", "booking", "-c", "SELECT 1"], cwd=HERE, capture_output=True,
                                       env={**os.environ, **current_env})
                    if p.returncode == 0:
                        break
                    time.sleep(0.3)
                names_sql = ",".join(f"'{x}'" for x in result["lostNames"])
                has = int(psql(f"SELECT count(*) FROM bookings WHERE booked_by IN ({names_sql})").strip())
                recovery = psql("SELECT pg_is_in_recovery()").strip()
                save_json(f"{name}-old-primary.json", {"lost": len(result["lostNames"]), "oldPrimaryHas": has,
                                                        "oldPrimaryInRecovery": recovery})
                print(f"   {name}: the old primary has {has} of the {len(result['lostNames'])} lost bookings "
                      f"(in recovery: {recovery})", flush=True)
            print("   " + out.strip(), flush=True)


GROUPS = {"env": env, "replicas": replicas, "lag": lag, "stale": stale, "monotonic": monotonic, "sync": sync,
          "stall": stall, "failover": failover}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    args = a.parse_args()
    # Every folder is made here, by us, before any container writes: k6 runs as a non-root user and can't write
    # into a folder that a root container (the driver) made first.
    for folder in ("stall", "failover"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    for folder in ("replicas", "lag", "stale", "monotonic", "sync"):
        for n in range(1, ROUNDS + 1):
            (RUNS / folder / f"round-{n}").mkdir(parents=True, exist_ok=True)
    try:
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            GROUPS[name]()
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2", check=False)
    print("done", flush=True)
