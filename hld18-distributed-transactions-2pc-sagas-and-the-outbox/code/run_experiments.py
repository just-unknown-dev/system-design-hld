"""Runs every HLD18 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml, hld01-app (built from HLD01's folder: `docker compose
build base01`) and ours (`docker compose build deposits`). Python 3.10+ on the host, standard library only.
    python run_experiments.py                  # everything (about 20 minutes)
    python run_experiments.py --only dual      # one group: env, twopc, saga, dual, outbox, choreo
"""
import argparse
import json
import os
import subprocess
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"

SEEDS = (1, 2, 3)              # every chaos run three times, with different (seeded) kill moments
BENCH_ROUNDS, BENCH_OPS = 3, 500   # two-phase commit timed: 3 interleaved rounds of 500 bookings per way
RESTART_AFTER_S = 20           # the blocking demo: Postgres A is restarted this long after the coordinator died ...
RESOLVE_AFTER_S = 60           # ... and the prepared transaction is resolved by hand this long after it was made
SAGA_REQUESTS = 1000           # booking requests per saga run (the orchestrator is killed at random meanwhile)
DUAL_KILLS = 100               # the dual write: the writer killed this many times per run
OUTBOX_KILLS = 100             # the outbox: the writer and the relay killed this many times each (then the consumers)
CHOREO_KILLS = 60              # the choreographed saga: each of its five processes killed this many times
MAX_LIFE_S = 0.5               # a process works for a random 0–0.5 s after it says "ready", then it's killed (chaos.py)

current_env = {"MAX_PREPARED": "10"}


def run(*args: str, save: str | None = None, check: bool = True, env: dict | None = None) -> str:
    """Run a command in this folder; optionally save its own output (stdout) under runs/."""
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **current_env, **(env or {})}, capture_output=True,
                       text=True, encoding="utf-8")
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, **kw)


def lab(*args: str, **kw) -> str:
    """Run one experiment in the lab container (it writes its own JSON into runs/)."""
    if args[0] == "chaos.py":
        args = (*args, "--max-life", str(MAX_LIFE_S))
    out = compose("run", "--rm", "-T", "lab", "python", *args, **kw)
    print("   " + out.strip().splitlines()[-1] if out.strip() else "", flush=True)
    return out


def psql(db: str, query: str) -> str:
    name = "bookings" if db == "bookings-db" else "deposits"
    return compose("exec", "-T", db, "psql", "-qtAU", "postgres", "-d", name, "-F", "\t", "-c", query)


def fresh(max_prepared: int = 10) -> None:
    """A fresh stack: both databases empty (just their schema), a new Kafka broker, the deposits service."""
    compose("down", "-v", "--remove-orphans", "--timeout", "5")
    current_env["MAX_PREPARED"] = str(max_prepared)
    compose("up", "-d", "--wait", "bookings-db", "deposits-db", "kafka", "deposits")


def reset() -> None:
    """Empty every table between runs (Kafka topics are per run: they carry the run's name)."""
    psql("bookings-db", "TRUNCATE bookings, outbox, sagas, coordinator_log, local_deposits;"
                        " SELECT setval('request_seq', 1, false)")
    psql("deposits-db", "TRUNCATE deposits, processed_events, outbox")


def env() -> None:
    fresh()
    kafka_version = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--version").strip()
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        compose("run", "--rm", "-T", "lab", "python", "-V").strip(),
        compose("exec", "-T", "bookings-db", "postgres", "--version").strip(),
        "Kafka " + kafka_version.splitlines()[-1],
        "confluent-kafka " + compose("run", "--rm", "-T", "lab", "python", "-c",
                                     "import confluent_kafka as k; print(k.version(), 'librdkafka', k.libversion()[0])").strip(),
        *compose("run", "--rm", "-T", "lab", "pip", "freeze").strip().splitlines(),
        "max_prepared_transactions: " + psql("bookings-db", "SHOW max_prepared_transactions").strip(),
        "lock_timeout: " + psql("bookings-db", "SHOW lock_timeout").strip(),
        "synchronous_commit: " + psql("bookings-db", "SHOW synchronous_commit").strip(),
        "rooms: " + psql("bookings-db", "SELECT count(*) FROM rooms").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def twopc() -> None:
    """Two-phase commit: Postgres's default (off), the cost of 2PC (timed), and the blocking problem."""
    fresh(max_prepared=0)                               # as Postgres ships
    lab("twopc.py", "disabled", "--out", "/runs/twopc/disabled.json")
    current_env["MAX_PREPARED"] = "10"                  # switch it on: the same databases, restarted with it
    compose("up", "-d", "--wait", "--force-recreate", "bookings-db", "deposits-db", "deposits")
    lab("twopc.py", "bench", "--rounds", str(BENCH_ROUNDS), "--ops", str(BENCH_OPS), "--out", "/runs/twopc/bench.json")
    reset()
    # The blocking demo: the lab kills its coordinator after both databases prepared; we restart Postgres A meanwhile
    p = subprocess.Popen(["docker", "compose", "run", "--rm", "-T", "lab", "python", "twopc.py", "block",
                          "--resolve-after", str(RESOLVE_AFTER_S), "--out", "/runs/twopc/block.json"],
                         cwd=HERE, env={**os.environ, **current_env}, stdout=subprocess.PIPE, text=True)
    host = {"restartAfterS": RESTART_AFTER_S}
    for line in p.stdout:
        if line.strip() == "prepared":
            t = time.time()
            time.sleep(RESTART_AFTER_S)
            host["restartStartS"] = round(time.time() - t, 3)     # after "prepared"
            compose("restart", "bookings-db")
            host["restartEndS"] = round(time.time() - t, 3)
            break
    rest = p.stdout.read()
    p.wait()
    print("   " + rest.strip().splitlines()[-1] if rest.strip() else "", flush=True)
    (RUNS / "twopc" / "block-host.json").write_text(json.dumps(host, indent=1) + "\n", encoding="utf-8", newline="\n")


def saga() -> None:
    """The orchestrated saga, killed at random: no compensation, compensation in memory, a saga log + recovery."""
    fresh()
    for seed in SEEDS:
        for mode in ("none", "compensate", "saga"):
            reset()
            lab("chaos.py", "saga", "--mode", mode, "--seed", str(seed), "--requests", str(SAGA_REQUESTS),
                "--out", f"/runs/saga/{mode}-{seed}.json")


def dual() -> None:
    """The dual write, killed at random: save then publish, and publish then save."""
    fresh()
    for seed in SEEDS:
        for mode in ("db-first", "kafka-first"):
            reset()
            lab("chaos.py", "dual", "--mode", mode, "--seed", str(seed), "--kills", str(DUAL_KILLS),
                "--out", f"/runs/dual/{mode}-{seed}.json")


def outbox() -> None:
    """The transactional outbox, the writer and the relay killed at random; then a naive and an idempotent
    consumer of what it published, killed at random too."""
    fresh()
    for seed in SEEDS:
        reset()
        lab("chaos.py", "outbox", "--seed", str(seed), "--kills", str(OUTBOX_KILLS), "--out", f"/runs/outbox/seed-{seed}.json")


def choreo() -> None:
    """The choreographed saga (outboxes + idempotent consumers on both sides), all five processes killed at random."""
    fresh()
    for seed in SEEDS:
        reset()
        lab("chaos.py", "choreo", "--seed", str(seed), "--kills", str(CHOREO_KILLS), "--out", f"/runs/choreo/seed-{seed}.json")


GROUPS = {"env": env, "twopc": twopc, "saga": saga, "dual": dual, "outbox": outbox, "choreo": choreo}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    args = a.parse_args()
    for folder in ("twopc", "saga", "dual", "outbox", "choreo"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    try:
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            GROUPS[name]()
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "5", check=False)
    print(f"done {time.strftime('%H:%M:%S')}", flush=True)
