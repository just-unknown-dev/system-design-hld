"""Runs every HLD15 experiment against the real stack (four Postgres shards + the app's router) and saves each
output in runs/.

Needs Docker (Compose v2), the Postgres image pinned in compose.yaml and hld01-app (HLD01's image, built from HLD01's
folder: docker compose build base01). Python 3.10+ on the host, standard library only.
    python run_experiments.py                       # everything (about 25 minutes)
    python run_experiments.py --only skew           # one group: env, ceiling, skew, scatter, double, reshard
Every timed run is repeated ROUNDS times, interleaved (round 1 of every setup, then round 2, ...), because a laptop
pauses now and then; every run starts from the same 200,000 bookings, freshly loaded, and the same seeded requests.
"""
import argparse
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"

ROUNDS = 3
# Why shard: how many bookings a second can the setup take? Closed load (each user books again the moment the last
# booking is answered), bookings only. One server; four shards split by the booking's date; four split by customer.
CEILING_USERS, CEILING_SECONDS, CEILING = 64, 15, ("one", "range", "hash")
# The hot customer: the usual mix (half bookings, 40 % "this room today", 10 % "our week") at a steady open load,
# before (base) and after (skew) one customer grows to 40 % of all traffic, then the two fixes.
SKEW_RATE, SKEW_SECONDS = 9500, 30
SKEW = {"base-hash": ("hash", "base"), "skew-hash": ("hash", "skew"),
        "skew-directory": ("directory", "skew"), "skew-split": ("split", "skew")}
# The shard key decides what stays together: by customer vs by the booking's own ID (reads must ask every shard)
SCATTER_RATE, SCATTER_SECONDS, SCATTER = 4000, 30, ("hash", "booking")
DOUBLE_PAIRS, DOUBLE_SEEDS, DOUBLE = 100, (1, 2, 3), ("hash", "booking")


def run(*args: str, save: str | None = None, check: bool = True, stdin: str | None = None) -> str:
    """Run a command in this folder; optionally save its own output (stdout) under runs/."""
    p = subprocess.run(args, cwd=HERE, capture_output=True, text=True, encoding="utf-8", input=stdin)
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, **kw)


def app(*args: str, **kw) -> str:
    """A Python script of ours (load/*.py), run in the app container."""
    return compose("exec", "-T", "app", "python", *args, **kw)


def psql(shard: int, sql: str) -> str:
    return compose("exec", "-T", f"shard-{shard}", "psql", "-qtAU", "postgres", "-d", "booking", "-c", sql).strip()


def save_text(name: str, text: str) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


seeded: set = set()


def seed(strategy: str, traffic: str = "base") -> None:
    """Empty the four shards and load the same 200,000 bookings, each where the router puts it. The first load of
    each (strategy, traffic) is saved (rows per shard); the rows are the same every time."""
    key = f"{strategy}-{traffic}"
    name = [] if key in seeded else ["--name", f"seed/{key}"]
    app("seed.py", "--strategy", strategy, "--traffic", traffic, *name)
    seeded.add(key)


def drive(name: str, strategy: str, traffic: str, *load: str) -> None:
    out = app("driver.py", "--name", name, "--strategy", strategy, "--traffic", traffic, *load)
    print("   " + out.strip(), flush=True)


def up() -> None:
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    compose("up", "-d", "--wait")


def env() -> None:
    up()
    siblings = compose("exec", "-T", "app", "sh", "-c", "for c in $(seq 0 23); do d=/sys/devices/system/cpu/cpu$c/topology; "
                       "printf 'cpu%s core %s threads %s; ' $c $(cat $d/core_id) $(cat $d/thread_siblings_list); done")
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        "Docker VM CPU topology: " + siblings.strip(),
        app("-V").strip(),
        compose("exec", "-T", "shard-1", "postgres", "--version").strip(),
        *compose("exec", "-T", "app", "pip", "freeze").strip().splitlines(),
        "shards: " + ", ".join(f"shard-{s} cpuset " + run("docker", "inspect", "--format", "{{.HostConfig.CpusetCpus}} "
                                                          "memory {{.HostConfig.Memory}}", f"hld15-shard-{s}-1").strip()
                               for s in range(1, 5)),
        "app: cpuset " + run("docker", "inspect", "--format", "{{.HostConfig.CpusetCpus}} memory {{.HostConfig.Memory}}",
                             "hld15-app-1").strip(),
        "shared_buffers " + psql(1, "SHOW shared_buffers") + ", max_connections " + psql(1, "SHOW max_connections")
        + ", autovacuum " + psql(1, "SHOW autovacuum"),
    ]
    save_text("env/environment.txt", "\n".join(lines) + "\n")
    # Partitioning inside one server (Postgres's own), for comparison: all 200,000 bookings on shard-1
    seed("one")
    sql = (HERE / "db" / "partitions.sql").read_text(encoding="utf-8")
    compose("exec", "-T", "shard-1", "psql", "-U", "postgres", "-d", "booking", "-e", "-v", "ON_ERROR_STOP=1",
            save="env/partitions.txt", stdin=sql)


def ceiling() -> None:
    up()
    for n in range(1, ROUNDS + 1):
        for strategy in CEILING:
            seed(strategy)
            drive(f"ceiling/round-{n}/{strategy}", strategy, "base", "--users", str(CEILING_USERS),
                  "--seconds", str(CEILING_SECONDS), "--mix", "book=1")


def skew() -> None:
    up()
    for n in range(1, ROUNDS + 1):
        for name, (strategy, traffic) in SKEW.items():
            seed(strategy, traffic)
            drive(f"skew/round-{n}/{name}", strategy, traffic, "--rate", str(SKEW_RATE), "--seconds", str(SKEW_SECONDS))


def scatter() -> None:
    up()
    for n in range(1, ROUNDS + 1):
        for strategy in SCATTER:
            seed(strategy)
            drive(f"scatter/round-{n}/{strategy}", strategy, "base", "--rate", str(SCATTER_RATE),
                  "--seconds", str(SCATTER_SECONDS))


def double() -> None:
    """Pairs of overlapping bookings of one room: does a shard still stop the second one?"""
    up()
    for strategy in DOUBLE:
        for s in DOUBLE_SEEDS:
            seed(strategy)                   # every seed starts from the same 200,000 bookings
            out = app("double.py", "--strategy", strategy, "--pairs", str(DOUBLE_PAIRS), "--seed", str(s),
                      "--name", f"double/{strategy}-seed-{s}")
            print("   " + out.strip(), flush=True)


def reshard() -> None:
    """A fifth shard under hash % N: which bookings would have to move? (Counted on the real rows; nothing moves.)"""
    up()
    for traffic in ("base", "skew"):
        seed("hash", traffic)
        print("   " + app("reshard.py", "--name", f"reshard/{traffic}").strip()[:200], flush=True)


GROUPS = {"env": env, "ceiling": ceiling, "skew": skew, "scatter": scatter, "double": double, "reshard": reshard}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    args = a.parse_args()
    # every folder is made here, before a container writes into it
    for folder in ("env", "seed", "double", "reshard"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    for folder in ("ceiling", "skew", "scatter"):
        for n in range(1, ROUNDS + 1):
            (RUNS / folder / f"round-{n}").mkdir(parents=True, exist_ok=True)
    try:
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            t0 = time.time()
            GROUPS[name]()
            print(f"   ({time.time() - t0:.0f} s)", flush=True)
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2", check=False)
    print("done", flush=True)
