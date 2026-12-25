"""Runs every HLD13 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml (and hld03-app, built from HLD03's folder), and the
HLD01 and HLD03 folders beside this one. Python 3.10+ on the host, standard library only.
    python run_experiments.py                    # everything (about 5 minutes, 2 of them loading the data)
    python run_experiments.py --only patterns    # some groups: env, load, sample, patterns, rename, search, btree, acid, lsm
Every run starts a fresh stack, loads the same million bookings into Postgres, MongoDB and Redis, and deletes it all
at the end (docker compose down -v).
"""
import argparse
import json
import os
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
ROUNDS = 3                     # timed runs are repeated, interleaved (a laptop pauses now and then)


def run(*args: str, save: str | None = None, check: bool = True) -> str:
    """Run a command in this folder; optionally save its output (stdout) under runs/."""
    p = subprocess.run(args, cwd=HERE, capture_output=True, text=True, encoding="utf-8")
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, **kw)


def driver(*args: str, **kw) -> str:
    """Run one of our scripts (app/*.py) in the driver container, next to the three stores."""
    return compose("run", "--rm", "-T", "driver", "python", *args, **kw)


def up() -> None:
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    compose("up", "-d", "--wait", "postgres", "mongo", "redis")
    t = time.time()
    out = driver("load.py")                    # the same rows into all three stores
    print(f"   loaded in {time.time() - t:.0f} s", flush=True)
    return json.loads(out.strip().splitlines()[-1])


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def env(loaded: dict) -> None:
    psql = lambda sql: compose("exec", "-T", "postgres", "psql", "-qtAU", "postgres", "-d", "booking", "-c", sql).strip()
    mongosh = lambda js: compose("exec", "-T", "mongo", "mongosh", "--quiet", "--eval", js).strip()
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        compose("run", "--rm", "-T", "driver", "python", "-V").strip(),
        compose("exec", "-T", "postgres", "postgres", "--version").strip(),
        "mongod " + mongosh("db.version()"),
        compose("exec", "-T", "redis", "redis-server", "--version").strip(),
        *compose("run", "--rm", "-T", "driver", "pip", "freeze").strip().splitlines(),
        "Postgres shared_buffers: " + psql("SHOW shared_buffers"),
        "MongoDB WiredTiger cache bytes: " + mongosh("db.serverStatus().wiredTiger.cache['maximum bytes configured']"),
        "MongoDB storage engine: " + mongosh("db.serverStatus().storageEngine.name"),
        "Redis modules: " + " ".join(compose("exec", "-T", "redis", "redis-cli", "MODULE", "LIST").split()),
        "rows: " + psql("SELECT (SELECT count(*) FROM rooms) || ' rooms, ' || (SELECT count(*) FROM users) || "
                        "' users, ' || (SELECT count(*) FROM bookings) || ' bookings'"),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def load(loaded: dict) -> None:
    save_json("load/load.json", loaded)       # load times and every store's own size count


def patterns(_):
    driver("patterns.py", "--rounds", str(ROUNDS), "--out", "/runs/patterns", save="patterns/log.txt")


def rename(_):
    driver("rename.py", "--rounds", str(ROUNDS), "--out", "/runs/rename", save="rename/log.txt")


def search(_):
    driver("search.py", "--rounds", str(ROUNDS), "--out", "/runs/search", save="search/log.txt")


def btree(_):
    driver("btree.py", "--rounds", str(ROUNDS), "--out", "/runs/btree", save="btree/log.txt")


def acid(_):
    driver("acid.py", "--out", "/runs/acid", save="acid/log.txt")


def lsm(_):
    driver("lsm_model.py", "--out", "/runs/lsm", save="lsm/log.txt")


def sample(_):
    driver("sample.py", "--out", "/runs/sample", save="sample/log.txt")


def redis_split(_):
    driver("redis_split.py", "--rounds", str(ROUNDS), "--out", "/runs/search", save="search/redis-split-log.txt")


# patterns and rename before search (search adds indexes and tables), btree and acid after
GROUPS = {"env": env, "load": load, "sample": sample, "patterns": patterns, "rename": rename, "search": search,
          "btree": btree, "acid": acid, "lsm": lsm, "redis-split": redis_split}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    args = a.parse_args()
    for folder in ("load", "sample", "patterns", "rename", "search", "btree", "acid", "lsm"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    failed = []
    try:
        print(f"== up + load {time.strftime('%H:%M:%S')}", flush=True)
        loaded = up()
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            try:
                GROUPS[name](loaded)
            except SystemExit as e:               # one part failing doesn't stop the others; it's reported at the end
                failed.append(name)
                print(f"   {name} FAILED: {str(e)[-3000:]}", flush=True)
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2", check=False)
    print(f"done {time.strftime('%H:%M:%S')}" + (f"; failed: {' '.join(failed)}" if failed else ""), flush=True)
    raise SystemExit(1 if failed else 0)
