"""Runs every HLD05 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml, and HLD01's folder beside this one (its schema, and its
image hld01-app, which ours builds on). Standard library only. Takes about 15 minutes.
    python run_experiments.py                       # everything
    python run_experiments.py --only retry,scroll   # some parts: build, env, shapes, retry, race, scroll, deep, wire, screen
"""
import argparse
import os
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
SEEDS = (1, 2, 3)   # the flaky network's draws (retry) and the office's plan (scroll): three of each, for the spread
ACTIONS = 1000      # actions a retry run makes
RACE_PAIRS, RACE_ROUNDS = 500, 3
SCROLL_PAGES = 25


def run(*args: str, save: str | None = None, check: bool = True, env: dict | None = None) -> str:
    """Run a command in this folder; optionally save its output under runs/."""
    p = subprocess.run(args, cwd=HERE, capture_output=True, text=True, encoding="utf-8", env={**os.environ, **(env or {})})
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout + p.stderr, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, **kw)


def fresh(*services: str) -> None:
    """A fresh stack: an empty database with the office's bookings, and the services asked for."""
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    compose("up", "-d", "--wait", *services)
    time.sleep(2)


def client(script: str, *args: str, log: str) -> str:
    out = compose("run", "--rm", "-T", "client", "python", script, *args, save=log)
    print("   " + "\n   ".join(out.strip().splitlines()[-3:]), flush=True)
    return out


def env() -> None:
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name", check=False).strip(),
        run("docker", "run", "--rm", "hld05-app", "python", "-V").strip(),
        run("docker", "run", "--rm", "postgres:16.8-alpine@sha256:3b057e1c2c6dfee60a30950096f3fab33be141dbb0fdd7af3d477083de94166c",
            "postgres", "--version").strip(),
        run("docker", "run", "--rm", "hld05-app", "pip", "freeze").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def build() -> None:
    if not run("docker", "images", "-q", "hld01-app").strip():
        compose("--profile", "build", "build", "base")
    compose("build", "api")


def shapes() -> None:
    """One answer of each kind, verbatim: status codes, problems, Location, versions, idempotency, 429, GraphQL, gRPC."""
    fresh("db", "api", "rpc")
    client("show.py", log="shapes/show.log")


def retry() -> None:
    """The change request: clients retry when the network drops. Orders and bookings, without and with keys."""
    for seed in SEEDS:
        fresh("db", "api", "proxy")
        for kind in ("orders", "bookings"):
            for keys in ("no", "yes"):
                client("retry.py", "--kind", kind, "--keys", keys, "--seed", str(seed), "--n", str(ACTIONS),
                       log=f"retry/{kind}-{'keys' if keys == 'yes' else 'no-keys'}-seed{seed}.log")


def race() -> None:
    """A retry that arrives while the first try is still running: the same key, twice, at the same moment."""
    fresh("db", "api")
    for rnd in range(1, RACE_ROUNDS + 1):
        client("race.py", "--pairs", str(RACE_PAIRS), "--round", str(rnd), log=f"race/round-{rnd}.log")


def scroll() -> None:
    """Offset vs cursor pagination while the office books and cancels."""
    fresh("db", "api")
    for seed in SEEDS:
        client("scroll.py", "--seed", str(seed), "--pages", str(SCROLL_PAGES), log=f"scroll/seed-{seed}.log")


def deep() -> None:
    """Page N of a million-row feed: offset vs cursor, timed."""
    fresh("db", "api")
    client("deep.py", log="deep/pages.log")


def wire() -> None:
    """The same 20 bookings over REST + JSON and gRPC + protobuf: sizes, bytes on the wire, time per call."""
    fresh("db", "api", "rpc", "meter-rest", "meter-rpc")
    client("wire.py", log="wire/compare.log")


def screen() -> None:
    """One phone screen: REST's 1 + N requests vs one GraphQL query, and GraphQL's own N + 1 on the server."""
    fresh("db", "api", "meter-rest")
    client("screen.py", log="screen/rooms-screen.log")


PARTS = {"build": build, "env": env, "shapes": shapes, "retry": retry, "race": race, "scroll": scroll,
         "deep": deep, "wire": wire, "screen": screen}

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", help="comma-separated parts: " + ", ".join(PARTS))
    names = (ap.parse_args().only or ",".join(PARTS)).split(",")
    RUNS.mkdir(exist_ok=True)
    try:
        for name in names:
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            PARTS[name]()
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2", check=False)
    print(f"done {time.strftime('%H:%M:%S')}", flush=True)
