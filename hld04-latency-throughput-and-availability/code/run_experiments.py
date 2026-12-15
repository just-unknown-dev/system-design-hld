"""Runs every HLD04 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml, and HLD01's folder beside this one.
Takes about 45 minutes.
    python run_experiments.py              # everything
    python run_experiments.py knee         # one group: env, little, knee, tail, deps
"""
import csv
import json
import os
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"

# The load ramp: requests a second, arriving at random moments. One worker answers about 60 a second.
KNEE_RATES = (10, 20, 30, 40, 50, 55, 60, 65)
KNEE_ROUNDS, KNEE_SECONDS = 3, 60          # the whole ramp three times, one round after another: a laptop pauses now
                                           # and then, and one pause can move a step's p99, so each step is measured 3 times
OVERLOAD_RATES, OVERLOAD_SECONDS = (70, 80), 60  # past what it can answer the line only grows: once, a minute each
TAIL_RATE, TAIL_SECONDS = 36, 120         # about half as busy as it can be: "a quiet day"
LITTLE_USERS = (1, 2, 4, 8, 16, 32)       # people who each ask again the moment they're answered
DEPS_RATE, DEPS_SECONDS, FAIL_PCT = 400, 150, 1


def run(*args: str, env: dict | None = None, save: str | None = None, check: bool = True) -> str:
    """Run a command in this folder; optionally save its own output (stdout) under runs/."""
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **(env or {})}, capture_output=True, text=True, encoding="utf-8")
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, env={"FAIL_PCT": str(FAIL_PCT)}, **kw)


def fresh(*services: str) -> None:
    """A fresh stack: an empty database seeded with the busy office, and the services asked for."""
    compose("down", "--remove-orphans", "--timeout", "2")
    compose("up", "-d", "--wait", *services)
    time.sleep(2)


def get(service: str, path: str) -> dict:
    """GET a JSON answer from inside one container (the services aren't published to the host)."""
    code = f"import urllib.request, json; print(json.dumps(json.load(urllib.request.urlopen('http://localhost:8000{path}', timeout=60))))"
    return json.loads(compose("exec", "-T", service, "python", "-c", code))


def k6(script: str, name: str, env: dict, raw: bool = False) -> None:
    """One k6 run; its summary (.json, .txt) and, with raw=True, every request (k6's raw rows, in a .csv)."""
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
    args = ["run", "--rm", "-T", *(x for k, v in env.items() for x in ("-e", f"{k}={v}"))]
    if raw:
        args += ["-e", "K6_CSV_TIME_FORMAT=unix_milli"]
    args += ["k6", "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json"]
    if raw:
        args += [f"--out=csv=/runs/{name}.csv"]
    compose(*args, script, save=f"{name}.txt")


def requests_from_raw(name: str) -> list[tuple[float, float, int]]:
    """Every request of a run from k6's raw rows: (start in seconds from the first one, time in ms, status).
    Saves them as <name>-requests.csv and deletes k6's raw file (many MB a run)."""
    raw = RUNS / f"{name}.csv"
    rows = []
    with open(raw, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration":
                ms = float(r["metric_value"])
                rows.append((int(r["timestamp"]) - ms, ms, int(r["status"] or 0)))  # it ended at its timestamp
    rows.sort()
    t0 = rows[0][0]
    out = [(round((s - t0) / 1000, 3), round(ms, 3), status) for s, ms, status in rows]
    with open(RUNS / f"{name}-requests.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["start_s", "ms", "status"])
        w.writerows(out)
    raw.unlink()
    return out


def env() -> None:
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name", check=False).strip(),
        run("docker", "run", "--rm", "hld01-app", "python", "-V").strip(),
        run("docker", "run", "--rm", "postgres:16.8-alpine@sha256:3b057e1c2c6dfee60a30950096f3fab33be141dbb0fdd7af3d477083de94166c", "postgres", "--version").strip(),
        run("docker", "run", "--rm", "grafana/k6@sha256:3e4186aea62e11a45560bfc51e19eeafe82fc07ce069c78aff44b7ff893d9a5e", "version").strip(),
        run("docker", "run", "--rm", "hld01-app", "pip", "freeze").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def little() -> None:
    """Closed load: 1 to 32 people, each asking again the moment they're answered (never more than that many waiting)."""
    fresh("db", "app")
    for users in LITTLE_USERS:
        k6("closed.js", f"little/users-{users}", {"USERS": users, "DURATION": "20s"})


def open_run(name: str, rate: int, seconds: int) -> None:
    """Requests at random moments, `rate` a second on average; every request kept, and how busy the worker was."""
    before = get("app", "/busy")["busy_s"]
    k6("open.js", name, {"RATE": rate, "DURATION": f"{seconds}s"}, raw=True)
    after = get("app", "/busy")["busy_s"]
    reqs = requests_from_raw(name)
    span = max(s + ms / 1000 for s, ms, _ in reqs)  # from the first request's start to the last one's answer
    load = {"rate": rate, "seconds": seconds, "requests": len(reqs), "busy_s": round(after - before, 3),
            "span_s": round(span, 3), "utilization": round((after - before) / span, 4)}
    (RUNS / f"{name}-load.json").write_text(json.dumps(load, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"   {name}: {len(reqs)} requests, worker busy {load['utilization']:.1%}", flush=True)
    time.sleep(5)


def knee() -> None:
    """The load ramp: one worker, more and more requests a second, three rounds; then past what it can answer."""
    fresh("db", "app")
    for n in range(1, KNEE_ROUNDS + 1):
        for rate in KNEE_RATES:
            open_run(f"knee/round-{n}/rate-{rate:02d}", rate, KNEE_SECONDS)
    for rate in OVERLOAD_RATES:
        open_run(f"overload/rate-{rate:02d}", rate, OVERLOAD_SECONDS)


def tail() -> None:
    """A quiet day: about half as busy as it can be, for two minutes. Every request's time kept."""
    fresh("db", "app")
    open_run("tail/rate-36", TAIL_RATE, TAIL_SECONDS)


def deps() -> None:
    """A page that needs its dependencies; each one fails FAIL_PCT in 100 requests, at random."""
    fresh("front")
    for name, deps_, spare in (("one", "a", "0"), ("three", "a,b,c", "0"), ("three-spares", "a,b,c", "1")):
        k6("deps.js", f"deps/{name}", {"RATE": DEPS_RATE, "DURATION": f"{DEPS_SECONDS}s", "DEPS": deps_, "SPARE": spare})


GROUPS = {"env": env, "little": little, "tail": tail, "knee": knee, "deps": deps}

if __name__ == "__main__":
    RUNS.mkdir(exist_ok=True)
    for name in sys.argv[1:] or list(GROUPS):
        print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
        GROUPS[name]()
    compose("down", "--remove-orphans", "--timeout", "2")
    print("done", flush=True)
