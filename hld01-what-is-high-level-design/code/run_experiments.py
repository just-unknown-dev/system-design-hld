"""Runs every HLD01 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2) and the images pinned in compose.yaml. Takes about 7 minutes.
    python run_experiments.py              # everything
    python run_experiments.py outage       # one group: env, tests, cold_open, capacity, outage
"""
import csv
import gzip
import os
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"


def run(*args: str, env: dict | None = None, save: str | None = None, check: bool = True) -> str:
    """Run a command in this folder; optionally save the program's own output (stdout) under runs/.
    Docker's progress lines go to stderr and are left out."""
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **(env or {})}, capture_output=True, text=True, encoding="utf-8")
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, store: str = "postgres", copies: int = 3, **kw) -> str:
    return run("docker", "compose", *args, env={"STORE": store, "COPIES": str(copies)}, **kw)


def up(store: str, copies: int) -> None:
    """A fresh stack: an empty database, `copies` copies of the service, the load balancer."""
    compose("down", "--remove-orphans", "--timeout", "2", store=store, copies=copies)
    apps = [f"app-{i}" for i in range(1, copies + 1)]
    compose("up", "-d", "--build", "db", *apps, store=store, copies=copies)
    compose("up", "-d", "lb", store=store, copies=copies)  # after the copies, so nginx can find them by name
    for _ in range(60):  # wait until every copy answers through the load balancer
        try:
            seen = {urlopen("http://localhost:18080/health", timeout=1).headers["X-Served-By"] for _ in range(copies * 3)}
            if len(seen) == copies:
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise SystemExit("the stack didn't come up")


def k6(script: str, name: str, extra: tuple[str, ...] = ()) -> None:
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)  # k6 writes its JSON there itself
    compose("run", "--rm", "-T", "k6", "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json", *extra, script, save=f"{name}.txt")


def env() -> None:
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name", check=False).strip(),
        run("docker", "run", "--rm", "hld01-app", "python", "-V").strip(),
        run("docker", "run", "--rm", "--entrypoint", "nginx", "nginx:alpine@sha256:785835ea65db4bba6f021acc0f3be91b0fef76a53fe41f8588c6698d2aed0606", "-v").strip(),
        run("docker", "run", "--rm", "postgres:16.8-alpine@sha256:3b057e1c2c6dfee60a30950096f3fab33be141dbb0fdd7af3d477083de94166c", "postgres", "--version").strip(),
        run("docker", "run", "--rm", "grafana/k6@sha256:3e4186aea62e11a45560bfc51e19eeafe82fc07ce069c78aff44b7ff893d9a5e", "version").strip(),
        run("docker", "run", "--rm", "hld01-app", "pip", "freeze").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def tests() -> None:
    compose("build", "app-1")
    compose("up", "-d", "db")
    compose("run", "--rm", "-T", "tools", "python", "-m", "pytest", "-v", "lld01", save="tests/lld01_pytest.txt")
    compose("run", "--rm", "-T", "tools", "python", "-m", "pytest", "-v", "test_shared.py", save="tests/shared_pytest.txt")


def cold_open() -> None:
    for store, copies in (("memory", 1), ("memory", 3), ("postgres", 3)):
        up(store, copies)
        compose("run", "--rm", "-T", "tools", "python", "cold_open.py", store=store, copies=copies, save=f"cold_open/{store}-{copies}.txt")
        compose("run", "--rm", "-T", "tools", "python", "cold_open.py", "--trials", "100", store=store, copies=copies, save=f"cold_open/{store}-{copies}-trials.txt")


def capacity() -> None:
    up("postgres", 1)
    k6("peak.js", "capacity/peak-1-copy")
    k6("flat_out.js", "capacity/flat-out-1-copy")
    up("postgres", 3)
    k6("flat_out.js", "capacity/flat-out-3-copies")


def outage() -> None:
    for copies in (1, 3):
        up("postgres", copies)
        name = f"outage/{copies}-cop{'y' if copies == 1 else 'ies'}"
        csv_path = RUNS / f"{name}.csv"
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        cmd = ["docker", "compose", "run", "--rm", "-T", "k6", "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json", f"--out=csv=/runs/{name}.csv", "outage.js"]
        log = open(RUNS / f"{name}.txt", "w", encoding="utf-8", newline="\n")
        k6_proc = subprocess.Popen(cmd, cwd=HERE, env={**os.environ, "STORE": "postgres", "COPIES": str(copies)}, stdout=log, stderr=subprocess.DEVNULL)
        while not csv_path.exists() or csv_path.stat().st_size < 2000:  # wait for the first requests
            time.sleep(0.05)
        t0 = time.time()
        events = []
        time.sleep(10 - (time.time() - t0))
        compose("kill", "app-1", copies=copies)
        events.append(("app-1 killed", time.time()))
        time.sleep(25 - (time.time() - t0))
        compose("start", "app-1", copies=copies)
        events.append(("app-1 started", time.time()))
        k6_proc.wait()
        log.close()
        (RUNS / f"{name}-events.txt").write_text("".join(f"{t:.3f} {what}\n" for what, t in events), encoding="utf-8", newline="\n")
        per_second(csv_path, RUNS / f"{name}-per-second.csv")
        with open(csv_path, "rb") as f, gzip.open(f"{csv_path}.gz", "wb") as g:
            g.write(f.read())
        csv_path.unlink()


def per_second(src: Path, dst: Path) -> None:
    """Every request's result, counted per second: ok (HTTP 200), of those how many took
    over 500 ms (slow), and failed (anything else)."""
    ok: Counter[int] = Counter()
    slow: Counter[int] = Counter()
    failed: Counter[int] = Counter()
    with open(src, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            second = int(float(row["timestamp"]))
            if row["metric_name"] == "http_reqs":  # one row per request
                (ok if row["status"] == "200" else failed)[second] += 1
            elif row["metric_name"] == "http_req_duration" and row["status"] == "200":  # its time, in ms
                slow[second] += float(row["metric_value"]) > 500
    seconds = sorted(set(ok) | set(failed))
    with open(dst, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["unix_second", "ok", "slow", "failed"])
        for s in seconds:
            w.writerow([s, ok[s], slow[s], failed[s]])


GROUPS = {"env": env, "tests": tests, "cold_open": cold_open, "capacity": capacity, "outage": outage}

if __name__ == "__main__":
    RUNS.mkdir(exist_ok=True)
    for name in sys.argv[1:] or list(GROUPS):
        print(f"== {name}", flush=True)
        GROUPS[name]()
    compose("down", "--remove-orphans", "--timeout", "2")
    print("done", flush=True)
