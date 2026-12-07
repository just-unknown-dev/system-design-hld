"""Runs every HLD02 measurement against a fresh stack and saves each output in runs/.

Needs Docker (Compose v2) and HLD01's images (pinned in HLD01's compose.yaml, included by ours). About 2 minutes.
    python run_experiments.py
"""
import os
import subprocess
import time
from pathlib import Path
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
ENV = {"STORE": "postgres", "COPIES": "1"}


def run(*args: str, save: str | None = None) -> str:
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **ENV}, capture_output=True, text=True, encoding="utf-8")
    if p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    if save:
        (RUNS / save).write_text(p.stdout, encoding="utf-8", newline="\n")
    return p.stdout


def compose(*args: str, save: str | None = None) -> str:
    return run("docker", "compose", *args, save=save)


if __name__ == "__main__":
    RUNS.mkdir(exist_ok=True)
    run("python", "estimate.py", save="estimate.txt")
    run("python", "estimate.py", "--json", save="estimate.json")

    # A fresh stack: an empty database, one copy of the booking service, the load balancer, the echo server.
    compose("down", "--remove-orphans", "--timeout", "2", "--volumes")
    compose("up", "-d", "--build", "db", "app-1", "echo")
    compose("up", "-d", "lb")
    for _ in range(60):
        try:
            urlopen("http://localhost:18080/health", timeout=1)
            break
        except OSError:
            time.sleep(0.5)

    compose("run", "--rm", "-T", "bench", "python", "storage.py", save="storage.txt")
    compose("run", "--rm", "-T", "bench", "python", "responses.py", save="responses.txt")
    compose("run", "--rm", "-T", "bench", "python", "ladder.py", save="ladder.txt")
    env = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name").strip(),
        compose("run", "--rm", "-T", "bench", "python", "-V").strip(),
        compose("run", "--rm", "-T", "bench", "sh", "-c", "uname -r; df -T /disk | tail -1").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(env) + "\n", encoding="utf-8", newline="\n")
    compose("down", "--remove-orphans", "--timeout", "2", "--volumes")
    run("python", "check_estimate.py", save="check.txt")
    print("done")
