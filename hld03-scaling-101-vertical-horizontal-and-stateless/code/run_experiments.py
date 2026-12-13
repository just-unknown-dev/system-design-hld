"""Runs every HLD03 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml, and HLD01's folder beside this one.
Takes about 25 minutes.
    python run_experiments.py              # everything
    python run_experiments.py sessions     # one group: env, scale_up, scale_out, sessions, cost
"""
import csv
import json
import os
import subprocess
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
USERS = 60  # people using the site in the session runs (load/users.js)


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


class Stack:
    """One setup: where logins live, the load balancer's config, how many copies, CPUs per copy."""

    def __init__(self, sessions: str = "memory", lb: str = "rr-3", copies: int = 3, cpus: float = 1) -> None:
        self.env = {"SESSIONS": sessions, "LB": lb, "APP_CPUS": str(cpus)}
        self.copies = copies

    def compose(self, *args: str, **kw) -> str:
        return run("docker", "compose", *args, env=self.env, **kw)

    def up(self) -> "Stack":
        """A fresh stack: an empty database and session store, the copies, the load balancer."""
        self.compose("down", "--remove-orphans", "--timeout", "2")
        apps = [f"app-{i}" for i in range(1, self.copies + 1)]
        self.compose("up", "-d", "db", "redis", *apps)
        self.compose("up", "-d", "lb")  # after the copies, so nginx can find them by name
        wait_for(self.copies)
        return self

    def switch_lb(self, conf: str) -> None:
        """Give the running load balancer another config, without dropping a connection."""
        self.compose("exec", "-T", "lb", "sh", "-c", f"cp /etc/nginx/lb/{conf}.conf /etc/nginx/nginx.conf && nginx -s reload")


def wait_for(copies: int) -> None:
    """Until every copy answers through the load balancer."""
    for _ in range(80):
        try:
            seen = {urlopen("http://localhost:18083/health", timeout=1).headers["X-Served-By"] for _ in range(copies * 4)}
            if len(seen) == copies:
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise SystemExit("the stack didn't come up")


def wait_healthy(stack: Stack, app: str) -> None:
    """Until one copy answers on its own port (inside the Docker network)."""
    probe = "import urllib.request; urllib.request.urlopen('http://localhost:8000/health', timeout=1)"
    for _ in range(80):
        if subprocess.run(["docker", "compose", "exec", "-T", app, "python", "-c", probe], cwd=HERE,
                          env={**os.environ, **stack.env}, capture_output=True).returncode == 0:
            return
        time.sleep(0.25)
    raise SystemExit(f"{app} didn't come up")


def k6(stack: Stack, script: str, name: str, extra: tuple[str, ...] = ()) -> None:
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)  # k6 writes its JSON there itself
    stack.compose("run", "--rm", "-T", "k6", "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json",
                  *extra, script, save=f"{name}.txt")


def env() -> None:
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name", check=False).strip(),
        run("docker", "run", "--rm", "hld03-app", "python", "-V").strip(),
        run("docker", "run", "--rm", "--entrypoint", "redis-server", "redis:alpine@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2", "--version").strip(),
        run("docker", "run", "--rm", "--entrypoint", "sh", "nginx:alpine@sha256:785835ea65db4bba6f021acc0f3be91b0fef76a53fe41f8588c6698d2aed0606", "-c", "nginx -v 2>&1").strip(),
        run("docker", "run", "--rm", "postgres:16.8-alpine@sha256:3b057e1c2c6dfee60a30950096f3fab33be141dbb0fdd7af3d477083de94166c", "postgres", "--version").strip(),
        run("docker", "run", "--rm", "grafana/k6@sha256:3e4186aea62e11a45560bfc51e19eeafe82fc07ce069c78aff44b7ff893d9a5e", "version").strip(),
        run("docker", "run", "--rm", "hld03-app", "pip", "freeze").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def scale_up() -> None:
    """One copy, given 1, 2, 4, then 8 CPUs: a bigger machine."""
    for cpus in (1, 2, 4, 8):
        stack = Stack(lb="rr-1", copies=1, cpus=cpus).up()
        k6(stack, "flat_out.js", f"scale/up-{cpus}-cpu")


def scale_out() -> None:
    """1, 2, 3, then 4 copies with 1 CPU each, behind the load balancer: more machines."""
    for copies in (1, 2, 3, 4):
        stack = Stack(lb=f"rr-{copies}", copies=copies, cpus=1).up()
        k6(stack, "flat_out.js", f"scale/out-{copies}-copies")


def users_run(stack: Stack, name: str, duration: int, events: list[tuple[float, str, callable]] = ()) -> None:
    """USERS people for `duration` seconds (load/users.js); each event runs at its second, and when it ran is saved."""
    base = f"sessions/{name}"
    csv_path = RUNS / f"{base}.csv"
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    csv_path.unlink(missing_ok=True)
    cmd = ["docker", "compose", "run", "--rm", "-T", "-e", f"USERS={USERS}", "-e", f"DURATION={duration}s", "k6", "run",
           "--no-color", "-q", f"--summary-export=/runs/{base}.json", f"--out=csv=/runs/{base}.csv", "users.js"]
    log = open(RUNS / f"{base}.txt", "w", encoding="utf-8", newline="\n")
    proc = subprocess.Popen(cmd, cwd=HERE, env={**os.environ, **stack.env}, stdout=log, stderr=subprocess.DEVNULL)
    while not csv_path.exists() or csv_path.stat().st_size < 2000:  # wait for the first requests
        time.sleep(0.05)
    t0 = time.time()
    done = []
    for at, what, action in events:
        time.sleep(max(0.0, at - (time.time() - t0)))
        action()
        done.append((what, time.time()))
    proc.wait()
    log.close()
    keys = run("docker", "compose", "exec", "-T", "redis", "redis-cli", "dbsize", env=stack.env).strip()
    (RUNS / f"{base}-events.txt").write_text("".join(f"{t:.3f} {what}\n" for what, t in done), encoding="utf-8", newline="\n")
    summarize(csv_path, RUNS / f"{base}-per-second.csv", RUNS / f"{base}-summary.json", stack, int(keys))
    csv_path.unlink()  # k6's raw rows (several MB a run): the per-second file and the summary keep what they say


def summarize(src: Path, per_second: Path, summary: Path, stack: Stack, redis_keys: int) -> None:
    """Every page view's result, from k6's raw rows: ok (200), logged out (401: "please log in") or
    failed (anything else); counted per second, per user and per copy that answered."""
    ok: Counter[int] = Counter()
    out: Counter[int] = Counter()
    failed: Counter[int] = Counter()
    by_copy: defaultdict[int, Counter[str]] = defaultdict(Counter)
    users_out: set[str] = set()
    users: set[str] = set()
    logins = 0
    with open(src, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            second = int(float(row["timestamp"]))
            tags = dict(t.split("=", 1) for t in row["extra_tags"].split("&") if "=" in t)
            if row["metric_name"] == "served":
                by_copy[second][tags.get("copy", "none")] += 1
            elif row["metric_name"] == "http_reqs" and tags.get("page") == "login":
                logins += 1
            elif row["metric_name"] == "http_reqs" and tags.get("page") == "me":
                users.add(tags["user"])
                if row["status"] == "200":
                    ok[second] += 1
                elif row["status"] == "401":
                    out[second] += 1
                    users_out.add(tags["user"])
                else:
                    failed[second] += 1
    seconds = sorted(set(ok) | set(out) | set(failed))
    copies = sorted({c for s in by_copy.values() for c in s})
    with open(per_second, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["unix_second", "ok", "logged_out", "failed", *copies])
        for s in seconds:
            w.writerow([s, ok[s], out[s], failed[s], *(by_copy[s][c] for c in copies)])
    pages = sum(ok.values()) + sum(out.values()) + sum(failed.values())
    served = Counter()
    for s in by_copy.values():
        served.update(s)
    result = {
        "setup": stack.env | {"copies": stack.copies},
        "pages": pages,
        "ok": sum(ok.values()),
        "logged_out": sum(out.values()),
        "failed": sum(failed.values()),
        "users": len(users),
        "users_logged_out": len(users_out),
        "logins": logins,
        "served_by": dict(sorted(served.items())),
        "redis_sessions": redis_keys,
    }
    summary.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"   {summary.stem}: {result['logged_out']} of {pages} pages logged out, "
          f"{result['users_logged_out']} of {result['users']} users; failed {result['failed']}; {result['served_by']}", flush=True)


def sessions() -> None:
    # Logins in each copy's memory, round robin: 1 copy, then the change request (add a second), then 2 and 3.
    users_run(Stack("memory", "rr-1", 1).up(), "memory-1-copy", 30)
    s = Stack("memory", "rr-1", 1).up()
    users_run(s, "memory-add-copy", 40, [(15, "app-2 added", lambda: add_copy(s, "app-2", "rr-2"))])
    users_run(Stack("memory", "rr-2", 2).up(), "memory-2-copies", 30)
    users_run(Stack("memory", "rr-3", 3).up(), "memory-3-copies", 30)

    # Sticky sessions: each user stays on the copy that served them first.
    users_run(Stack("memory", "sticky-3", 3).up(), "sticky-3-copies", 30)
    s = Stack("memory", "sticky-3", 3).up()
    users_run(s, "sticky-kill", 45, [(15, "app-2 killed", lambda: s.compose("kill", "app-2")),
                                     (30, "app-2 started", lambda: s.compose("start", "app-2"))])
    s = Stack("memory", "sticky-3", 3).up()
    users_run(s, "sticky-deploy", 45, [(10, "app-1 restarted", lambda: s.compose("restart", "-t", "1", "app-1")),
                                       (20, "app-2 restarted", lambda: s.compose("restart", "-t", "1", "app-2")),
                                       (30, "app-3 restarted", lambda: s.compose("restart", "-t", "1", "app-3"))])
    s = Stack("memory", "sticky-3", 3).up()
    users_run(s, "sticky-add-copy", 45, [(15, "app-4 added", lambda: add_copy(s, "app-4", "sticky-4"))])

    # Stateless copies: logins in Redis, shared by every copy, round robin again.
    s = Stack("redis", "rr-1", 1).up()
    users_run(s, "redis-add-copy", 40, [(15, "app-2 added", lambda: add_copy(s, "app-2", "rr-2"))])
    users_run(Stack("redis", "rr-3", 3).up(), "redis-3-copies", 30)
    s = Stack("redis", "rr-3", 3).up()
    users_run(s, "redis-kill", 45, [(15, "app-2 killed", lambda: s.compose("kill", "app-2")),
                                    (30, "app-2 started", lambda: s.compose("start", "app-2"))])
    s = Stack("redis", "rr-3", 3).up()
    users_run(s, "redis-deploy", 45, [(10, "app-1 restarted", lambda: s.compose("restart", "-t", "1", "app-1")),
                                      (20, "app-2 restarted", lambda: s.compose("restart", "-t", "1", "app-2")),
                                      (30, "app-3 restarted", lambda: s.compose("restart", "-t", "1", "app-3"))])
    s = Stack("redis", "rr-3", 3).up()
    users_run(s, "redis-add-4th", 45, [(15, "app-4 added", lambda: add_copy(s, "app-4", "rr-4"))])


def add_copy(stack: Stack, app: str, conf: str) -> None:
    """Scale out while people use the site: start one more copy, then tell the load balancer about it."""
    stack.compose("up", "-d", "--no-deps", app)
    wait_healthy(stack, app)
    stack.switch_lb(conf)


def cost() -> None:
    """What the shared store costs each page: the same load with logins in memory, then in Redis."""
    for sessions_in in ("memory", "redis"):
        stack = Stack(sessions_in, "rr-1", 1).up()
        k6(stack, "session_cost.js", f"cost/{sessions_in}")


GROUPS = {"env": env, "scale_up": scale_up, "scale_out": scale_out, "sessions": sessions, "cost": cost}

if __name__ == "__main__":
    RUNS.mkdir(exist_ok=True)
    run("docker", "compose", "build", "base")
    run("docker", "compose", "build", "app-1")
    for name in sys.argv[1:] or list(GROUPS):
        print(f"== {name}", flush=True)
        GROUPS[name]()
    run("docker", "compose", "down", "--remove-orphans", "--timeout", "2")
    print("done", flush=True)
