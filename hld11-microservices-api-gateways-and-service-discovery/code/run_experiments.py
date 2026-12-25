"""Runs every HLD11 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml and hld01-app (built from HLD01's folder:
`docker compose build base01`), with HLD01's folder beside this one. Python 3.10+ on the host, standard library only.
    python run_experiments.py                       # everything (about 25 minutes)
    python run_experiments.py --only hops page      # some groups: env, hops, page, door, deploy, cascade, discovery
Timed runs are repeated (ROUNDS, interleaved: a laptop pauses now and then); counts are kept for every round.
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

ROUNDS = 3
HOP_CALLS, HOP_RATE, HOP_MODES = 2000, 200, ("inproc", "direct", "gateway", "gateway-auth")
PAGE_RATE, PAGE_SECONDS = 20, 20
PAGE_MODES = {"monolith": ("http://gateway-mono", "seq"), "seq": ("http://gateway", "seq"),
              "par": ("http://gateway", "par")}
BURST_RATE, BURST_SECONDS = 100, 3                     # one token, 100 requests a second for 3 s
TRAFFIC = {"ROOMS": 20, "BOOK": 4, "RECEIPT": 4, "NOTIFY": 8}   # requests a second, by kind (traffic.js)
DEPLOY_SECONDS, DEPLOY_AT = 40, 12                     # a deploy about 12 s into a 40 s run
DEPLOY_MODES = {"monolith": ("http://gateway-mono", "monolith"), "payments": ("http://gateway", "payments")}
CASCADE_SECONDS, SLOW_FROM, SLOW_UNTIL, SLOW_S = 60, 15, 45, 5   # payments' charges take 5 s from 15 s to 45 s
CASCADE_MODES = {"no-timeout": {"PAYMENTS_TIMEOUT": "", "FALLBACK": ""},
                 "timeout": {"PAYMENTS_TIMEOUT": "0.5", "FALLBACK": "pending"}}
DISCOVERY_MODES = {"crash-ttl10": ("crash", 10), "crash-ttl2": ("crash", 2), "stop-ttl10": ("stop", 10)}
DISCOVERY_RATE, DISCOVERY_SECONDS, DISCOVERY_AT = 60, 20, 5
STACK = ("db", "auth", "monolith", "bookings", "payments", "notifications", "gateway", "gateway-mono")
SETTINGS = {"PAYMENTS_TIMEOUT": "", "FALLBACK": "", "LEASE_TTL": "10", "WORKERS": "8"}

current_env = dict(SETTINGS)


def run(*args: str, save: str | None = None, check: bool = True, env: dict | None = None) -> str:
    """Run a command in this folder; optionally save its output (stdout, then stderr) under runs/."""
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **current_env, **(env or {})}, capture_output=True,
                       text=True, encoding="utf-8")
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout + p.stderr, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", "--profile", "discovery", *args, **kw)


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def fresh(*services: str) -> None:
    """A fresh stack: an empty database seeded by db/init.sql, every service just started."""
    current_env.clear()
    current_env.update(SETTINGS)
    compose("down", "-v", "--remove-orphans", "--timeout", "5")
    compose("up", "-d", "--wait", *(services or STACK))


def recreate(*services: str, **settings) -> None:
    """Restart these services with new settings (a new container each)."""
    current_env.update({k.upper(): str(v) for k, v in settings.items()})
    compose("up", "-d", "--wait", "--force-recreate", "--no-deps", *services)


def through_gateway(gw: str = "gateway", times: int = 5) -> None:
    """Wait until the gateway reaches the services again: a restarted container's name can take nginx a second or two
    to look up again, and a run that starts sooner sees 502s that have nothing to do with the run (found in the first
    cascade run, round 3). Asked from inside bookings' container: log in, then GET /api/rooms until `times` in a row
    answer 200."""
    code = ("import json, time, urllib.request as u\n"
            f"g = 'http://{gw}'\n"
            "r = u.Request(g + '/api/login', data=b'{\"user\": \"ready\"}', headers={'Content-Type': 'application/json'})\n"
            "t = json.load(u.urlopen(r, timeout=5))['token']\n"
            "ok, end = 0, time.time() + 30\n"
            "while ok < " + str(times) + " and time.time() < end:\n"
            "    try:\n"
            "        ok = ok + 1 if u.urlopen(u.Request(g + '/api/rooms', headers={'Authorization': 'Bearer ' + t}), timeout=5).status == 200 else 0\n"
            "    except Exception:\n"
            "        ok = 0\n"
            "    time.sleep(0.2)\n"
            "print(ok)\n")
    if compose("exec", "-T", "bookings", "python", "-c", code).strip() != str(times):
        raise RuntimeError(f"{gw} doesn't reach the services")


def get(service: str, path: str) -> dict:
    """GET a JSON answer from a service, from inside its own container (works even when its workers are stuck)."""
    code = ("import urllib.request, sys; "
            f"sys.stdout.write(urllib.request.urlopen('http://localhost:8000{path}', timeout=10).read().decode())")
    return json.loads(compose("exec", "-T", service, "python", "-c", code))


def post(service: str, path: str, body: dict) -> dict:
    code = ("import urllib.request, sys; r = urllib.request.Request('http://localhost:8000" + path + "', data=b'"
            + json.dumps(body) + "', method='POST'); sys.stdout.write(urllib.request.urlopen(r, timeout=10).read().decode())")
    return json.loads(compose("exec", "-T", service, "python", "-c", code))


def psql(sql: str) -> str:
    return compose("exec", "-T", "db", "psql", "-qtAU", "postgres", "-d", "booking", "-F", "\t", "-c", sql)


def lifecycle() -> list[dict]:
    """Every service's start / stop / slow events so far (one shared log, the VM's clock), then the log is emptied."""
    out = compose("run", "--rm", "-T", "driver", "sh", "-c",
                  "cat /lifecycle/events.log 2>/dev/null; : > /lifecycle/events.log")
    return [json.loads(line) for line in out.splitlines() if line.startswith("{")]


def k6(script: str, name: str, env: dict) -> subprocess.Popen:
    """Start one k6 run in the background: its summary (.json, .txt) and every request (CSV, see requests_from_raw)."""
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
    args = ["docker", "compose", "--profile", "discovery", "run", "--rm", "-T",
            *(x for k, v in env.items() for x in ("-e", f"{k}={v}")),
            "-e", "K6_CSV_TIME_FORMAT=unix_milli", "k6", "run", "--no-color", "-q",
            f"--summary-export=/runs/{name}.json", f"--out=csv=/runs/{name}.csv", script]
    out = open(RUNS / f"{name}.txt", "w", encoding="utf-8", newline="\n")
    return subprocess.Popen(args, cwd=HERE, env={**os.environ, **current_env}, stdout=out, stderr=subprocess.STDOUT)


def k6_wait(p: subprocess.Popen, name: str) -> None:
    if p.wait() != 0:
        raise SystemExit(f"k6 failed: {name} (see runs/{name}.txt)")
    requests_from_raw(name)


def requests_from_raw(name: str) -> None:
    """Every request of a run from k6's raw rows: start (unix s), time (ms), status, scenario, tags. Saved as
    <name>-requests.csv; k6's raw file (many MB) is deleted. Setup's logins are left out."""
    raw = RUNS / f"{name}.csv"
    rows = []
    with open(raw, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration" and r.get("scenario") not in ("", "setup", None):
                ms = float(r["metric_value"])
                rows.append(((int(r["timestamp"]) - ms) / 1000, ms, int(r["status"] or 0), r["scenario"],
                             r.get("extra_tags", "")))
    rows.sort()
    with open(RUNS / f"{name}-requests.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["start_unix", "ms", "status", "scenario", "tags"])
        w.writerows((f"{s:.4f}", round(ms, 3), st, sc, tg) for s, ms, st, sc, tg in rows)
    raw.unlink()


def stats(*services: str) -> dict:
    return {s: get(s, "/stats") for s in services}


# ---------------------------------------------------------------------------------------------------------- groups
def env() -> None:
    fresh()
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        "hld01-app image: " + run("docker", "image", "inspect", "hld01-app", "--format", "{{.Id}}").strip(),
        compose("exec", "-T", "bookings", "python", "-V").strip(),
        compose("exec", "-T", "db", "postgres", "--version").strip(),
        compose("exec", "-T", "gateway", "sh", "-c", "nginx -v 2>&1").strip(),
        compose("run", "--rm", "-T", "k6", "version").strip(),
        *compose("exec", "-T", "bookings", "pip", "freeze").strip().splitlines(),
        "workers per service: " + str(get("bookings", "/stats")["workers"]),
        "rows: " + psql("SELECT (SELECT count(*) FROM bookings.rooms) || ' rooms, ' || (SELECT count(*) FROM "
                        "bookings.bookings) || ' bookings, ' || (SELECT count(*) FROM payments.payments) || "
                        "' payments, ' || (SELECT count(*) FROM notifications.notifications) || ' notifications'").strip(),
    ]
    compose("up", "-d", "--wait", "etcd")
    lines.append(compose("exec", "-T", "etcd", "/usr/local/bin/etcd", "--version").strip().replace("\n", "; "))
    (RUNS / "env").mkdir(parents=True, exist_ok=True)
    (RUNS / "env" / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    # Who can read what: each service's role, asked for another service's table (and the monolith's role)
    out = []
    for role, sql in (("payments_svc", "SELECT count(*) FROM bookings.bookings"),
                      ("payments_svc", "SELECT count(*) FROM payments.payments"),
                      ("monolith", "SELECT count(*) FROM bookings.bookings")):
        cmd = ["exec", "-T", "-e", "PGPASSWORD=hld11-local-only", "db", "psql", "-h", "127.0.0.1", "-U", role,
               "-d", "booking", "-c", sql]
        res = subprocess.run(["docker", "compose", *cmd], cwd=HERE, capture_output=True, text=True, encoding="utf-8")
        out.append({"role": role, "sql": sql, "stdout": res.stdout, "stderr": res.stderr, "exit": res.returncode})
    save_json("env/boundary.json", out)
    (RUNS / "env" / "gateway-nginx.conf").write_text((HERE / "gateway" / "nginx.conf").read_text(encoding="utf-8"),
                                                    encoding="utf-8", newline="\n")


def hops() -> None:
    """What one call costs: in-process, one hop, two hops, two hops plus the gateway's auth check. Interleaved rounds."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode in HOP_MODES:
            name = f"hops/round-{n}/{mode}"
            (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
            print("   " + compose("run", "--rm", "-T", "driver", "python", "hops.py", "--mode", mode, "--calls",
                                  str(HOP_CALLS), "--rate", str(HOP_RATE), "--out", f"/runs/{name}.json").strip(),
                  flush=True)


def page() -> None:
    """A booking's page from three owners: the monolith, the services one after another, the services at once."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode, (base, fanout) in PAGE_MODES.items():
            name = f"page/round-{n}/{mode}"
            k6_wait(k6("page.js", name, {"BASE": base, "FANOUT": fanout, "RATE": PAGE_RATE,
                                         "DURATION": f"{PAGE_SECONDS}s"}), name)
            print(f"   {name}: done", flush=True)


def door() -> None:
    """The gateway's front door: the auth check (and what the service behind it saw), then one token's burst."""
    fresh()
    before = get("bookings", "/stats")
    k6_wait(k6("front_door.js", "door/auth", {"PART": "auth"}), "door/auth")
    save_json("door/auth-counts.json", {"before": before, "after": get("bookings", "/stats"),
                                        "auth": get("auth", "/stats")})
    before = get("bookings", "/stats")
    k6_wait(k6("front_door.js", "door/burst", {"PART": "burst", "RATE": BURST_RATE,
                                               "DURATION": f"{BURST_SECONDS}s"}), "door/burst")
    save_json("door/burst-counts.json", {"before": before, "after": get("bookings", "/stats")})


def traffic_run(name: str, base: str, seconds: int, actions: list) -> None:
    """Steady traffic (traffic.js) through one gateway; at each (second, action) the action runs. Then the
    lifecycle log, every service's counters and what the database holds for the bookings made during the run."""
    first = int(psql("SELECT coalesce(max(id), 0) FROM bookings.bookings").strip())
    lifecycle()                                                       # empty the log
    gw = base.removeprefix("http://")
    log_from = int(compose("exec", "-T", gw, "sh", "-c", "wc -l < /var/log/nginx/gateway.log").strip())
    since = time.time() - 1
    p = k6("traffic.js", name, {"BASE": base, "DURATION": f"{seconds}s", **TRAFFIC})
    t0 = time.monotonic()
    for at, action in actions:
        time.sleep(max(0, at - (time.monotonic() - t0)))
        action()
    k6_wait(p, name)
    time.sleep(2)
    made = psql("SELECT b.status, count(*), count(p.id) FROM bookings.bookings b LEFT JOIN payments.payments p "
                f"ON p.booking_id = b.id WHERE b.id > {first} GROUP BY b.status ORDER BY 1")
    gateway_log(gw, log_from, since, name)
    save_json(f"{name}-counts.json", {
        "lifecycle": lifecycle(), "settings": dict(current_env),
        "stats": stats(*(("monolith",) if "monolith" in name else ("bookings", "payments", "notifications"))),
        "bookingsMade": [{"status": s, "count": int(c), "charged": int(ch)}
                         for s, c, ch in (l.split("\t") for l in made.splitlines() if l.strip())]})


def gateway_log(gw: str, from_line: int, since: float, name: str) -> None:
    """What the gateway saw during a run: its access log's lines that weren't 2xx, plus each line where a service's
    address changed (which copy, at which IP, answered), and its error log (nginx's stderr). Saved as <name>-gateway.log."""
    lines = compose("exec", "-T", gw, "sh", "-c", f"tail -n +{from_line + 1} /var/log/nginx/gateway.log").splitlines()
    keep, last = [], {}
    for line in lines:
        parts = line.split(" ", 5)
        if len(parts) < 6:
            continue
        status, uri, rest = parts[2], parts[4], parts[5]
        owner = uri.split("/")[2].split("?")[0] if uri.startswith("/api/") else uri
        addr = rest.split('"')[1] if '"' in rest else ""
        if not status.startswith("2") or last.get(owner) != addr:
            keep.append(line)
        last[owner] = addr
    errors = run("docker", "compose", "logs", "--no-log-prefix", "--since", str(int(since)), gw, check=False)
    text = (f"# {len(lines)} requests; kept: every answer that wasn't 2xx, and every change of a service's address\n"
            + "\n".join(keep) + "\n# error log\n"
            + "\n".join(l for l in errors.splitlines() if "[error]" in l or "[warn]" in l or "[alert]" in l) + "\n")
    (RUNS / f"{name}-gateway.log").write_text(text, encoding="utf-8", newline="\n")


def deploy() -> None:
    """The change request: deploy (a new container) during steady traffic. The whole monolith, or only payments."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode, (base, service) in DEPLOY_MODES.items():
            name = f"deploy/round-{n}/{mode}"
            # k6 logs in 200 people first (about a second), so the deploy lands about DEPLOY_AT s into the traffic
            traffic_run(name, base, DEPLOY_SECONDS, [(DEPLOY_AT + 1, lambda s=service: recreate(s))])
            print(f"   {name}: done", flush=True)
            time.sleep(3)


def cascade() -> None:
    """Payments gets slow (every charge waits SLOW_S s) for 30 s: bookings waits forever, then with a timeout and a
    fallback. Interleaved rounds."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode, settings in CASCADE_MODES.items():
            recreate("bookings", **settings)
            through_gateway()
            name = f"cascade/round-{n}/{mode}"
            traffic_run(name, "http://gateway", CASCADE_SECONDS,
                        [(SLOW_FROM + 1, lambda: post("payments", "/admin/slow", {"seconds": SLOW_S})),
                         (SLOW_UNTIL + 1, lambda: post("payments", "/admin/slow", {"seconds": 0}))])
            print(f"   {name}: done", flush=True)
            time.sleep(5)                                             # payments finishes its backlog
    recreate("bookings", PAYMENTS_TIMEOUT="", FALLBACK="")


def discovery() -> None:
    """Three payments copies in etcd; payments-2 crashes (or stops gracefully) 5 s into steady calls."""
    current_env.clear()
    current_env.update(SETTINGS)
    compose("down", "-v", "--remove-orphans", "--timeout", "5")
    compose("up", "-d", "--wait", "etcd")
    for n in range(1, ROUNDS + 1):
        for mode, (how, ttl) in DISCOVERY_MODES.items():
            recreate("payments-1", "payments-2", "payments-3", lease_ttl=ttl)
            for _ in range(50):                                       # all three registered
                keys = compose("exec", "-T", "etcd", "/usr/local/bin/etcdctl", "get", "--prefix", "--keys-only",
                               "/services/payments/").split()
                if len(keys) == 3:
                    break
                time.sleep(0.2)
            name = f"discovery/round-{n}/{mode}"
            (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
            print("   " + compose("run", "--rm", "-T", "driver", "python", "discovery.py", "--how", how, "--rate",
                                  str(DISCOVERY_RATE), "--seconds", str(DISCOVERY_SECONDS), "--at", str(DISCOVERY_AT),
                                  "--out", f"/runs/{name}.json").strip() + f" (lease {ttl} s)", flush=True)
            save_json(f"{name}-lifecycle.json", {"leaseTtl": ttl, "lifecycle": lifecycle()})


GROUPS = {"env": env, "hops": hops, "page": page, "door": door, "deploy": deploy, "cascade": cascade,
          "discovery": discovery}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    args = a.parse_args()
    # Every folder is made here, by us, before any container writes: k6 runs as a non-root user and can't write
    # into a folder that a root container (the driver) made first.
    for folder in ("env", "door"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    for folder in ("hops", "page", "deploy", "cascade", "discovery"):
        for n in range(1, ROUNDS + 1):
            (RUNS / folder / f"round-{n}").mkdir(parents=True, exist_ok=True)
    try:
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            GROUPS[name]()
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "5", check=False)
    print("done", flush=True)
