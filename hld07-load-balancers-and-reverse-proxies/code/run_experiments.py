"""Runs every HLD07 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2) and the images pinned in compose.yaml. Takes about 30 minutes.
    python run_experiments.py                # everything
    python run_experiments.py --only fail    # one part (or several): env layers fail slow weights hash l4l7
"""
import argparse
import json
import os
import statistics
import subprocess
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
COPIES = ("app-1", "app-2", "app-3")


# ---------------------------------------------------------------- running things

def run(*args: str, env: dict | None = None, check: bool = True, timeout: float | None = None) -> str:
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **(env or {})}, capture_output=True, text=True,
                       encoding="utf-8", timeout=timeout)
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


STACK_ENV: dict = {}   # the copies' settings for the stack that is up (APP2_WORK=..., UPSTREAM=...)


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, env={k: str(v) for k, v in STACK_ENV.items()}, **kw)


def fresh(copies=COPIES, **settings) -> None:
    """A fresh stack: the copies asked for (settings like APP3_WORK=750000 change one copy), the load balancer."""
    global STACK_ENV
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    STACK_ENV = dict(settings)
    compose("up", "-d", "--wait", *copies, "lb")
    time.sleep(2)


def use(upstream: str) -> None:
    """Switch the load balancer to lb/upstreams/<upstream>.conf (a graceful reload) and clear its log."""
    compose("exec", "-T", "lb", "sh", "-c",
            f"cp /etc/nginx/lb/upstreams/{upstream}.conf /etc/nginx/upstream.conf && nginx -t -q && nginx -s reload")
    time.sleep(1.5)   # the old worker processes finish; the new ones start with no history
    compose("exec", "-T", "lb", "sh", "-c", ": > /var/log/nginx/lb.log")


READERS: dict = {}   # k6 run name -> (the thread reading its request lines, the lines read so far)
OTHERS: dict = {}    # k6 run name -> other Compose projects with running containers, seen at its start or end


def other_stacks() -> set:
    """Other Compose projects running on this Docker at this moment (load on the same laptop: kept with each run),
    and any other project's one-off `run` container (a load generator, most likely) by name."""
    out = run("docker", "ps", "--format", '{{.Label "com.docker.compose.project"}} {{.Names}}', check=False)
    found = set()
    for line in out.splitlines():
        project, _, cname = line.partition(" ")
        if project and project != "hld07":
            found.add(project)
            if "-run-" in cname:
                found.add(cname)
    return found


def k6(script: str, name: str, env: dict, background: bool = False):
    """One k6 run: its summary (.json, .txt) and every request's line (the script's console.log). The request lines
    come back over k6's stderr and stay in memory, so the run itself writes nothing to the laptop's disk (Docker
    shares this folder with Windows, and every write there is extra work on the laptop while it measures)."""
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
    for _ in range(120):   # another project's load generator running on this laptop (a one-off `run` container)? wait
        names = run("docker", "ps", "--format", "{{.Names}}", check=False).split()
        if not [n for n in names if "-run-" in n and not n.startswith("hld07-")]:
            break
        time.sleep(5)
    OTHERS[name] = other_stacks()
    args = ["docker", "compose", "run", "--rm", "-T", *(x for k, v in env.items() for x in ("-e", f"{k}={v}")),
            "k6", "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json",
            "--log-output=stderr", "--log-format=raw", script]
    out = open(RUNS / f"{name}.txt", "w", encoding="utf-8", newline="\n")
    p = subprocess.Popen(args, cwd=HERE, stdout=out, stderr=subprocess.PIPE, text=True, encoding="utf-8",
                         env={**os.environ, **{k: str(v) for k, v in STACK_ENV.items()}})
    lines: list[str] = []
    reader = threading.Thread(target=lambda: lines.extend(p.stderr), daemon=True)   # keeps the pipe from filling up
    reader.start()
    READERS[name] = (reader, lines)
    if background:
        return p
    if p.wait() != 0:
        reader.join()
        raise SystemExit(f"k6 failed: {name}\n" + (RUNS / f"{name}.txt").read_text(encoding="utf-8") +
                         "".join(l for l in lines if not l.startswith("{"))[-3000:])


def k6_requests(name: str) -> list[dict]:
    """The requests of a run (one JSON line each, from k6's stderr). Anything else k6 or Compose said there is added
    to the run's .txt."""
    reader, lines = READERS.pop(name)
    reader.join()
    OTHERS[name] = OTHERS.get(name, set()) | other_stacks()
    rows = [json.loads(line) for line in lines if line.startswith("{")]
    other = [line for line in lines if not line.startswith("{") and line.strip()]
    if other:
        with open(RUNS / f"{name}.txt", "a", encoding="utf-8", newline="\n") as f:
            f.write("".join(other))
    if rows and "t" in rows[0]:
        rows.sort(key=lambda r: r["t"])
    return rows


def container(service: str) -> str:
    return compose("ps", "-q", "--all", service).strip()


def ips() -> dict:
    """Each copy's address on the compose network (nginx logs addresses, not names)."""
    out = {}
    for s in ("app-1", "app-2", "app-3", "app-4"):
        cid = container(s)
        if cid:
            ip = run("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", cid).strip()
            out[f"{ip}:8000"] = s
    return out


def events(since: float, until: float) -> list[dict]:
    """Docker's own record of kills, pauses and starts, with the VM's clock (the clock k6's timestamps use)."""
    out = run("docker", "events", "--since", f"{since:.3f}", "--until", f"{until:.3f}",
              "--filter", "label=com.docker.compose.project=hld07", "--filter", "type=container",
              "--format", "{{json .}}")
    rows = []
    for line in out.splitlines():
        e = json.loads(line)
        if e.get("Action") in ("kill", "die", "pause", "unpause", "start", "stop"):
            rows.append({"t": e["timeNano"] / 1e6, "action": e["Action"],
                         "copy": e["Actor"]["Attributes"].get("com.docker.compose.service")})
    return rows


def lb_log(name: str, addr: dict) -> list[dict]:
    """nginx's line for every request of the run: what the user got, and every copy tried (in order)."""
    text = compose("exec", "-T", "lb", "cat", "/var/log/nginx/lb.log")
    rows = []
    for line in text.splitlines():
        msec, rtime, status, method, rest = line.split(" ", 4)
        ups, ustat, req = rest.split('" "')[0].strip('"'), rest.split('" "')[1].split('"')[0], rest.rsplit(" ", 1)[-1]
        tried = [addr.get(a.strip(), a.strip()) for a in ups.split(",") if a.strip()]
        rows.append({"t": float(msec) * 1000, "s": int(status), "m": method, "secs": float(rtime),
                     "tried": tried, "ustat": [u.strip() for u in ustat.split(",")], "id": req if req != "-" else "",
                     "raw": line})
    return rows


# ---------------------------------------------------------------- summarising a run (k6's log is deleted after)

def pct(sorted_ms: list[float], p: float) -> float:
    """The p-th percentile by nearest rank: the smallest time that p % of the requests were at or under."""
    if not sorted_ms:
        return 0.0
    k = max(1, -(-p * len(sorted_ms) // 100))
    return round(sorted_ms[int(k) - 1], 2)


def ok(r: dict) -> bool:
    return r["s"] in (200, 201)


def summarise(name: str, rows: list[dict], t0: float | None = None, slow_ms: float = 1000, **extra) -> dict:
    """Every request of a run, boiled down: totals, each copy's share and times, and second by second.
    Saved as <name>-summary.json and <name>-seconds.csv; k6's own log (one line a request) is then deleted."""
    t0 = t0 if t0 is not None else rows[0]["t"]
    span = max(r["t"] + r["ms"] for r in rows) - t0
    ms = sorted(r["ms"] for r in rows)
    copies = sorted({r["c"] for r in rows if r["c"]})
    per_copy = {}
    for c in copies:
        v = sorted(r["ms"] for r in rows if r["c"] == c)
        per_copy[c] = {"requests": len(v), "sharePct": round(100 * len(v) / len(rows), 2),
                       "medMs": pct(v, 50), "p99Ms": pct(v, 99), "maxMs": round(v[-1], 2)}
    statuses = {}
    for r in rows:
        key = f"{r.get('m', 'GET')} {r['s']}"
        statuses[key] = statuses.get(key, 0) + 1
    seconds = []
    last = int((max(r["t"] for r in rows) - t0) // 1000)
    for sec in range(last + 1):
        v = [r for r in rows if sec <= (r["t"] - t0) / 1000 < sec + 1]
        t = sorted(r["ms"] for r in v)
        seconds.append({"t": sec, "requests": len(v), "ok": sum(1 for r in v if ok(r) and r["ms"] <= slow_ms),
                        "slow": sum(1 for r in v if ok(r) and r["ms"] > slow_ms),
                        "failed": sum(1 for r in v if not ok(r)),
                        **{c: sum(1 for r in v if r["c"] == c) for c in copies},
                        "medMs": pct(t, 50), "p99Ms": pct(t, 99), "maxMs": round(t[-1], 2) if t else 0})
    out = {"name": name, "requests": len(rows), "perSecond": round(1000 * len(rows) / span, 2),
           "failed": sum(1 for r in rows if not ok(r)), "slow": sum(1 for r in rows if ok(r) and r["ms"] > slow_ms),
           "slowMs": slow_ms, "medMs": pct(ms, 50), "p99Ms": pct(ms, 99), "maxMs": round(ms[-1], 2),
           "copies": per_copy, "statuses": statuses, **extra,
           "otherStacks": sorted(OTHERS.get(name, ()))}   # other Compose projects running at the start or end
    (RUNS / f"{name}-summary.json").write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8", newline="\n")
    cols = ["t", "requests", "ok", "slow", "failed", *copies, "medMs", "p99Ms", "maxMs"]
    lines = [",".join(cols)] + [",".join(str(s[c]) for c in cols) for s in seconds]
    (RUNS / f"{name}-seconds.csv").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    return out


def idle() -> None:
    """Wait until every copy has worked through what it was sent (a /health request waits its turn in line)."""
    for c in COPIES:
        if container(c):
            compose("exec", "-T", c, "python", "-c",
                    "import urllib.request; urllib.request.urlopen('http://localhost:8000/health', timeout=300)")


STATS = """
import json, urllib.request
print(urllib.request.urlopen("http://localhost:8000/stats", timeout=300).read().decode())
"""


def stats() -> dict:
    """Each copy's own count: requests answered and seconds spent working on them (after its line has emptied)."""
    out = {}
    for c in COPIES:
        if container(c):
            out[c] = json.loads(compose("exec", "-T", c, "python", "-c", STATS))
    return out


def busy(before: dict, after: dict, span_ms: float) -> dict:
    """What each copy did during a run: requests, the time one took on average (its own clock: the real speed of
    the machine that moment), and how busy it was (time working / the run's length, first request to last answer)."""
    out = {}
    for c in after:
        n = after[c]["answered"] - before[c]["answered"]
        secs = after[c]["busySeconds"] - before[c]["busySeconds"]
        out[c] = {"answered": n, "busySeconds": round(secs, 3), "msPerRequest": round(1000 * secs / n, 2) if n else 0,
                  "busyPct": round(100 * secs / (span_ms / 1000), 1)}
    return out


def open_load(name: str, upstream: str, rate: int, seconds: int, **env) -> dict:
    """RATE requests a second at random moments through the load balancer with UPSTREAM; summarised, with how busy
    each copy was."""
    idle()
    use(upstream)
    before = stats()
    k6("traffic.js", name, {"RATE": rate, "DURATION": f"{seconds}s", "RUN": name.replace("/", "-"), **env})
    idle()
    after = stats()
    rows = k6_requests(name)
    span = max(r["t"] + r["ms"] for r in rows) - rows[0]["t"]
    return summarise(name, rows, upstream=upstream, rate=rate, seconds=seconds, work=busy(before, after, span))


# ---------------------------------------------------------------- the parts

ROUNDS = 3   # timed runs are repeated, interleaved (A B C, A B C, A B C): a laptop pauses now and then

LAYER_MODES = {   # how the request reaches a copy (the copies do no work here, so only the path is timed)
    "direct": {"TARGET": "http://app-1:8000"},          # straight to one copy, no load balancer
    "l4": {"TARGET": "http://lb:81"},                   # through nginx's TCP proxy
    "l7": {"TARGET": "http://lb"},                      # through nginx's HTTP proxy
    "l7-tls": {"TARGET": "https://lb"},                 # the same over TLS, connections reused
    "l7-tls-new": {"TARGET": "https://lb", "NEW_CONN": "1"},   # TLS, a new connection (and handshake) every time
}
LAYER_RATE, LAYER_SECONDS = 50, 10

SLOW_RATE, SLOW_SECONDS = 60, 20            # app-3 on a slower machine (4x the work); 60 a second in all
SLOW_WORK = 4                               # times the normal work
METHODS = ("round-robin", "least-conn", "random-two")

FAST_RATE, FAST_SECONDS = 120, 20           # the change request: app-1 on a machine twice as fast (half the work)
FLAT_USERS, FLAT_SECONDS = 32, 10
WEIGHT_METHODS = ("round-robin", "weighted", "least-conn")

FAIL_RATE, FAIL_SECONDS, FAIL_AT, POST_PCT = 40, 30, 8, 20     # 40 a second, 1 in 5 a booking; the copy fails at 8 s
# All rates are gentle on purpose: under load on this laptop a request's work took 9-30 ms, median 15 (each copy's /stats), often more
# than the 10-11 ms it takes alone, and at higher rates the laptop's own slow moments pushed healthy copies past the
# 2 s timeout too.
HANG_FOR = 15                                                  # a frozen copy wakes up again after 15 s

HASH_USERS = 1000
L4L7_SECONDS = 15


def work_of(factor: float) -> int:
    return int(int(os.environ.get("WORK", "300000")) * factor)


TIME_WORK = """
import time, app
ts = []
for _ in range(50):
    t = time.perf_counter(); app.work(app.WORK); ts.append(time.perf_counter() - t)
ts.sort()
print(f"one request's work (WORK={app.WORK}): fastest {ts[0] * 1000:.2f} ms, median {ts[25] * 1000:.2f} ms of 50")
"""

FETCH = """
import ssl, sys, urllib.request
tls = ssl.create_default_context(cafile="/certs/lb.crt")   # trust the load balancer's own (self-signed) certificate
r = urllib.request.urlopen(sys.argv[1], context=tls)
print(r.status, "X-Served-By:", r.headers["X-Served-By"])
print(r.read().decode())
"""

TEST_CONFIGS = """
for f in /etc/nginx/lb/upstreams/*.conf; do
  cp "$f" /tmp/upstream.conf
  sed 's#/etc/nginx/upstream.conf#/tmp/upstream.conf#' /etc/nginx/nginx.conf > /tmp/nginx.conf
  echo "== $(basename "$f")"; nginx -t -c /tmp/nginx.conf 2>&1
done
"""


def env() -> None:
    """Versions, one request's work, every config tested with nginx -t, and proof that open-source nginx has no
    active health checks (lb/active-health-check.conf)."""
    fresh(COPIES + ("app-4",))   # app-4 too: the 4-copy configs name it
    sh = lambda service, cmd: compose("exec", "-T", service, "sh", "-c", cmd, check=False).strip()
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        sh("lb", "nginx -v 2>&1"),
        sh("app-1", "python -V"),
        compose("run", "--rm", "-T", "k6", "version").strip().splitlines()[0],
        compose("exec", "-T", "app-1", "python", "-c", TIME_WORK).strip(),
    ]
    out = RUNS / "env"
    out.mkdir(parents=True, exist_ok=True)
    (out / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    (out / "active-health-check-test.txt").write_text(
        sh("lb", "nginx -t -c /etc/nginx/lb/active-health-check.conf 2>&1") + "\n", encoding="utf-8", newline="\n")
    (out / "config-tests.txt").write_text(sh("lb", TEST_CONFIGS) + "\n", encoding="utf-8", newline="\n")
    (out / "lb.crt").write_text(sh("lb", "cat /certs/lb.crt") + "\n", encoding="utf-8", newline="\n")
    # one answer each way in: HTTP through nginx (L7), HTTPS (nginx ends TLS), TCP (L4: nginx adds no headers)
    answers = [f"{url}\n{compose('exec', '-T', 'app-1', 'python', '-c', FETCH, url).strip()}"
               for url in ("http://lb/page", "https://lb/page", "http://lb:81/page")]
    (out / "answers.txt").write_text("\n\n".join(answers) + "\n", encoding="utf-8", newline="\n")


def layers() -> None:
    """Follow a request: straight to a copy, through nginx at L4 and at L7, over TLS (reused and new connections)."""
    fresh(COPIES, WORK=0)
    use("round-robin")
    for n in range(1, ROUNDS + 1):
        for mode, env_ in LAYER_MODES.items():
            name = f"layers/round-{n}/{mode}"
            k6("traffic.js", name, {"RATE": LAYER_RATE, "DURATION": f"{LAYER_SECONDS}s", **env_})
            rows = k6_requests(name)
            new = [r for r in rows if r["conn"] > 0.05]   # requests that had to open a connection first
            summarise(name, rows, mode=mode, newConnections=len(new),
                      connMedMs=pct(sorted(r["conn"] for r in new), 50),
                      tlsMedMs=pct(sorted(r["tls"] for r in rows if r["tls"] > 0), 50),
                      totalMedMs=pct(sorted(r["ms"] + r["conn"] for r in rows), 50),
                      reusedMedMs=pct(sorted(r["ms"] for r in rows if r["conn"] <= 0.05), 50))


def slow() -> None:
    """One copy on a slower machine: round robin vs least connections vs two random choices, three rounds each.
    Plus the same load with three equal copies (the baseline)."""
    for n in range(1, ROUNDS + 1):
        fresh(COPIES)
        open_load(f"slow/round-{n}/equal-round-robin", "round-robin", SLOW_RATE, SLOW_SECONDS)
        fresh(COPIES, APP3_WORK=work_of(SLOW_WORK))
        for m in METHODS:
            open_load(f"slow/round-{n}/{m}", m, SLOW_RATE, SLOW_SECONDS)


def weights() -> None:
    """The change request: app-1 is twice as fast (half the work). Round robin vs weight=2 vs least connections:
    flat out (32 people asking again the moment they're answered), and at 270 requests a second."""
    for n in range(1, ROUNDS + 1):
        fresh(COPIES, APP1_WORK=work_of(0.5))
        for m in WEIGHT_METHODS:
            idle()
            use(m)
            name = f"weights/round-{n}/{m}-flat-out"
            before = stats()
            k6("flat_out.js", name, {"USERS": FLAT_USERS, "DURATION": f"{FLAT_SECONDS}s"})
            after = stats()
            rows = k6_requests(name)
            span = max(r["t"] + r["ms"] for r in rows) - rows[0]["t"]
            summarise(name, rows, upstream=m, users=FLAT_USERS, seconds=FLAT_SECONDS, work=busy(before, after, span))
            open_load(f"weights/round-{n}/{m}", m, FAST_RATE, FAST_SECONDS)


def hashing() -> None:
    """Hashing by user: which copy each of 1,000 users lands on with 3 copies, then 4 (one added), then 2 (one
    removed); plain hashing (hash mod N) vs consistent hashing. Counts, not timings: one run each."""
    fresh(("app-1", "app-2", "app-3", "app-4"), WORK=0)
    table = {}
    for kind in ("hash", "consistent"):
        for n in (3, 4, 2):
            cfg = f"{kind}-{n}"
            use(cfg)
            name = f"hash/{cfg}"
            k6("users.js", name, {"USERS": HASH_USERS})
            rows = k6_requests(name)
            assert all(r["s"] == 200 for r in rows), cfg
            table[cfg] = {r["u"]: r["c"] for r in rows}
    users = sorted(table["hash-3"])
    cols = list(table)
    lines = [",".join(["user", *cols])] + [",".join([u, *(table[c][u] for c in cols)]) for u in users]
    (RUNS / "hash" / "users.csv").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def l4l7() -> None:
    """Three clients on one connection each (40, 20 and 10 requests a second): L4 (TCP) vs L7 (HTTP), per copy."""
    for n in range(1, ROUNDS + 1):
        fresh(COPIES)
        use("round-robin")
        for mode, target in (("l4", "http://lb:81"), ("l7", "http://lb")):
            idle()
            name = f"l4l7/round-{n}/{mode}"
            k6("clients.js", name, {"TARGET": target, "DURATION": f"{L4L7_SECONDS}s"})
            rows = k6_requests(name)
            per_client = {}
            for cl in ("busy", "medium", "quiet"):
                v = [r for r in rows if r["client"] == cl]
                per_client[cl] = {"requests": len(v), "copies": {c: sum(1 for r in v if r["c"] == c) for c in COPIES}}
            summarise(name, rows, mode=mode, clients=per_client)


def failure(name: str, upstream: str, how: str, back_after: float | None = None) -> None:
    """FAIL_RATE (40) requests a second, 1 in 5 a booking, through the load balancer; at 8 s app-2 fails:
       crash  its program is killed (kill -9) but the machine stays up: new connections are refused at once
       kill   docker kill: the whole machine is gone, nothing answers at all
       pause  docker pause: the machine freezes, connected but silent; after `back_after` s it wakes up
    k6's requests, nginx's own log (which copies each request tried) and every copy's bookings are kept."""
    fresh(COPIES)
    use(upstream)
    addr = ips()
    start = time.time()
    p = k6("traffic.js", name, {"RATE": FAIL_RATE, "DURATION": f"{FAIL_SECONDS}s", "POST_PCT": POST_PCT,
                                "RUN": name.replace("/", "-")}, background=True)
    time.sleep(FAIL_AT + 1.5)   # k6 takes a moment to start; the times below come from the VM's own clock
    marks = []
    if how == "crash":
        ns = compose("exec", "-T", "app-2", "sh", "-c", "date +%s%N; kill -9 $(cat /tmp/app.pid)").split()[0]
        marks.append({"t": int(ns) / 1e6, "action": "crash", "copy": "app-2"})
    else:
        compose(how, "app-2")
    if back_after:
        time.sleep(back_after)
        compose("unpause", "app-2")
    if p.wait() != 0:
        raise SystemExit(f"k6 failed: {name}")
    time.sleep(3)   # a copy that was frozen works through what it had swallowed
    rows = k6_requests(name)
    t0 = rows[0]["t"]
    marks += [e for e in events(start, time.time()) if e["copy"] == "app-2" and e["action"] in ("kill", "pause", "unpause")]
    marks = [{**e, "atS": round((e["t"] - t0) / 1000, 3)} for e in sorted(marks, key=lambda e: e["t"])]
    log = lb_log(name, addr)
    fail_t = marks[0]["t"] if marks else t0 + FAIL_AT * 1000
    early = sorted(r["ms"] for r in rows if r["t"] < fail_t)   # the requests sent before the copy failed
    before = {"requests": len(early), "medMs": pct(early, 50), "p99Ms": pct(early, 99),
              "failed": sum(1 for r in rows if r["t"] < fail_t and not ok(r))}
    booked = {}
    for c in COPIES:
        if how == "kill" and c == "app-2":
            continue   # gone, with whatever it had booked
        booked[c] = compose("exec", "-T", c, "sh", "-c", "cat /tmp/bookings.log 2>/dev/null || true").split()
    posts = [r for r in rows if r["m"] == "POST"]
    copies_of = {}
    for c, ids in booked.items():
        for i in ids:
            copies_of.setdefault(i, []).append(c)
    bookings = {
        "posts": len(posts),
        "clientOk": sum(1 for r in posts if ok(r)),
        "clientFailed": sum(1 for r in posts if not ok(r)),
        "failedButBooked": sum(1 for r in posts if not ok(r) and r["id"] in copies_of),   # an error, yet booked
        "failedByCopy": {c: sum(1 for r in posts if not ok(r) and copies_of.get(r["id"]) == [c]) for c in booked},
        "bookedTwice": sum(1 for cs in copies_of.values() if len(cs) > 1),               # booked by two copies
        "notBooked": None if how == "kill" else sum(1 for r in posts if r["id"] not in copies_of),
    }
    tries = {"requests": len(log), "retried": sum(1 for l in log if len(l["tried"]) > 1),
             "noLiveCopy": sum(1 for l in log if l["tried"] == ["app"]),
             "byFirstTry": {c: sum(1 for l in log if l["tried"] and l["tried"][0] == c) for c in COPIES},
             "errorsAtS": [round((l["t"] - t0) / 1000, 3) for l in log if l["s"] >= 500]}   # every error nginx sent
    sample = [l for l in log if l["s"] >= 500 or len(l["tried"]) > 1][:12]   # nginx's first failures and retries
    summarise(name, rows, t0=t0, slow_ms=500, upstream=upstream, how=how, events=marks, bookings=bookings, addresses=addr,
              rate=FAIL_RATE, postPct=POST_PCT, failAtS=FAIL_AT, backAfterS=back_after, before=before,
              nginx=tries, nginxSample=[{**l, "atS": round((l["t"] - t0) / 1000, 3)} for l in sample])


def fail() -> None:
    """A copy fails mid-load: its program crashes (with and without retries), it freezes (with nginx's default
    retries, and with POSTs retried too), three rounds each, interleaved: the counts depend on which requests were
    in flight at that moment. And once: the whole machine disappears."""
    for n in range(1, ROUNDS + 1):
        failure(f"fail/round-{n}/crash-no-retry", "failover-no-retry", "crash")
        failure(f"fail/round-{n}/crash", "failover", "crash")
        failure(f"fail/round-{n}/frozen", "failover", "pause", back_after=HANG_FOR)
        failure(f"fail/round-{n}/frozen-retry-post", "failover-retry-post", "pause", back_after=HANG_FOR)
    failure("fail/gone", "failover", "kill")


PARTS = {"env": env, "layers": layers, "fail": fail, "slow": slow, "weights": weights, "hash": hashing, "l4l7": l4l7}

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", nargs="*", choices=list(PARTS))
    a = ap.parse_args()
    RUNS.mkdir(exist_ok=True)
    try:
        for part in a.only or list(PARTS):
            print(f"== {part} {time.strftime('%H:%M:%S')}", flush=True)
            PARTS[part]()
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2")
    print("done", time.strftime('%H:%M:%S'), flush=True)
