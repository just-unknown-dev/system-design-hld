"""Runs every HLD12 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2) and the images pinned in compose.yaml (and hld03-app: see README.md). About 25 minutes.
    python run_experiments.py                 # everything
    python run_experiments.py --quick         # a smoke test of the whole pipeline (tiny runs; delete its runs/)
    python run_experiments.py --only trace    # one part: env, unit, trace, edge, memory, bench, distributed,
                                              #   latency, failure, manners, change (several: --only edge,memory)
"""
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"

ROUNDS = 3                                         # timed runs and random counts: three rounds, interleaved
BURST_N, BURST_CONNS = 1000, 60                    # one key's requests at once, through three copies
STEADY_RATE, STEADY_SECONDS, STEADY_KEYS = 300, 20, 1000   # the cost of a check that says yes
FAIL_SECONDS, KILL_AT, BACK_AT = 40, 10, 25        # Redis killed at 10 s, started again at 25 s
MANNERS_WANT = 150                                 # answers each client wants
BENCH_N, BENCH_CONNS, BENCH_KEYS = 200_000, 50, 100_000
ALGORITHMS = ("fixed_window", "sliding_log", "sliding_window_counter", "token_bucket", "leaky_bucket")

if "--quick" in sys.argv:  # a smoke test of the pipeline (tiny runs; don't keep its runs/)
    ROUNDS, STEADY_SECONDS, MANNERS_WANT, BENCH_N = 1, 3, 105, 20_000
    FAIL_SECONDS, KILL_AT, BACK_AT = 14, 4, 8


def run(*args: str, env: dict | None = None, save: str | None = None, check: bool = True) -> str:
    """Run a command in this folder; optionally save its output (stdout) under runs/."""
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **(env or {})}, capture_output=True, text=True, encoding="utf-8")
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def load(name: str):
    return json.loads((RUNS / name).read_text(encoding="utf-8"))


class Stack:
    """The copies' switches (LIMITER, FAIL, PLANS) for every docker compose call."""

    def __init__(self, **switches: str) -> None:
        self.env = {"LIMITER": "redis", "FAIL": "open", "PLANS": "plans.json", **switches}

    def compose(self, *args: str, **kw) -> str:
        return run("docker", "compose", *args, env=self.env, **kw)

    def fresh(self) -> "Stack":
        self.compose("down", "-v", "--remove-orphans", "--timeout", "2")
        self.compose("up", "-d", "--wait", "gateway")
        return self

    def switch(self, **switches: str) -> None:
        """New copies with other switches, and a new gateway (nginx looks the copies' addresses up when it starts)."""
        self.env.update(switches)
        self.compose("up", "-d", "--wait", "--force-recreate", "app1", "app2", "app3", "gateway")

    def tool(self, *args: str, save: str | None = None) -> str:
        for a in args:   # the folders a tool writes into (runs/ is mounted at /runs)
            if a.startswith("/runs/"):
                (RUNS / a[6:]).parent.mkdir(parents=True, exist_ok=True)
        return self.compose("run", "--rm", "-T", "tools", *args, save=save)

    def redis(self, *args: str) -> str:
        return self.compose("exec", "-T", "redis", "redis-cli", *args).strip()

    def stats(self) -> dict:
        """Each copy's own counts (GET /stats)."""
        out = {}
        for c in ("app1", "app2", "app3"):
            out[c] = json.loads(self.compose("exec", "-T", c, "python", "-c",
                                             "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8000/stats').read().decode())"))
        return out

    def clock_offset(self) -> float:
        """Docker's VM keeps its own clock, a little off the laptop's; the clients, nginx and Redis use the VM's.
        VM time ≈ laptop time + this (best of 5)."""
        best = (9e9, 0.0)
        for _ in range(5):
            t0 = time.time()
            vm = float(self.compose("exec", "-T", "app1", "python", "-c", "import time; print(time.time())"))
            t1 = time.time()
            best = min(best, (t1 - t0, vm - (t0 + t1) / 2))
        return round(best[1], 3)

    def safe_minute(self, offset: float, earliest: float = 3, latest: float = 45) -> None:
        """Wait until the VM clock is between `earliest` and `latest` seconds into a minute, so a short run stays
        inside one fixed window (and the sliding windows' previous minute is empty for a fresh key)."""
        s = (time.time() + offset) % 60
        if s > latest:
            time.sleep(60 - s + earliest)
        elif s < earliest:
            time.sleep(earliest - s)


# ── parts ─────────────────────────────────────────────────────────────────────────────────────────

def env() -> None:
    rd = "redis:alpine@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2"
    ng = "nginx:alpine@sha256:785835ea65db4bba6f021acc0f3be91b0fef76a53fe41f8588c6698d2aed0606"
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name", check=False).strip(),
        run("docker", "run", "--rm", "hld03-app", "python", "-V").strip(),
        run("docker", "run", "--rm", rd, "redis-server", "--version").strip(),
        subprocess.run(["docker", "run", "--rm", ng, "nginx", "-v"], capture_output=True, text=True).stderr.strip(),
        run("docker", "run", "--rm", "hld03-app", "pip", "freeze").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def unit() -> None:
    """Each algorithm's promise and flaw, tested with a fake clock, in memory and in Redis."""
    s = Stack().fresh()
    s.tool("python", "-m", "pytest", "-v", "-p", "no:cacheprovider", "test_limiters.py", save="unit/pytest.txt")


def trace() -> None:
    """The recorded trace: the plan sent on time through nginx's own limiter (/gw/: a leaky bucket, 100 a minute);
    nginx writes down when each request arrived and what it did; then all five algorithms replay those arrivals."""
    s = Stack(LIMITER="none").fresh()
    (RUNS / "trace").mkdir(parents=True, exist_ok=True)
    s.tool("sh", "-c", "python trace_plan.py > /runs/trace/plan.json")
    s.tool("python", "client.py", "trace", "/runs/trace/plan.json", "/runs/trace/client.json", "--path", "/gw/hello",
           "--key", "trace")
    log = s.compose("exec", "-T", "gateway", "cat", "/var/log/nginx/trace.log")
    (RUNS / "trace" / "nginx-trace.log").write_text(log, encoding="utf-8", newline="\n")
    save_json("trace/copies.json", s.stats())
    plan = {p["seq"]: p for p in load("trace/plan.json")["requests"]}
    t0 = load("trace/client.json")["t0Ms"]
    recorded = []
    for line in log.splitlines():   # $msec $request_time $status $limit_req_status key seq
        msec, rt, status, lrs, key, seq = line.split()
        arrival = float(msec) * 1000 - float(rt) * 1000
        recorded.append({"seq": int(seq), "arrivalMs": round(arrival - t0, 3), "kind": plan[int(seq)]["kind"],
                         "nginx": {"status": int(status), "limitReq": lrs, "heldMs": round(float(rt) * 1000)}})
    save_json("trace/recorded.json", {"t0Ms": t0, "requests": sorted(recorded, key=lambda x: x["seq"])})
    s.tool("python", "replay.py", "/runs/trace/recorded.json", "/runs/trace/replay.json", save="trace/replay.txt")


def edge() -> None:
    """A minute's quota on each side of a minute boundary (100 requests in the last half second, 100 in the
    first), for each algorithm, live: the copies ask Redis (Redis's own clock). Three boundaries in a row."""
    s = Stack(LIMITER="redis").fresh()
    s.redis("FLUSHALL")
    s.tool("python", "client.py", "edge", "/runs/edge/edge.json", "--rounds", str(ROUNDS))


def memory() -> None:
    s = Stack().fresh()
    s.tool("python", "memory.py", "/runs/memory/memory.json", save="memory/memory.txt")


def bench() -> None:
    """How many limiter checks one Redis (1 CPU) answers a second: redis-benchmark, 50 connections, every check a
    real EVALSHA of the script with Redis's own clock, on 100,000 random keys. Three rounds, interleaved."""
    s = Stack().fresh()
    shas = json.loads(s.tool("python", "-c", "import json, redis; from limiters import LUA, ALGORITHMS; "
                             "r = redis.Redis.from_url('redis://redis:6379/0'); "
                             "print(json.dumps({a: r.script_load((LUA / f'{a}.lua').read_text()) for a in ALGORITHMS}))"))
    for rnd in range(1, ROUNDS + 1):
        for algo in ALGORITHMS:
            s.redis("FLUSHALL")
            s.compose("run", "--rm", "-T", "bench", "redis-benchmark", "-h", "redis", "-c", str(BENCH_CONNS),
                      "-n", str(BENCH_N), "-r", str(BENCH_KEYS), "--csv", "EVALSHA", shas[algo], "1",
                      f"rl:{algo}:user-__rand_int__", "100", "60000", "", "m-__rand_int__",
                      save=f"bench/round-{rnd}/{algo}.csv")
            print(f"   bench round {rnd} {algo}: {(RUNS / f'bench/round-{rnd}/{algo}.csv').read_text().strip()}", flush=True)
    save_json("bench/shas.json", shas)


def distributed() -> None:
    """One key, 1,000 requests at once through three copies: each copy counting in its own memory (local), a shared
    count in Redis read and written as separate commands (racy), and one Lua script in Redis (redis)."""
    s = Stack().fresh()
    offset = s.clock_offset()
    for rnd in range(1, ROUNDS + 1):
        for mode in ("local", "racy", "redis"):
            s.switch(LIMITER=mode)
            s.safe_minute(offset)
            s.tool("python", "client.py", "burst", f"/runs/distributed/round-{rnd}/{mode}.json", "--key",
                   f"burst-{mode}-{rnd}-{int(time.time())}", "--n", str(BURST_N), "--conns", str(BURST_CONNS))
            b = load(f"distributed/round-{rnd}/{mode}.json")
            print(f"   distributed round {rnd} {mode}: allowed {b['allowed']}, by copy "
                  f"{ {k: v['allowed'] for k, v in b['byCopy'].items()} }, {b['spanMs']} ms", flush=True)



def racecount() -> None:
    """Why the racy version let so many through: one more racy burst, then the count Redis was left holding
    (each check wrote back the count it read plus one, so checks that overlapped overwrote each other)."""
    s = Stack(LIMITER="racy").fresh()
    offset = s.clock_offset()
    s.safe_minute(offset)
    key = f"burst-racecount-{int(time.time())}"
    s.tool("python", "client.py", "burst", "/runs/distributed/racecount.json", "--key", key, "--n", str(BURST_N),
           "--conns", str(BURST_CONNS))
    b = load("distributed/racecount.json")
    stored = s.redis("HGETALL", f"rl:sliding_window_counter:{key}").split()
    b["storedCount"] = dict(zip(stored[::2], stored[1::2]))
    save_json("distributed/racecount.json", b)
    print(f"   racecount: allowed {b['allowed']}, Redis holds {b['storedCount']}", flush=True)

def latency() -> None:
    """What the check costs when it says yes: 300 requests a second for 20 s, spread over 1,000 keys, with no
    limiter, an in-memory one, and Redis. Three rounds, interleaved."""
    s = Stack().fresh()
    for rnd in range(1, ROUNDS + 1):
        for mode in ("none", "local", "redis"):
            s.switch(LIMITER=mode)
            s.redis("FLUSHALL")
            time.sleep(2)
            s.tool("python", "client.py", "steady", f"/runs/latency/round-{rnd}/{mode}.json", "--rate", str(STEADY_RATE),
                   "--seconds", str(STEADY_SECONDS), "--keys", str(STEADY_KEYS), "--seed", str(rnd))
            x = load(f"latency/round-{rnd}/{mode}.json")
            print(f"   latency round {rnd} {mode}: med {x['medMs']} p99 {x['p99Ms']} ms, check med {x['checkMedUs']} "
                  f"p99 {x['checkP99Us']} us, {x['statuses']}", flush=True)


def failure() -> None:
    """Redis killed at KILL_AT s and started again at BACK_AT s, while a normal client (1 a second) and an abusive
    one (30 a second) use the API: fail open, fail closed, and a fallback to each copy's own count."""
    s = Stack().fresh()
    for mode in ("open", "closed", "local"):
        s.switch(LIMITER="redis", FAIL=mode)
        s.redis("FLUSHALL")
        offset = s.clock_offset()
        s.safe_minute(offset, latest=15)   # the whole run inside as few minutes as possible
        events = []

        def chaos(launched: float) -> None:
            time.sleep(max(0.0, launched + 1 + KILL_AT - time.time()))
            s.compose("kill", "redis")
            events.append({"vmMs": round((time.time() + offset) * 1000), "event": "Redis killed"})
            time.sleep(max(0.0, launched + 1 + BACK_AT - time.time()))
            s.compose("start", "redis")
            events.append({"vmMs": round((time.time() + offset) * 1000), "event": "Redis started"})

        t = threading.Thread(target=chaos, args=(time.time() + 1.5,))   # docker compose run takes ~1.5 s to start
        t.start()
        s.tool("python", "client.py", "failure", f"/runs/failure/{mode}.json", "--seconds", str(FAIL_SECONDS),
               "--tag", mode)
        t.join()
        x = load(f"failure/{mode}.json")
        x["events"] = [{**e, "t": round((e["vmMs"] - x["t0Ms"]) / 1000, 2)} for e in events]
        x["clockOffsetS"] = offset
        x["copies"] = s.stats()
        save_json(f"failure/{mode}.json", x)
        print(f"   failure {mode}: events {x['events']}", flush=True)


def manners() -> None:
    """A polite client and a hammering one, each wanting 150 answers; and real answers, curl -i style."""
    s = Stack(LIMITER="redis").fresh()
    s.redis("FLUSHALL")
    s.tool("python", "client.py", "show", "/runs/manners/curl.txt", "first:user-42:1", "hundredth:user-42:99",
           "hundred-and-first:user-42:1")
    s.redis("FLUSHALL")
    s.tool("python", "client.py", "manners", "/runs/manners/manners.json", "--want", str(MANNERS_WANT))
    save_json("manners/copies.json", s.stats())


def change() -> None:
    """The change request, free and pro plans from config (plans_v2.json): the tests, real counts and answers."""
    s = Stack(LIMITER="redis", PLANS="plans_v2.json").fresh()
    offset = s.clock_offset()
    s.redis("FLUSHALL")
    s.safe_minute(offset, latest=40)
    s.tool("python", "-m", "pytest", "-v", "-p", "no:cacheprovider", "test_plans.py", save="change/pytest.txt")
    s.redis("FLUSHALL")
    s.safe_minute(offset)
    for key in ("free-customer", "acme-pro"):
        s.tool("python", "client.py", "burst", f"/runs/change/{key}.json", "--key", key, "--n", "1500", "--conns", "30")
    s.redis("FLUSHALL")
    s.tool("python", "client.py", "show", "/runs/change/curl.txt", "free-first:free-shop:1", "pro-first:acme-pro:1")


PARTS = {"env": env, "unit": unit, "trace": trace, "edge": edge, "memory": memory, "bench": bench,
         "distributed": distributed, "racecount": racecount, "latency": latency, "failure": failure, "manners": manners, "change": change}

if __name__ == "__main__":
    only = sys.argv[sys.argv.index("--only") + 1].split(",") if "--only" in sys.argv else list(PARTS)
    RUNS.mkdir(exist_ok=True)
    failed = []
    try:
        for name in only:
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            try:
                PARTS[name]()
            except (Exception, SystemExit) as e:  # one part failing doesn't stop the others
                import traceback
                traceback.print_exc()
                print(f"!! {name} failed: {str(e)[:2000]}", flush=True)
                failed.append(name)
    finally:
        Stack().compose("down", "-v", "--remove-orphans", "--timeout", "2")
    print(f"done {time.strftime('%H:%M:%S')}" + (f" (failed: {', '.join(failed)})" if failed else ""), flush=True)
    sys.exit(1 if failed else 0)
