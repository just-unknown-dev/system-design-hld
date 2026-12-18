"""Runs every HLD06 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml (and hld03-app: see README.md). About 30 minutes.
    python run_experiments.py                    # everything
    python run_experiments.py --quick            # a smoke test of the whole pipeline in a few minutes (tiny runs)
    python run_experiments.py --only cache       # one part: env, estimate, collisions, ids, redirect, cache,
                                                 #           clicks, failures, change (several: --only ids,cache)
"""
import csv
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TMP = RUNS / "tmp"   # the click lists (made by traffic.py) and k6's raw rows; deleted at the end

LINKS = 1_000_000                       # short links in the database
KEYS = 1_000_000                        # spare keys in the key pool
COLLISION_URLS, COLLISION_SEEDS = 1_000_000, (1, 2, 3)   # the birthday problem: three different sets of URLs
ID_METHODS = ("counter", "hash", "pool", "pool-wait", "pool-batch")
ID_CREATORS, ID_SECONDS, ID_ROUNDS = (1, 16), 6, 3
RATE, SECONDS, ROUNDS = 1500, 40, 3     # the redirect runs: clicks a second, how long, how many rounds
WARM_CLICKS, WARM_USERS = 120_000, 32   # clicks sent before each cached run starts (a cache that has been running)
FAIL_SECONDS, KILL_AT, BACK_AT = 60, 20, 35   # the failure runs: a part is killed at 20 s and started at 35 s

if "--quick" in sys.argv:  # a smoke test of the whole pipeline (tiny runs; don't keep its runs/)
    LINKS = KEYS = 20_000
    COLLISION_URLS, COLLISION_SEEDS = 20_000, (1, 2, 3)
    ID_SECONDS, ID_ROUNDS, ROUNDS, SECONDS, WARM_CLICKS = 1, 1, 1, 5, 3000
    FAIL_SECONDS, KILL_AT, BACK_AT = 14, 4, 8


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
    """The app's switches (CACHE, CLICKS, REDIRECT…) for every docker compose call."""

    def __init__(self, **switches: str) -> None:
        self.env = {"CACHE": "redis", "CLICKS": "off", "REDIRECT": "302", "STATS": "1", **switches}

    def compose(self, *args: str, **kw) -> str:
        return run("docker", "compose", *args, env=self.env, **kw)

    def fresh(self, seed: bool = True) -> "Stack":
        """An empty database (on a fresh disk volume) and cache; then a million links and a million spare keys."""
        self.compose("down", "-v", "--remove-orphans", "--timeout", "2")
        self.compose("up", "-d", "--wait", "db", "redis", "app")
        if seed:
            save = "seed.json" if not (RUNS / "seed.json").exists() else None
            self.tool("python", "seed.py", save=save)
        return self

    def switch(self, **switches: str) -> None:
        """Restart the app (and only the app) with other switches."""
        self.env.update(switches)
        self.compose("up", "-d", "--wait", "--force-recreate", "app")

    def tool(self, *args: str, save: str | None = None) -> str:
        return self.compose("run", "--rm", "-T", "-e", f"LINKS={LINKS}", "-e", f"KEYS={KEYS}", "tools", *args, save=save)

    def sql(self, query: str) -> str:
        return self.compose("exec", "-T", "db", "psql", "-U", "postgres", "-d", "shortener", "-Atc", query).strip()

    def redis(self, *args: str) -> str:
        return self.compose("exec", "-T", "redis", "redis-cli", *args).strip()

    def k6(self, name: str, clicks: str, rate: int, seconds: int) -> None:
        """Clicks at `rate` a second for `seconds` (load/redirects.js): k6's summary (<name>.json, .txt) and every
        request, summarised into <name>-latency.json."""
        (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
        self.compose("run", "--rm", "-T", "-e", f"RATE={rate}", "-e", f"DURATION={seconds}s",
                     "-e", f"CLICKS_FILE=/runs/tmp/{clicks}", "-e", "K6_CSV_TIME_FORMAT=unix_milli",
                     "k6", "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json", "--out=csv=/runs/tmp/raw.csv",
                     "redirects.js", save=f"{name}.txt")
        requests_from_raw(name)

    def warm(self, name: str, clicks: str) -> None:
        """Every click in a list, as fast as the answers come back (load/warm.js): fills the cache."""
        (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
        self.compose("run", "--rm", "-T", "-e", f"USERS={WARM_USERS}", "-e", f"CLICKS_FILE=/runs/tmp/{clicks}",
                     "k6", "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json", "warm.js", save=f"{name}.txt")

    def cpu(self, *services: str) -> dict[str, int]:
        """CPU time each container has used so far, in microseconds (its cgroup's own count)."""
        out = {}
        for svc in services:
            stat = self.compose("exec", "-T", svc, "cat", "/sys/fs/cgroup/cpu.stat")
            out[svc] = int(next(l.split()[1] for l in stat.splitlines() if l.startswith("usage_usec")))
        return out

    def wal(self) -> dict[str, float]:
        """Postgres's own counts of its write-ahead log: records, bytes, and how often (and how long, ms) it waited
        for the disk to confirm a write (wal_sync: one per commit that had to reach the disk)."""
        v = self.sql("SELECT wal_records, wal_bytes, wal_write, wal_sync, wal_sync_time FROM pg_stat_wal").split("|")
        return dict(zip(("records", "bytes", "writes", "syncs", "syncMs"), map(float, v)))

    def clock_offset(self) -> float:
        """Docker's VM keeps its own clock, a little off the laptop's. k6, the app and the writer stamp times with the
        VM's; our kill / start events and queue samples use the laptop's. VM time ≈ laptop time + this (best of 5)."""
        best = (9e9, 0.0)
        for _ in range(5):
            t0 = time.time()
            vm = float(self.compose("exec", "-T", "app", "python", "-c", "import time; print(time.time())"))
            t1 = time.time()
            best = min(best, (t1 - t0, vm - (t0 + t1) / 2))
        return round(best[1], 3)

    def logs(self, service: str, since: float) -> list[str]:
        return self.compose("logs", "--no-log-prefix", "--since", str(int(since)), service).splitlines()

    def stats_lines(self, since: float) -> list[dict]:
        """The app's per-second counts (STATS=1): redirects, cache hits and misses, database lookups, cache errors."""
        return [json.loads(l) for l in self.logs("app", since) if l.startswith("{")]


EDGES = [0, 0.5, 1, 1.5, 2, 3, 4, 5, 7.5, 10, 15, 20, 30, 50, 100, 200, 500, 1000, 5000, 60000]  # ms


def requests_from_raw(name: str) -> None:
    """Every request of a run, from k6's raw rows (many MB), summarised into <name>-latency.json: when the first
    request started, a histogram of the times, the times lined up (every half percent), and each second of the run
    (requests, median, p99, slowest, not-302s). Then k6's raw file is deleted."""
    raw = TMP / "raw.csv"
    rows = []
    with open(raw, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration":
                ms = float(r["metric_value"])
                rows.append((int(r["timestamp"]) - ms, ms, int(r["status"] or 0)))  # it ended at its timestamp
    raw.unlink()
    rows.sort()
    t0 = rows[0][0]
    ms = sorted(r[1] for r in rows)
    n = len(ms)
    near = lambda v, p: v[max(1, -(-len(v) * p // 100)) - 1]  # nearest rank
    by: dict[int, list] = {}
    for start, t, status in rows:
        by.setdefault(int((start - t0) // 1000), []).append((t, status))
    seconds = []
    for sec in sorted(by):
        v = sorted(t for t, _ in by[sec])
        seconds.append({"t": sec, "requests": len(v), "medMs": round(near(v, 50), 2), "p99Ms": round(near(v, 99), 2),
                        "maxMs": round(v[-1], 2), "not302": sum(1 for _, st in by[sec] if st != 302)})
    save_json(f"{name}-latency.json", {
        "firstRequestUnixS": round(t0 / 1000, 3), "requests": n,
        "statuses": {str(st): sum(1 for r in rows if r[2] == st) for st in sorted({r[2] for r in rows})},
        "histogram": [{"fromMs": a, "toMs": b, "count": sum(1 for x in ms if a <= x < b)} for a, b in zip(EDGES, EDGES[1:])],
        "sorted": [round(ms[min(n - 1, -(-q * n // 200))], 3) for q in range(0, 201)],
        "seconds": seconds})


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def lookups(s: Stack) -> int:
    """How many times Postgres ran the redirect's lookup (pg_stat_statements: Postgres's own count)."""
    v = s.sql("SELECT coalesce(sum(calls), 0) FROM pg_stat_statements WHERE query LIKE 'SELECT long_url, expires_at FROM links%'")
    return int(v or 0)


def redis_hits(s: Stack) -> tuple[int, int]:
    info = dict(l.split(":", 1) for l in s.redis("INFO", "stats").splitlines() if ":" in l)
    return int(info["keyspace_hits"]), int(info["keyspace_misses"])


def diff(after: dict, before: dict) -> dict:
    return {k: round(after[k] - before[k], 3) for k in after}


def redirected(name: str) -> int:
    """How many clicks of a run got their redirect (a 302)."""
    return json.loads((RUNS / f"{name}-latency.json").read_text(encoding="utf-8"))["statuses"].get("302", 0)


# ── parts ─────────────────────────────────────────────────────────────────────────────────────────

def env() -> None:
    pg = "postgres:16.8-alpine@sha256:3b057e1c2c6dfee60a30950096f3fab33be141dbb0fdd7af3d477083de94166c"
    rd = "redis:alpine@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2"
    k6 = "grafana/k6@sha256:3e4186aea62e11a45560bfc51e19eeafe82fc07ce069c78aff44b7ff893d9a5e"
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name", check=False).strip(),
        run("docker", "run", "--rm", "hld03-app", "python", "-V").strip(),
        run("docker", "run", "--rm", pg, "postgres", "--version").strip(),
        run("docker", "run", "--rm", rd, "redis-server", "--version").strip(),
        run("docker", "run", "--rm", k6, "version").strip(),
        run("docker", "run", "--rm", "hld03-app", "pip", "freeze").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def estimate() -> None:
    s = Stack()
    s.tool("python", "estimate.py", save="estimate.txt")
    s.tool("python", "estimate.py", "--json", save="estimate.json")


def collisions() -> None:
    """The birthday problem: a million URLs hashed into 4, 5, 6 and 7 characters, three different sets of URLs."""
    s = Stack()
    for seed in COLLISION_SEEDS:
        s.tool("python", "collisions.py", str(COLLISION_URLS), str(seed), save=f"ids/collisions-seed-{seed}.json")


def ids() -> None:
    """Links created a second by each way of making a code, with 1 and with 16 creators at once. Three rounds,
    interleaved (round 1: every method; round 2: every method…), so a pause on the laptop can't hit just one method."""
    s = Stack().fresh()
    for rnd in range(1, ID_ROUNDS + 1):
        for method in ID_METHODS:
            for creators in ID_CREATORS:
                s.sql("VACUUM key_pool")  # clear out the keys earlier runs claimed
                s.tool("python", "ids_bench.py", method, str(creators), str(ID_SECONDS),
                       save=f"ids/round-{rnd}/{method}-{creators:02d}.json")
                print(f"   ids round {rnd} {method} x{creators}: {(RUNS / f'ids/round-{rnd}/{method}-{creators:02d}.json').read_text().strip()}", flush=True)
    save_json("ids/counter-codes.json", {  # what the counter's codes look like: one after another
        "first": s.sql("SELECT string_agg(code, ' ' ORDER BY length(code), code) FROM "
                       "(SELECT code FROM links WHERE code !~ '^.{7}$' ORDER BY length(code), code LIMIT 5) x"),
        "count": int(s.sql("SELECT count(*) FROM links WHERE length(code) < 7"))})


def redirect() -> None:
    """The real answers: a short link answered with 301, 302 and 307."""
    s = Stack().fresh(seed=False)
    s.sql("INSERT INTO key_pool SELECT substr(md5(i::text), 1, 7) FROM generate_series(1, 100) i")
    for status in ("301", "302", "307"):
        s.switch(REDIRECT=status)
        s.tool("python", "show_responses.py", "redirect", save=f"redirect/{status}.txt")


def cache() -> None:
    """Clicks on a million links, a few links getting most of them (Zipf, seeded), RATE a second for SECONDS:
    Postgres only, then with Redis in front (cache-aside, warmed first with WARM_CLICKS other clicks, like a cache
    that has been running a while). Three rounds, interleaved. Each run: Postgres's own count of lookups, Redis's hits
    and misses, the CPU time the database, the app and Redis used, and the app's counts every second."""
    s = Stack(STATS="1").fresh()
    s.tool("python", "traffic.py", str(WARM_CLICKS + RATE * SECONDS), "/runs/tmp/clicks.txt", save="cache/traffic.json")
    split_clicks("clicks.txt", [("warm.txt", WARM_CLICKS), ("measured.txt", RATE * SECONDS)])
    for rnd in range(1, ROUNDS + 1):
        for mode in ("none", "redis"):
            s.switch(CACHE=mode)
            s.redis("FLUSHALL")
            warm = []
            if mode == "redis":  # a cache that has been running a while: the same kind of clicks, sent first
                since = time.time()
                s.warm(f"cache/round-{rnd}/warm", "warm.txt")
                warm = s.stats_lines(since - 1)
            time.sleep(2)
            before = (lookups(s), redis_hits(s), s.cpu("db", "app", "redis"))
            since = time.time()
            s.k6(f"cache/round-{rnd}/{mode}", "measured.txt", RATE, SECONDS)
            time.sleep(2)  # Postgres's statistics catch up
            hits, misses = redis_hits(s)
            counts = {"mode": mode, "rate": RATE, "seconds": SECONDS, "dbLookups": lookups(s) - before[0],
                      "redisHits": hits - before[1][0], "redisMisses": misses - before[1][1],
                      "cpuUsec": diff(s.cpu("db", "app", "redis"), before[2]),
                      "perSecond": s.stats_lines(since - 1), "warmPerSecond": warm}
            save_json(f"cache/round-{rnd}/{mode}-counts.json", counts)
            print(f"   cache round {rnd} {mode}: db lookups {counts['dbLookups']}, hits {counts['redisHits']}, "
                  f"misses {counts['redisMisses']}, cpu {counts['cpuUsec']}", flush=True)


def split_clicks(src: str, parts: list[tuple[str, int]]) -> None:
    """Cut one click list into consecutive parts (each part's clicks are different from the others')."""
    rows = (TMP / src).read_text(encoding="utf-8").splitlines()
    at = 0
    for name, n in parts:
        (TMP / name).write_text("\n".join(rows[at:at + n]) + "\n", encoding="utf-8", newline="\n")
        at += n


def clicks() -> None:
    """Counting every click: an INSERT in Postgres before the redirect answers (sync), or a message on a Redis
    Stream that the click writer saves in batches (queue); and, for comparison, not counting at all (off). The
    redirect's time each way, every click counted, and Postgres's own count of the times it waited for the disk."""
    s = Stack(CACHE="redis", CLICKS="off").fresh()
    s.tool("python", "traffic.py", str(RATE * SECONDS), "/runs/tmp/clicks.txt")
    s.compose("up", "-d", "writer")
    s.warm("clicks/warm", "clicks.txt")  # every link in the list cached first: the runs differ only in the counting
    for rnd in range(1, ROUNDS + 1):
        for mode in ("off", "sync", "queue"):  # off: not counted at all (the redirect on its own)
            s.switch(CLICKS=mode)
            s.sql("TRUNCATE clicks")
            time.sleep(2)
            before = (s.wal(), s.cpu("db", "app", "writer"))
            name = f"clicks/round-{rnd}/{mode}"
            since = time.time()
            s.k6(name, "clicks.txt", RATE, SECONDS)
            n = redirected(name)
            drained = wait_for_rows(s, n) if mode != "off" else 0.0
            batches = [json.loads(l)["batch"] for l in s.logs("writer", since - 1) if l.startswith("{")]
            counts = {"mode": mode, "redirected": n, "rows": int(s.sql("SELECT count(*) FROM clicks")),
                      "drainSeconds": drained, "delayMs": delays(s) if mode != "off" else None,
                      "wal": diff(s.wal(), before[0]), "writerBatches": len(batches),
                      "biggestBatch": max(batches, default=0),
                      "cpuUsec": diff(s.cpu("db", "app", "writer"), before[1])}
            save_json(f"{name}-counts.json", counts)
            print(f"   clicks round {rnd} {mode}: {counts['redirected']} redirects, {counts['rows']} rows, "
                  f"wal {counts['wal']}", flush=True)


def wait_for_rows(s: Stack, n: int, limit: float = 60) -> float:
    """Until the clicks table has n rows (the writer caught up), or the limit. Returns the seconds it took."""
    t0 = time.time()
    while time.time() - t0 < limit:
        if int(s.sql("SELECT count(*) FROM clicks")) >= n:
            break
        time.sleep(0.5)
    return round(time.time() - t0, 1)


def delays(s: Stack) -> dict:
    """From the redirect to the row in Postgres: the median, p99 and the longest, in ms."""
    q = ("SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY d)::numeric, 2), "
         "round(percentile_cont(0.99) WITHIN GROUP (ORDER BY d)::numeric, 2), round(max(d)::numeric, 2) "
         "FROM (SELECT extract(epoch FROM written_at - clicked_at) * 1000 AS d FROM clicks) x")
    med, p99, mx = s.sql(q).split("|")
    return {"medMs": float(med), "p99Ms": float(p99), "maxMs": float(mx)}


def failures() -> None:
    """Two parts killed mid-run, each at KILL_AT s and started again at BACK_AT s:
    the click writer (the clicks wait in the queue), and the cache (the redirects fall back to Postgres)."""
    s = Stack(CACHE="redis", CLICKS="off").fresh()
    s.tool("python", "traffic.py", str(WARM_CLICKS + RATE * FAIL_SECONDS), "/runs/tmp/clicks.txt")
    split_clicks("clicks.txt", [("warm.txt", WARM_CLICKS), ("measured.txt", RATE * FAIL_SECONDS)])
    s.compose("up", "-d", "writer")
    s.warm("failures/warm", "warm.txt")  # the cache warm, as in the cache runs (Redis keeps it when the app restarts)
    s.switch(CLICKS="queue")
    s.sql("TRUNCATE clicks")
    time.sleep(2)
    events, backlog = [], []
    stop = threading.Event()
    offset = s.clock_offset()  # our times below are written in the VM's clock, like k6's and the app's

    def sample() -> None:  # how many clicks wait in the queue, every half second
        while not stop.is_set():
            waiting = int(s.redis("XLEN", "clicks") or 0)
            backlog.append({"t": round(time.time() + offset, 2), "waiting": waiting})
            time.sleep(0.5)

    def chaos(service: str, t0: float) -> None:
        time.sleep(max(0.0, t0 + KILL_AT - time.time()))
        s.compose("kill", service)
        events.append({"t": round(time.time() + offset, 2), "event": f"{service} killed"})
        time.sleep(max(0.0, t0 + BACK_AT - time.time()))
        s.compose("start", service)
        events.append({"t": round(time.time() + offset, 2), "event": f"{service} started"})

    # 1. the click writer dies
    since = time.time()
    threads = [threading.Thread(target=sample), threading.Thread(target=chaos, args=("writer", since + 1.5))]
    for t in threads:
        t.start()
    s.k6("failures/writer", "measured.txt", RATE, FAIL_SECONDS)
    threads[1].join()
    n = redirected("failures/writer")
    drained = wait_for_rows(s, n)
    time.sleep(1)
    stop.set()
    threads[0].join()
    writer_log = [json.loads(l) for l in s.logs("writer", since - 1) if l.startswith("{")]
    save_json("failures/writer-counts.json", {
        "redirected": n, "rows": int(s.sql("SELECT count(*) FROM clicks")), "drainSeconds": drained,
        "duplicatesSkipped": sum(b["skipped"] for b in writer_log),
        "replayed": sum(b["batch"] for b in writer_log if b["replay"]),
        "events": events, "backlog": backlog, "batches": writer_log, "perSecond": s.stats_lines(since - 1),
        "clockOffsetS": offset})
    print(f"   writer killed: {n} redirects, rows {s.sql('SELECT count(*) FROM clicks')}", flush=True)

    # 1b. the worst moment, on purpose: the writer read and saved a batch, then died before acknowledging it
    s.compose("stop", "writer")
    s.sql("TRUNCATE clicks")
    demo = json.loads(s.tool("python", "crash_demo.py", "1000"))
    since = time.time()
    s.compose("start", "writer")
    t0 = time.time()
    while int(s.redis("XPENDING", "clicks", "writers").splitlines()[0] or 0) > 0 and time.time() - t0 < 30:
        time.sleep(0.5)
    time.sleep(1)
    demo.update({"writerLog": [json.loads(l) for l in s.logs("writer", since - 1) if l.startswith("{")],
                 "rowsAfterRestart": int(s.sql("SELECT count(*) FROM clicks")),
                 "pendingAfterRestart": int(s.redis("XPENDING", "clicks", "writers").splitlines()[0] or 0)})
    save_json("failures/crash-demo.json", demo)
    print(f"   crash demo: {demo}", flush=True)

    # 2. the cache dies (the click queue lives in the same Redis: with CLICKS=off, only the redirects are measured)
    s.compose("stop", "writer")
    s.switch(CLICKS="off")
    s.redis("FLUSHALL")
    s.warm("failures/warm-cache", "warm.txt")
    time.sleep(2)
    events.clear()
    offset = s.clock_offset()
    before_db = lookups(s)
    since = time.time()
    chaos_t = threading.Thread(target=chaos, args=("redis", since + 1.5))
    chaos_t.start()
    s.k6("failures/cache", "measured.txt", RATE, FAIL_SECONDS)
    chaos_t.join()
    time.sleep(2)
    save_json("failures/cache-counts.json", {"events": list(events), "dbLookups": lookups(s) - before_db,
                                             "perSecond": s.stats_lines(since - 1), "clockOffsetS": offset})


def change() -> None:
    """The change request: custom aliases and links that expire, tested (pytest) and shown (real answers)."""
    s = Stack(CACHE="redis", STATS="0").fresh(seed=False)
    s.sql("INSERT INTO key_pool SELECT substr(md5(i::text), 1, 7) FROM generate_series(1, 1000) i")
    s.tool("python", "-m", "pytest", "-v", "-p", "no:cacheprovider", "test_change_request.py", save="change/pytest.txt")
    s.tool("python", "show_responses.py", "change", save="change/responses.txt")
    s.sql("INSERT INTO links (code, long_url, expires_at) VALUES ('old-promo', 'https://www.example.com/2025-promo', "
          "now() - interval '40 days')")
    s.tool("python", "show_responses.py", "get", "/old-promo", save="change/old-promo-before.txt")
    s.tool("python", "cleanup.py", "30", save="change/cleanup.txt")
    s.tool("python", "show_responses.py", "get", "/old-promo", save="change/old-promo-after.txt")


PARTS = {"env": env, "estimate": estimate, "collisions": collisions, "ids": ids, "redirect": redirect,
         "cache": cache, "clicks": clicks, "failures": failures, "change": change}

if __name__ == "__main__":
    only = sys.argv[sys.argv.index("--only") + 1].split(",") if "--only" in sys.argv else list(PARTS)
    if "--quick" in sys.argv:
        print("QUICK smoke test: tiny runs, not for the video", flush=True)
    RUNS.mkdir(exist_ok=True)
    TMP.mkdir(exist_ok=True)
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
        shutil.rmtree(TMP, ignore_errors=True)
    print(f"done {time.strftime('%H:%M:%S')}" + (f" (failed: {', '.join(failed)})" if failed else ""), flush=True)
    sys.exit(1 if failed else 0)
