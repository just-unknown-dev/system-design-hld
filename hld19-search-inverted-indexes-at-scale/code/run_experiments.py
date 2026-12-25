"""Runs every HLD19 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml (and hld03-app, built from HLD03's folder). Python 3.10+ on
the host, standard library only.
    python run_experiments.py                 # everything (about 25 minutes)
    python run_experiments.py --only search   # one group: env, tiny, search, sync, skip
    python run_experiments.py --only search --docs 20000   # a quick smoke test on fewer bookings (not for the video)
"""
import argparse
import json
import os
import subprocess
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"

DOCS = 1_000_000                          # the bookings (app/docs.py makes the same ones every time, seed 19)
SIZES = (125_000, 250_000, 500_000)       # smaller copies (the first n bookings), to see how each search grows
ROUNDS = 3                                # timed runs are repeated, interleaved (a laptop pauses now and then)
WORDS = ("meeting", "review", "budget", "projector", "interpreter")   # from very common to rare (counts in runs/search/inspect.json)
SCALE_WORDS = ("meeting", "interpreter")
PG_REPS, OS_REPS = 30, 200                # searches per word per round (Postgres takes ~100x longer each)
SYNC_RATE, SYNC_SECONDS = 20, 30          # new bookings a second, seconds per run
SYNC_MODES = {"1s": ("1s", "false"), "10s": ("10s", "false"), "each-batch": ("1s", "true")}  # refresh_interval, REFRESH
OUTAGE_SECONDS, OUTAGE_STOP, OUTAGE_START = 45, 10, 25   # the worker is stopped at 10 s and started again at 25 s


def run(*args: str, env: dict | None = None, save: str | None = None, check: bool = True) -> str:
    """Run a command in this folder; optionally save its own output (stdout) under runs/."""
    p = subprocess.run(args, cwd=HERE, env={**os.environ, **(env or {})}, capture_output=True, text=True,
                       encoding="utf-8")
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, env: dict | None = None, **kw) -> str:
    return run("docker", "compose", *args, env=env, **kw)


def tools(*args: str, save: str | None = None) -> str:
    out = compose("run", "--rm", "-T", "tools", "python", *args, save=save)
    print("   " + out.strip().replace("\n", "\n   ")[:2000], flush=True)
    return out


def psql(sql: str) -> str:
    return compose("exec", "-T", "db", "psql", "-qtAU", "postgres", "-d", "booking", "-F", "\t", "-c", sql)


def es(method: str, path: str, body: dict | None = None):
    """Call OpenSearch from inside its own container (nothing is published to the host)."""
    args = ["exec", "-T", "opensearch", "curl", "-s", "-X", method, f"http://localhost:9200{path}"]
    if body is not None:
        args += ["-H", "Content-Type: application/json", "-d", json.dumps(body)]
    out = compose(*args)
    return json.loads(out) if out.lstrip().startswith(("{", "[")) else out


def down() -> None:
    """Stop and remove the whole stack, every profile included (a plain `down` leaves profiled services running)."""
    compose("--profile", "tools", "--profile", "sync", "--profile", "tiny", "down", "-v", "--remove-orphans",
            "--timeout", "5", check=False)


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def stats() -> list:
    """Each container's memory and CPU right now (docker stats)."""
    out = run("docker", "stats", "--no-stream", "--format", "{{json .}}")
    return [json.loads(l) for l in out.splitlines() if l.strip() and '"hld19-' in l]


def fresh(docs: int, sizes: tuple, group: str) -> None:
    """A fresh stack (empty Postgres and OpenSearch), then the same bookings loaded into both."""
    down()
    compose("up", "-d", "--wait", "db", "opensearch")
    tools("load.py", "--docs", str(docs), "--sizes", ",".join(map(str, sizes)), "--out", f"/runs/{group}/load.json")


def env() -> None:
    compose("up", "-d", "--wait", "db", "opensearch")
    root = es("GET", "/")
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        compose("run", "--rm", "-T", "tools", "python", "-V").strip(),
        compose("run", "--rm", "-T", "tools", "pip", "show", "psycopg").splitlines()[1].strip(),
        compose("exec", "-T", "db", "postgres", "--version").strip(),
        f"OpenSearch {root['version']['number']} (Lucene {root['version']['lucene_version']}, "
        f"{root['version']['distribution']})",
        "OpenSearch heap: " + str(es("GET", "/_nodes/stats/jvm")["nodes"].popitem()[1]["jvm"]["mem"]["heap_max_in_bytes"]),
        "OpenSearch similarity default: BM25 (index setting index.similarity.default not set)",
        "Postgres shared_buffers: " + psql("SHOW shared_buffers").strip(),
        # added after the full run (read from the running stack at 18:30 on 2026-12-24, runs/db-encoding.txt): a
        # multi-byte encoding is why ILIKE lowercases whole strings (PostgreSQL's like.c)
        "Postgres encoding, collate, ctype, provider: " + psql(
            "SELECT pg_encoding_to_char(encoding) || ' ' || datcollate || ' ' || datctype || ' ' || datlocprovider "
            "FROM pg_database WHERE datname = 'booking'").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(lines))


def tiny(docs: int) -> None:
    """The tiny inverted index, alone (nothing else running): build, size, queries, timing."""
    down()
    (RUNS / "tiny").mkdir(parents=True, exist_ok=True)
    out = compose("run", "--rm", "-T", "-e", "PYTHONDONTWRITEBYTECODE=1", "tiny", "python", "tiny_index.py",
                  "--docs", str(docs), "--out", "/runs/tiny", save="tiny/tiny.txt")
    print("   " + out.strip(), flush=True)
    (RUNS / "tiny" / "index.bin").unlink(missing_ok=True)    # its size is saved; the file itself isn't kept


def search(docs: int) -> None:
    """Postgres LIKE vs OpenSearch: latency, how each grows, what each finds, ranking, shards and replicas."""
    sizes = tuple(s for s in SIZES if s < docs)
    fresh(docs, sizes, "search")
    save_json("search/stats-after-load.json", stats())
    words = ",".join(WORDS)
    tools("bench.py", "--name", "search/latency", "--targets", "pg-like:bookings,pg-ilike:bookings,os:bookings",
          "--words", words, "--rounds", str(ROUNDS), "--pg-reps", str(PG_REPS), "--os-reps", str(OS_REPS))
    targets = ",".join([f"pg-like:bookings_{n},os:bookings_{n}" for n in sizes] + ["pg-like:bookings,os:bookings"])
    tools("bench.py", "--name", "search/scale", "--targets", targets, "--words", ",".join(SCALE_WORDS),
          "--rounds", str(ROUNDS), "--pg-reps", str(PG_REPS // 2), "--os-reps", str(OS_REPS // 2))
    tools("inspect_search.py", "--out", "/runs/search/inspect.json")
    tools("shards.py", "setup")
    tools("bench.py", "--name", "shards/latency", "--targets", "os:bookings,os:bookings_s4", "--words", words,
          "--rounds", str(ROUNDS), "--os-reps", str(OS_REPS))
    tools("shards.py", "replicas")
    save_json("search/stats-end.json", stats())


def sync_worker(mode: str = "outbox", refresh: str = "false", log: str = "") -> None:
    if log:
        (RUNS / log.removeprefix("/runs/")).unlink(missing_ok=True)   # the worker appends: start each run's log empty
    compose("up", "-d", "--force-recreate", "--no-deps", "sync",
            env={"MODE": mode, "REFRESH": refresh, "LOG": log})
    time.sleep(2)


def refreshes() -> int:
    return es("GET", "/bookings/_stats/refresh")["_all"]["primaries"]["refresh"]["total"]


def sync(docs: int) -> None:
    """Keeping search in step with the database: write -> searchable, per refresh setting; and the worker going down."""
    fresh(docs, (), "sync")
    psql(open(HERE / "db" / "outbox.sql", encoding="utf-8").read())
    for n in range(1, ROUNDS + 1):
        for mode in (list(SYNC_MODES) if n % 2 else list(SYNC_MODES)[::-1]):
            interval, refresh = SYNC_MODES[mode]
            es("PUT", "/bookings/_settings", {"index": {"refresh_interval": interval}})
            name = f"sync/{mode}-round-{n}"
            sync_worker("outbox", refresh, f"/runs/{name}-worker.jsonl")
            r0, t0 = refreshes(), time.time()
            tools("probe.py", "--name", name, "--rate", str(SYNC_RATE), "--seconds", str(SYNC_SECONDS),
                  "--seed", str(1900 + n))
            save_json(f"{name}-refreshes.json", {"refreshes": refreshes() - r0, "seconds": round(time.time() - t0, 2),
                                                 "interval": interval, "refreshEachBatch": refresh == "true"})
    es("PUT", "/bookings/_settings", {"index": {"refresh_interval": "1s"}})
    # the worker goes down for 15 s while bookings keep coming: with the outbox, and with NOTIFY alone
    for mode in ("outbox", "notify"):
        psql("TRUNCATE search_outbox")
        name = f"sync/outage-{mode}"
        sync_worker(mode, "false", f"/runs/{name}-worker.jsonl")
        probe = threading.Thread(target=tools, args=("probe.py", "--name", name, "--rate", str(SYNC_RATE),
                                                     "--seconds", str(OUTAGE_SECONDS), "--seed", "1999", "--drain", "20"))
        probe.start()
        time.sleep(OUTAGE_STOP + 2)   # the probe's container takes ~2 s to start; its clock starts then
        compose("stop", "-t", "0", "sync")
        stopped = run("docker", "inspect", "hld19-sync-1", "--format", "{{.State.FinishedAt}}").strip()
        time.sleep(OUTAGE_START - OUTAGE_STOP)
        compose("start", "sync")
        started = run("docker", "inspect", "hld19-sync-1", "--format", "{{.State.StartedAt}}").strip()
        probe.join()
        # Docker's own times (the same clock the probe's container reads), RFC 3339
        save_json(f"{name}-events.json", {"stopped": stopped, "started": started})
    compose("logs", "--no-color", "sync", save="sync/sync-worker.log", check=False)


def skip(docs: int) -> None:
    """Added after the search group: OpenSearch's profile of each word after a warm-up, to see how much of a postings
    list Lucene actually scores (it answered "meeting", 432,000 matches, as fast as "interpreter", 189)."""
    fresh(docs, (), "skip")
    tools("skip.py", "--out", "/runs/skip/profile.json")


GROUPS = {"env": env, "tiny": tiny, "search": search, "sync": sync, "skip": skip}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    a.add_argument("--docs", type=int, default=DOCS)
    a.add_argument("--quick", action="store_true", help="a smoke test: 1 round, short runs (not for the video)")
    args = a.parse_args()
    if args.quick:
        ROUNDS, PG_REPS, OS_REPS, SYNC_SECONDS = 1, 4, 20, 8
        OUTAGE_SECONDS, OUTAGE_STOP, OUTAGE_START = 20, 5, 12
    for folder in ("tiny", "search", "shards", "sync", "skip"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    try:
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            t = time.time()
            GROUPS[name](args.docs) if name != "env" else GROUPS[name]()
            print(f"== {name} done in {time.time() - t:.0f} s", flush=True)
    finally:
        down()
    print("done", flush=True)
