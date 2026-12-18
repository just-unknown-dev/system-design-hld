"""Runs every HLD09 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml, and HLD01's and HLD04's folders beside this one.
Takes about 15 minutes.
    python run_experiments.py              # everything
    python run_experiments.py --only edge  # one part (or several): env, blobs, uploads, multipart, edge
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"

USERS = 1000             # users with a profile photo, for the database comparison
EDGE_PHOTOS = 100        # photos behind the CDN edges
ROUNDS = 3               # timed runs are repeated 3 times, interleaved (a laptop pauses now and then)
SERVE_VUS, SERVE_SECONDS = 8, 20
CROWD_VUS, CROWD_REQUESTS = 20, 10_000


def run(*args: str, save: str | None = None, check: bool = True, stdin: str | None = None) -> str:
    """Run a command in this folder; optionally save its own output (stdout) under runs/."""
    p = subprocess.run(args, cwd=HERE, capture_output=True, text=True, encoding="utf-8", input=stdin)
    if save:
        path = RUNS / save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(p.stdout, encoding="utf-8", newline="\n")
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, **kw)


def fresh(*services: str) -> None:
    """A fresh stack: empty databases and an empty object store, and the services asked for."""
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    compose("up", "-d", "--wait", *services)
    time.sleep(2)


def tool(*args: str, save: str | None = None) -> dict:
    """One of the checks in app/, in a throwaway container on the stack's network; its JSON answer."""
    return json.loads(compose("run", "--rm", "-T", "tools", "python", *args, save=save))


def psql(sql: str, db: str = "keys") -> str:
    return compose("exec", "-T", "db", "psql", "-U", "postgres", "-d", db, "-tAc", sql).strip()


def k6(script: str, name: str, env: dict) -> dict:
    """One k6 run: its summary (.json) and its own printout (.txt)."""
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
    args = ["run", "--rm", "-T", *(x for k, v in env.items() for x in ("-e", f"{k}={v}")),
            "k6", "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json", script]
    compose(*args, save=f"{name}.txt")
    return json.loads((RUNS / f"{name}.json").read_text(encoding="utf-8"))


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def env() -> None:
    seaweed = "chrislusf/seaweedfs@sha256:f26673b1a6c7545d8b68f70513ebe07b71d2c5d1173357039e5b679bcb5ea168"
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name", check=False).strip(),
        run("docker", "run", "--rm", "hld09-app", "python", "-V").strip(),
        run("docker", "run", "--rm", "postgres:16.8-alpine@sha256:3b057e1c2c6dfee60a30950096f3fab33be141dbb0fdd7af3d477083de94166c", "postgres", "--version").strip(),
        "SeaweedFS " + [l for l in run("docker", "run", "--rm", seaweed, "version").splitlines() if "version" in l][0].strip(),
        subprocess.run(["docker", "run", "--rm", "--entrypoint", "nginx", "nginx:alpine@sha256:785835ea65db4bba6f021acc0f3be91b0fef76a53fe41f8588c6698d2aed0606",
                        "-v"], capture_output=True, text=True).stderr.strip(),   # nginx -v prints to stderr
        run("docker", "run", "--rm", "grafana/k6@sha256:3e4186aea62e11a45560bfc51e19eeafe82fc07ce069c78aff44b7ff893d9a5e", "version").strip(),
        run("docker", "run", "--rm", "hld09-app", "pip", "freeze").strip(),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def sizes(stage: str) -> dict:
    """How big each database is, and its users table (photos included)."""
    out = {"stage": stage}
    for db in ("blobs", "keys"):
        out[db] = {"databaseBytes": int(psql("SELECT pg_database_size(current_database())", db)),
                   "usersBytes": int(psql("SELECT pg_total_relation_size('users')", db)),
                   "bookings": int(psql("SELECT count(*) FROM bookings", db)),
                   "users": int(psql("SELECT count(*) FROM users", db))}
    return out


def dump(db: str, fmt: str) -> dict:
    """A backup with pg_dump (plain SQL, its default; its custom format, compressed by default; or the custom format
    with compression off, to show where the time goes), timed inside the database container (busybox time, 10 ms
    steps), written to a file there, measured, deleted."""
    flag = {"plain": "-Fp", "custom": "-Fc", "custom-uncompressed": "-Fc -Z0"}[fmt]
    out = compose("exec", "-T", "db", "sh", "-c",
                  f"/usr/bin/time -f '%e' pg_dump -U postgres {flag} -f /tmp/backup {db} 2>&1; wc -c < /tmp/backup; rm /tmp/backup")
    seconds, size = out.split()
    return {"db": db, "format": fmt, "seconds": float(seconds), "bytes": int(size)}


def blobs() -> None:
    """1,000 users' photos in the database vs in the object store: database size, backups, serving them."""
    fresh("db", "store", "app")
    before = sizes("bookings only")
    load = tool("load_photos.py", str(USERS), "blobs", "keys")
    save_json("blobs/photos.json", {k: v for k, v in load.items() if k != "keys"})
    after = sizes(f"{USERS} users with photos")
    save_json("blobs/sizes.json", [before, after])
    compose("exec", "-T", "db", "psql", "-U", "postgres", "-d", "blobs", "-qc", "VACUUM ANALYZE")
    compose("exec", "-T", "db", "psql", "-U", "postgres", "-d", "keys", "-qc", "VACUUM ANALYZE")
    dumps = []
    for r in range(1, ROUNDS + 1):
        for db in ("blobs", "keys"):
            for fmt in ("plain", "custom", "custom-uncompressed"):
                dumps.append({"round": r, **dump(db, fmt)})
                print(f"   dump {db} {fmt}: {dumps[-1]['seconds']} s, {dumps[-1]['bytes']:,} bytes", flush=True)
    save_json("blobs/dumps.json", dumps)
    for r in range(1, ROUNDS + 1):
        for mode in ("db", "url"):
            s = k6("serve.js", f"blobs/serve-{mode}-round-{r}", {"MODE": mode, "USERS": USERS, "VUS": SERVE_VUS,
                                                                  "DURATION": f"{SERVE_SECONDS}s"})
            m = s["metrics"]
            print(f"   serve {mode} round {r}: {m['http_reqs']['rate']:.1f}/s, p99 {m['http_req_duration']['p(99)']:.2f} ms", flush=True)
            time.sleep(3)


def uploads() -> None:
    """The same photos uploaded through the app and straight to the store; and the signature's rules."""
    fresh("db", "store", "app")
    tool("load_photos.py", "100", "keys")
    tool("upload_check.py", str(ROUNDS), save="uploads/uploads.json")


def multipart() -> None:
    """A 64 MiB upload cut at 44 MiB: one PUT vs multipart."""
    fresh("db", "store", "app")
    tool("load_photos.py", "1", "keys")      # the bucket and its policy
    tool("multipart_resume.py", save="multipart/multipart.json")


def trips(reset: bool = True) -> list[dict]:
    """Every trip to the origin since the last reset (counted by far.py)."""
    return json.loads(compose("exec", "-T", "far", "python", "-c",
                              "import urllib.request; print(urllib.request.urlopen('http://localhost:8080/__trips"
                              + ("?reset=1" if reset else "") + "').read().decode())"))


def empty_edges(*edges: str) -> None:
    """A restart empties an edge's cache (it lives in memory)."""
    compose("up", "-d", "--force-recreate", "--no-deps", "--wait", *edges)
    time.sleep(1)


def by_edge(rows: list[dict]) -> dict:
    out = {}
    for t in rows:
        out[t["edge"]] = out.get(t["edge"], 0) + 1
    return out


def edge() -> None:
    """The CDN edges: cold vs warm, origin hits under a crowd (with and without the cache lock), what happens when a
    photo changes, and two edges, one pulled and one pre-warmed."""
    fresh("db", "store", "app", "far", "edge-a", "edge-b")
    load = tool("load_photos.py", str(EDGE_PHOTOS), "keys")
    save_json("edge/keys.json", load["keys"])
    save_json("edge/photos.json", {k: v for k, v in load.items() if k != "keys"})
    # 1. Cold vs warm: a fresh edge, every photo once (misses), then every photo again (hits).
    for r in range(1, ROUNDS + 1):
        empty_edges("edge-a")
        trips()
        rec = {}
        for p in ("cold", "warm"):
            k6("edge.js", f"edge/{p}-round-{r}", {"MODE": "pass", "EDGE": "http://edge-a"})
            rec[p] = trips()
        save_json(f"edge/trips-round-{r}.json", {p: {"count": len(v), "byStatus": {str(s): sum(1 for t in v if t['status'] == s) for s in {t['status'] for t in v}}} for p, v in rec.items()})
        print(f"   cold/warm round {r}: origin trips {[len(v) for v in rec.values()]}", flush=True)
    # 2. A crowd: 20 people, 10,000 requests, popular photos asked far more often; with the cache lock and without.
    for r in range(1, ROUNDS + 1):
        for lock, prefix in (("on", "/photos/"), ("off", "/nolock/photos/")):
            empty_edges("edge-a")
            trips()
            k6("edge.js", f"edge/crowd-lock-{lock}-round-{r}", {"MODE": "crowd", "EDGE": "http://edge-a", "PREFIX": prefix,
                                                               "VUS": CROWD_VUS, "REQUESTS": CROWD_REQUESTS})
            rows = trips()
            per_photo = {}
            for t in rows:
                per_photo[t["path"]] = per_photo.get(t["path"], 0) + 1
            save_json(f"edge/crowd-lock-{lock}-round-{r}-origin.json", {"originTrips": len(rows), "photos": len(per_photo),
                                                                         "mostTripsForOnePhoto": max(per_photo.values())})
            print(f"   crowd lock {lock} round {r}: {len(rows)} origin trips for {len(per_photo)} photos", flush=True)
    # 3. A photo changes: TTL, revalidation, the stale window, cache keys, a new name.
    empty_edges("edge-a")
    tool("edge_check.py", save="edge/change.json")
    # 4. Two edges: edge-b pre-warmed before anyone asks (push), edge-a fills as people ask (pull).
    for r in range(1, ROUNDS + 1):
        empty_edges("edge-a", "edge-b")
        trips()
        k6("edge.js", f"edge/prewarm-b-round-{r}", {"MODE": "pass", "EDGE": "http://edge-b"})
        warm = trips()
        users = {}
        for e in ("a", "b"):
            users[e] = k6("edge.js", f"edge/users-{e}-round-{r}", {"MODE": "pass", "EDGE": f"http://edge-{e}"})
        during = trips()
        save_json(f"edge/two-edges-round-{r}.json", {"prewarm": by_edge(warm), "users": by_edge(during),
                                                    "total": by_edge(warm + during)})
        print(f"   two edges round {r}: pre-warm {by_edge(warm)}, users {by_edge(during)}", flush=True)


def others(note: str) -> None:
    """Logs any other project's containers running right now (runs/neighbours.log): timings measured while another
    stack runs on the same laptop would be noisy, so each group's start and end is checked."""
    names = [n for n in run("docker", "ps", "--format", "{{.Names}}").split() if not n.startswith("hld09-")]
    with open(RUNS / "neighbours.log", "a", encoding="utf-8", newline="\n") as f:
        f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {note}: {' '.join(names) or '-'}\n")


GROUPS = {"env": env, "blobs": blobs, "uploads": uploads, "multipart": multipart, "edge": edge}

if __name__ == "__main__":
    RUNS.mkdir(exist_ok=True)
    try:
        for name in [a for a in sys.argv[1:] if a != "--only"] or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            others(f"{name} start")
            GROUPS[name]()
            others(f"{name} end")
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2")
    print("done", flush=True)
