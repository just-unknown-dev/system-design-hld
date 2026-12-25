"""Runs every HLD17 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2) and the two images pinned in compose.yaml. Python 3.10+ on the host, standard library only.
    python run_experiments.py                 # everything (about 25 minutes)
    python run_experiments.py --only etcd     # one part: env, etcd, else, cut, bookings
The partitions are real: `docker network disconnect hld17_wan <node>` cuts a node off from the other data center,
`docker network connect --ip <its address> hld17_wan <node>` heals it. When they happened comes from Docker's own event
log (`docker events`), on the same clock as the drivers' measurements (all of them run in Docker's Linux VM).
"""
import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
PROJECT, WAN = "hld17", "hld17_wan"
WAN_IP = {"etcd3": "10.170.17.23", "kv-c": "10.170.17.13"}

ETCD_FOLLOWER = {"seconds": 35, "cut": 8, "heal": 23}  # etcd3 (a follower) cut off at 8 s, healed at 23 s
ETCD_LEADER = {"seconds": 22, "cut": 5, "heal": 14}    # etcd3 is the leader when it's cut off
ETCD_ORDER = ["follower", "leader", "leader", "follower", "leader", "leader", "follower", "leader"]  # 3 + 5, mixed
SETTINGS = [(1, 1), (2, 2), (3, 1), (1, 3)]             # (W, R) with N = 3
ELSE_ROUNDS, ELSE_SECONDS = 3, 20                      # no partition: latency and stale reads per setting
CUT_ROUNDS, CUT = 2, {"seconds": 25, "cut": 6, "heal": 18}  # kv-c cut off from 6 s to 18 s
BOOKING_MODES = {"ap": ("kv", 1, 1), "quorum": ("kv", 2, 2), "cp": ("etcd", 1, 1)}
BOOKING_ROUNDS, BOOKING_CUT = 3, {"cut": 8, "heal": 22}   # the 30 s of bookings; dc2 cut off from 8 s to 22 s


def run(*args: str, check: bool = True, env: dict | None = None) -> str:
    p = subprocess.run(args, cwd=HERE, capture_output=True, text=True, encoding="utf-8",
                       env={**os.environ, "MSYS_NO_PATHCONV": "1", **(env or {})})
    if check and p.returncode != 0:
        raise SystemExit(f"failed ({p.returncode}): {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *args, **kw)


def container(service: str) -> str:
    return f"{PROJECT}-{service}-1"


def cut(service: str) -> float:
    t = time.time()
    run("docker", "network", "disconnect", WAN, container(service))
    return t


def heal(service: str) -> float:
    t = time.time()
    run("docker", "network", "connect", "--ip", WAN_IP[service], WAN, container(service))
    return t


def watch_network() -> subprocess.Popen:
    """Start following Docker's own event stream for the wan link (live: `docker events --since` only replays a
    small buffer, which other containers' health checks fill in seconds)."""
    return subprocess.Popen(["docker", "events", "--filter", "type=network", "--filter", f"network={WAN}",
                             "--format", "{{json .}}"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            text=True, encoding="utf-8")


def network_events(watcher: subprocess.Popen) -> list[dict]:
    """Every connect / disconnect on the wan link the watcher saw, with the daemon's timestamps and container names."""
    time.sleep(1.0)
    watcher.terminate()
    out, _ = watcher.communicate(timeout=10)
    names = {}
    events = []
    for line in out.splitlines():
        if not line.startswith("{"):
            continue
        e = json.loads(line)
        cid = e["Actor"]["Attributes"].get("container", "")
        if cid not in names:
            names[cid] = run("docker", "inspect", "-f", "{{.Name}}", cid, check=False).strip().lstrip("/") or cid[:12]
        events.append({"action": e["Action"], "container": names[cid], "time": e["timeNano"] / 1e9})
    return events


def driver(name: str, args: list[str], schedule: list[tuple[float, str, str]] = ()) -> dict:
    """Run one driver in the driver container; once it prints READY <t>, do each (seconds after t, cut|heal, service).
    Saves the driver's own output as runs/<name>.log and the wan events as runs/<name>-events.json."""
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
    watcher = watch_network()
    p = subprocess.Popen(["docker", "compose", "run", "--rm", "-T", "driver", "python", *args], cwd=HERE,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                         env={**os.environ, "MSYS_NO_PATHCONV": "1"})
    log = []
    for line in p.stdout:
        log.append(line)
        if line.startswith("READY"):
            break
    ready_host = time.time()
    host_times = []
    for at, action, service in schedule:
        time.sleep(max(0.0, ready_host + at - time.time()))
        host_times.append({"action": action, "service": service, "hostTime": cut(service) if action == "cut" else heal(service)})
    log += p.stdout.readlines()
    p.wait()
    (RUNS / f"{name}.log").write_text("".join(log), encoding="utf-8", newline="\n")
    if p.returncode != 0:
        watcher.kill()
        raise SystemExit(f"driver failed: {name}\n{''.join(log)[-2000:]}")
    events = network_events(watcher)
    (RUNS / f"{name}-events.json").write_text(json.dumps({"events": events, "host": host_times}, indent=1) + "\n",
                                              encoding="utf-8", newline="\n")
    print(f"  {name}: {log[-1].strip() if log else ''}", flush=True)
    return {"events": events}


def fresh_kv() -> None:
    """Our store's three nodes, restarted empty (the data lives only in memory)."""
    compose("up", "-d", "--wait", "--force-recreate", "kv-a", "kv-b", "kv-c")


def part_env() -> None:
    lines = [run("docker", "version", "-f", "Docker engine {{.Server.Version}}").strip(),
             run("docker", "info", "-f", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip()]
    cpu = run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name", check=False).strip()
    lines.append(f"Host CPU: {cpu}")
    lines.append(compose("exec", "-T", "etcd1", "etcd", "--version").strip().replace("\n", "; "))
    lines.append(compose("exec", "-T", "kv-a", "python", "--version").strip())
    lines.append("kv WAN delay (one way, between dc1 and dc2): " +
                 compose("exec", "-T", "kv-a", "printenv", "WAN_DELAY_MS").strip() + " ms")
    lines.append("kv replica timeout: " + compose("exec", "-T", "kv-a", "printenv", "REPLICA_TIMEOUT_MS").strip() + " ms")
    RUNS.mkdir(exist_ok=True)
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(lines))


def part_etcd() -> None:
    counts = {"follower": 0, "leader": 0}
    for mode in ETCD_ORDER:
        counts[mode] += 1
        cfg = ETCD_FOLLOWER if mode == "follower" else ETCD_LEADER
        name = f"etcd/{mode}-{counts[mode]}"
        driver(name, ["etcd_cut.py", "--mode", mode, "--name", name, "--seconds", str(cfg["seconds"])],
               [(cfg["cut"], "cut", "etcd3"), (cfg["heal"], "heal", "etcd3")])
        time.sleep(3)


def part_else() -> None:
    for rnd in range(1, ELSE_ROUNDS + 1):
        order = SETTINGS[rnd - 1:] + SETTINGS[:rnd - 1]   # a different setting goes first each round
        for w, r in order:
            fresh_kv()
            name = f"quorum/else/round-{rnd}/w{w}r{r}"
            driver(name, ["quorum.py", "--w", str(w), "--r", str(r), "--name", name, "--seconds", str(ELSE_SECONDS)])


def part_cut() -> None:
    for rnd in range(1, CUT_ROUNDS + 1):
        for w, r in SETTINGS:
            fresh_kv()
            name = f"quorum/cut/round-{rnd}/w{w}r{r}"
            driver(name, ["quorum.py", "--w", str(w), "--r", str(r), "--name", name, "--seconds", str(CUT["seconds"]),
                          "--dc2-writes"], [(1 + CUT["cut"], "cut", "kv-c"), (1 + CUT["heal"], "heal", "kv-c")])


def part_bookings() -> None:
    for rnd in range(1, BOOKING_ROUNDS + 1):
        for mode, (store, w, r) in BOOKING_MODES.items():
            if store == "kv":
                fresh_kv()
            name = f"bookings/round-{rnd}/{mode}"
            node = "kv-c" if store == "kv" else "etcd3"
            driver(name, ["bookings.py", "--store", store, "--w", str(w), "--r", str(r), "--name", name],
                   [(1 + BOOKING_CUT["cut"], "cut", node), (1 + BOOKING_CUT["heal"], "heal", node)])
            time.sleep(2)


PARTS = {"env": part_env, "etcd": part_etcd, "else": part_else, "cut": part_cut, "bookings": part_bookings}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=list(PARTS), action="append")
    args = ap.parse_args()
    compose("up", "-d", "--wait")
    try:
        for name in args.only or list(PARTS):
            print(f"== {name}", flush=True)
            t = time.time()
            PARTS[name]()
            print(f"== {name} done in {time.time() - t:.0f} s", flush=True)
    finally:
        for service in WAN_IP:                             # never leave a node cut off
            run("docker", "network", "connect", "--ip", WAN_IP[service], WAN, container(service), check=False)


if __name__ == "__main__":
    sys.exit(main())
