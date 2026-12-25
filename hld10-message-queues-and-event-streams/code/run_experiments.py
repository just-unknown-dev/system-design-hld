"""Runs every HLD10 experiment against the real stack and saves each output in runs/.

Needs Docker (Compose v2), the images pinned in compose.yaml (and hld03-app, built from HLD03's folder; then
`docker compose build app`), and the HLD01 and HLD03 folders beside this one. Python 3.10+ on the host, standard
library only.
    python run_experiments.py                  # everything (about 40 minutes)
    python run_experiments.py --only burst     # one group: env, latency, outage, burst, scaleout, ordering,
                                               #   delivery, dlq, replay, retention
"""
import argparse
import csv
import json
import os
import random
import shutil
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
WORKER_LOGS = RUNS / ".workers"           # the workers write here (/logs in their containers)
PROFILES = ["--profile", "workers", "--profile", "load", "--profile", "queue"]

ROUNDS = 3                                 # timed runs are repeated, interleaved (a laptop pauses now and then)
PARTITIONS = 3                             # every bookings topic: 3 partitions
LATENCY_RATE, LATENCY_SECONDS = 25, 30     # bookings a second, at random moments: no email / email inside / Kafka
LATENCY_MODES = ("none", "sync", "kafka")
OUTAGE_RATE, OUTAGE_SECONDS, OUTAGE_DOWN_AT, OUTAGE_DOWN_FOR = 25, 60, 20, 20   # the mail service down 20 s → 40 s
BURST_RATE, BURST_SECONDS = 400, 5         # the morning burst: 2,000 bookings in 5 seconds
BURST_WORKERS = (1, 2, 3, 4)
SCALE_EVERY = 12                           # the scale-out run: a worker joins every 12 s (1 → 2 → 3 → 4)
WORKER_ENV = {"COMMIT": "after", "KEYS": "0", "DLQ": "0", "BATCH": "50", "SENDERS": "10"}
MAIL_ENV = {"MEDIAN_MS": "200", "SIGMA": "0.7", "FAIL_EVERY": "50", "SEED": "10"}
ORDER_ROOMS, ORDER_EVENTS, ORDER_SEEDS = 50, 10, (1, 2, 3)
ORDER_MODES = {"keyed": ["--keyed"], "unkeyed": [], "keyed-threads": ["--keyed", "--threads", "10"]}
DELIVERY_EVENTS, DELIVERY_KILLS = 600, 8   # one worker, killed (SIGKILL) mid-batch 8 times while it works
DELIVERY_MODES = {"before": {"COMMIT": "before"}, "after": {"COMMIT": "after"},
                  "keys": {"COMMIT": "after", "KEYS": "1"}}
DLQ_EVENTS, DLQ_POISON, DLQ_CUT_S = 600, 40, 30   # event 40 has a broken address; without a DLQ we stop after 30 s
REPLAY_EVENTS = 2000
RETENTION_S, RETENTION_RATE, RETENTION_SECONDS, RETENTION_WORK = 20, 40, 60, 0.05
SERVICE_ENV = {"EMAIL": "kafka", "TOPIC": "bookings", "GROUP": "emails", "LOG_DIR": "", **WORKER_ENV, **MAIL_ENV}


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


current_env = dict(SERVICE_ENV)


def compose(*args: str, **kw) -> str:
    return run("docker", "compose", *PROFILES, *args, env=current_env, **kw)


def save_json(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n")


def vm_time() -> float:
    """The Docker VM's clock (the one every container, k6 and Kafka use), read inside a container."""
    return float(compose("exec", "-T", "app", "python", "-c", "import time; print(time.time())"))


# ---------------------------------------------------------------- the stack
def fresh() -> None:
    """A fresh stack: an empty Kafka, an empty database (HLD01's schema + 100 rooms), an empty mail log."""
    compose("down", "-v", "--remove-orphans", "--timeout", "2")
    if WORKER_LOGS.exists():
        shutil.rmtree(WORKER_LOGS)
    WORKER_LOGS.mkdir(parents=True)
    compose("up", "-d", "--wait", "db", "kafka", "mail", "app")
    kafka_tool("kafka-topics.sh", "--list")              # waits until the broker answers


def kafka_tool(tool: str, *args: str, save: str | None = None) -> str:
    """One of Kafka's own command-line tools, run inside the broker's container."""
    return compose("exec", "-T", "kafka", f"/opt/kafka/bin/{tool}", "--bootstrap-server", "localhost:9092", *args,
                   save=save)


def topic(name: str, partitions: int = PARTITIONS, *configs: str) -> None:
    kafka_tool("kafka-topics.sh", "--create", "--topic", name, "--partitions", str(partitions),
               *(x for c in configs for x in ("--config", c)))


def service(**settings) -> None:
    """(Re)start the booking service with these settings, an empty bookings table and an empty mail log."""
    current_env.update({k.upper(): str(v) for k, v in settings.items()})
    compose("up", "-d", "--wait", "--force-recreate", "--no-deps", "app")
    psql("TRUNCATE bookings RESTART IDENTITY")
    mail("/reset", post=True)


def psql(sql: str) -> str:
    return compose("exec", "-T", "db", "psql", "-qtAU", "postgres", "-d", "booking", "-c", sql)


def mail(path: str, post: bool = False, body: dict | None = None) -> dict:
    """Ask the mail service (from inside its container: nothing is published to the host)."""
    data = json.dumps(body or {}).encode()
    req = (f"urllib.request.Request('http://localhost:8025{path}', data={data!r}, method='POST')" if post
           else f"'http://localhost:8025{path}'")
    code = f"import urllib.request, sys; sys.stdout.write(urllib.request.urlopen({req}, timeout=60).read().decode())"
    return json.loads(compose("exec", "-T", "mail", "python", "-c", code))


def save_inbox(name: str) -> list[dict]:
    """The mail service's log for this run, kept compact: what, booking, sender, when asked (t0) and done (t), and
    when the booking was made (booked_at: from the event, for the emails the workers sent)."""
    inbox = mail("/inbox")["inbox"]
    senders = {s: f"w{i + 1}" for i, s in enumerate(sorted({e["sender"] for e in inbox if e["sender"] != "booking"}))}
    path = RUNS / f"{name}-inbox.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["what", "booking", "sender", "t0", "t", "booked_at"])
        for e in inbox:
            w.writerow([e["what"], e["booking"], senders.get(e["sender"], e["sender"]), e["t0"], e["t"],
                        e.get("bookedAt") or ""])
    return inbox


def workers(n: int, run_name: str, **settings) -> None:
    """Start n email workers (one consumer group), each logging to runs/.workers/<run>/<worker>.jsonl."""
    (WORKER_LOGS / run_name).mkdir(parents=True, exist_ok=True)
    current_env.update({**WORKER_ENV, "LOG_DIR": f"/logs/{run_name}", **{k.upper(): str(v) for k, v in settings.items()}})
    compose("up", "-d", "--no-recreate", "--scale", f"worker={n}", "worker")


def stop_workers() -> None:
    compose("rm", "-sf", "worker")


def worker_names() -> dict[str, str]:
    """Container name → hostname (the worker's name in its log and in the consumer group)."""
    out = run("docker", "ps", "-a", "--filter", "label=com.docker.compose.project=hld10",
              "--filter", "label=com.docker.compose.service=worker", "--format", "{{.Names}} {{.ID}}")
    return {name: cid[:12] for name, cid in (l.split() for l in out.splitlines() if l.strip())}


def collect_worker_logs(run_name: str, name: str) -> None:
    """The workers' logs for this run → runs/<name>-workers.jsonl (one file, in time order)."""
    lines = []
    for f in sorted((WORKER_LOGS / run_name).glob("*.jsonl")):
        lines += [json.loads(l) for l in f.read_text(encoding="utf-8").splitlines() if l.strip()]
    lines.sort(key=lambda e: e["t"])
    ids = {cid: f"w{i + 1}" for i, cid in enumerate(sorted({e["worker"] for e in lines}))}
    with open(RUNS / f"{name}-workers.jsonl", "w", encoding="utf-8", newline="\n") as f:
        for e in lines:
            e["worker"] = ids[e["worker"]]
            f.write(json.dumps(e) + "\n")


def lag_sampler(topic_name: str, group: str, name: str, expect: int = 0, seconds: float = 300) -> str:
    """Start the lag sampler (load/lag.py) in the background; returns its container's name."""
    out = compose("run", "-d", "-T", "driver", "python", "lag.py", "--topic", topic_name, "--group", group,
                  "--out", f"/runs/{name}-lag.csv", "--expect", str(expect), "--seconds", str(seconds))
    return out.strip().splitlines()[-1]


def wait_for(container: str) -> None:
    """Wait for a background driver (the lag sampler) to finish; stop everything if it failed."""
    code = run("docker", "wait", container).strip()
    logs = run("docker", "logs", container, check=False)
    run("docker", "rm", container, check=False)
    if code != "0":
        raise SystemExit(f"{container} failed ({code}):\n{logs}")


def wait_idle(run_name: str, timeout: float = 60) -> None:
    """Wait until no worker is in the middle of a batch: in every worker's log, the last batch has its "done" line
    (the lag reaches 0 when a batch is committed, which with COMMIT=before is before its emails are sent)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        busy = False
        for f in (WORKER_LOGS / run_name).glob("*.jsonl"):
            whats = [json.loads(l)["what"] for l in f.read_text(encoding="utf-8").splitlines() if l.strip()]
            last = next((w for w in reversed(whats) if w in ("batch", "done")), "done")
            busy |= last == "batch"
        if not busy:
            return
        time.sleep(0.25)
    raise SystemExit(f"{run_name}: a worker was still busy after {timeout} s")


def k6(name: str, env: dict) -> None:
    """One k6 run of load/book.js: its summary (.json, .txt) and every request (-requests.csv)."""
    (RUNS / name).parent.mkdir(parents=True, exist_ok=True)
    args = ["run", "--rm", "-T", *(x for k, v in env.items() for x in ("-e", f"{k}={v}")),
            "-e", "K6_CSV_TIME_FORMAT=unix_milli", "k6", "run", "--no-color", "-q",
            f"--summary-export=/runs/{name}.json", f"--out=csv=/runs/{name}.csv", "book.js"]
    compose(*args, save=f"{name}.txt")
    requests_from_raw(name)


def requests_from_raw(name: str) -> None:
    """Every request of a run from k6's raw rows: (start, unix seconds; time in ms; status). Saved as
    <name>-requests.csv; k6's raw file (many MB) is deleted."""
    raw = RUNS / f"{name}.csv"
    rows = []
    with open(raw, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration":
                ms = float(r["metric_value"])
                rows.append(((int(r["timestamp"]) - ms) / 1000, ms, int(r["status"] or 0)))
    rows.sort()
    with open(RUNS / f"{name}-requests.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["start_unix", "ms", "status"])
        w.writerows((f"{s:.4f}", round(ms, 3), st) for s, ms, st in rows)
    raw.unlink()


def container_times(container: str) -> dict:
    """When Docker says a container last started and stopped (the VM's clock, ISO 8601)."""
    out = run("docker", "inspect", container, "--format", "{{.State.StartedAt}} {{.State.FinishedAt}}").split()
    return {"startedAt": out[0], "finishedAt": out[1]}


# ---------------------------------------------------------------- the runs
def env() -> None:
    fresh()
    lines = [
        run("docker", "version", "--format", "Docker engine {{.Server.Version}}").strip(),
        run("docker", "info", "--format", "Docker VM: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory").strip(),
        "Host CPU: " + run("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name",
                           check=False).strip(),
        compose("exec", "-T", "app", "python", "-V").strip(),
        "confluent-kafka " + compose("exec", "-T", "app", "python", "-c",
                                     "import importlib.metadata as m, confluent_kafka as k; "
                                     "print(m.version('confluent-kafka'), '+ librdkafka', k.libversion()[0])").strip(),
        "Kafka " + kafka_tool("kafka-broker-api-versions.sh", "--version").strip(),
        compose("exec", "-T", "db", "postgres", "--version").strip(),
        compose("run", "--rm", "-T", "k6", "version").strip(),
        "mail stand-in: " + json.dumps(MAIL_ENV),
    ]
    (RUNS / "environment.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    configs = kafka_tool("kafka-configs.sh", "--describe", "--all", "--entity-type", "brokers", "--entity-name", "1")
    keep = ("log.retention.hours", "log.retention.ms", "log.retention.check.interval.ms", "log.segment.bytes",
            "num.partitions", "group.initial.rebalance.delay.ms", "offsets.retention.minutes",
            "group.consumer.session.timeout.ms", "process.roles")
    (RUNS / "kafka-broker-config.txt").write_text(      # "name=value" (without the tool's sensitive=/synonyms=)
        "\n".join(l.strip().split(" sensitive=")[0] for l in configs.splitlines() if l.strip().split("=")[0] in keep)
        + "\n", encoding="utf-8", newline="\n")


def latency() -> None:
    """Bookings at an open load: no email, the email inside the request, the email through Kafka. Interleaved."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode in LATENCY_MODES:
            name = f"latency/round-{n}/{mode}"
            t, g = f"lat-{n}-{mode}", f"emails-lat-{n}-{mode}"
            topic(t)
            service(email=mode, topic=t)
            if mode == "kafka":
                workers(3, name.replace("/", "_"), topic=t, group=g)
            k6(name, {"RATE": LATENCY_RATE, "DURATION": f"{LATENCY_SECONDS}s"})
            if mode == "kafka":                   # let the workers finish sending before the log is read
                wait_for(lag_sampler(t, g, name, expect=1, seconds=60))
                wait_idle(name.replace("/", "_"))
                collect_worker_logs(name.replace("/", "_"), name)
                stop_workers()
            save_inbox(name)
            print(f"   {name}", flush=True)


def outage() -> None:
    """The mail service goes down (every send: 503) for 20 s in a minute of bookings: email inside vs through Kafka."""
    fresh()
    for mode in ("sync", "kafka"):
        name, t, g = f"outage/{mode}", f"outage-{mode}", f"emails-outage-{mode}"
        topic(t)
        service(email=mode, topic=t)
        sampler = None
        if mode == "kafka":
            workers(3, f"outage_{mode}", topic=t, group=g)
            # stops once the topic holds (nearly) every booking and the lag has been 0 for 2 s
            sampler = lag_sampler(t, g, name, expect=OUTAGE_RATE * OUTAGE_SECONDS - 5, seconds=OUTAGE_SECONDS + 90)
        load = subprocess.Popen(["docker", "compose", *PROFILES, "run", "--rm", "-T", "-e", f"RATE={OUTAGE_RATE}",
                                 "-e", f"DURATION={OUTAGE_SECONDS}s", "-e", "K6_CSV_TIME_FORMAT=unix_milli", "k6",
                                 "run", "--no-color", "-q", f"--summary-export=/runs/{name}.json",
                                 f"--out=csv=/runs/{name}.csv", "book.js"], cwd=HERE, env={**os.environ, **current_env},
                                stdout=open(RUNS / f"{name}.txt", "w", encoding="utf-8"), stderr=subprocess.DEVNULL)
        time.sleep(OUTAGE_DOWN_AT + 3)            # k6 takes ~3 s to start
        down = mail("/outage", post=True, body={"seconds": OUTAGE_DOWN_FOR})   # every send: 503, at once
        load.wait()
        requests_from_raw(name)
        if sampler:                               # the emails that waited go out now
            wait_for(sampler)
            wait_idle(f"outage_{mode}")
            collect_worker_logs(f"outage_{mode}", name)
            stop_workers()
        save_inbox(name)
        save_json(f"{name}-events.json", {**down, "bookings": int(psql("SELECT count(*) FROM bookings").strip())})
        print(f"   {name}", flush=True)


def burst_run(name: str, run_dir: str, t: str, g: str, start_workers: int, add_every: float = 0) -> None:
    topic(t)
    service(email="kafka", topic=t)
    workers(start_workers, run_dir, topic=t, group=g)
    time.sleep(3)                                # the group forms before the burst
    total = BURST_RATE * BURST_SECONDS
    sampler = lag_sampler(t, g, name, expect=total, seconds=240)
    k6(name, {"RATE": BURST_RATE, "DURATION": f"{BURST_SECONDS}s", "SPREAD": "0"})
    if add_every:                                # scale out while it drains: a worker joins every add_every s
        joined = []
        for n in range(start_workers + 1, 5):
            time.sleep(add_every)
            joined.append(vm_time())
            compose("up", "-d", "--no-recreate", "--scale", f"worker={n}", "worker")
        time.sleep(3)
        kafka_tool("kafka-consumer-groups.sh", "--describe", "--group", g, "--members", "--verbose",
                   save=f"{name}-members.txt")
        kafka_tool("kafka-consumer-groups.sh", "--describe", "--group", g, save=f"{name}-describe.txt")
        save_json(f"{name}-joined.json", {"joinedAt": joined})
    wait_for(sampler)
    wait_idle(run_dir)
    collect_worker_logs(run_dir, name)
    stop_workers()
    save_inbox(name)


def burst() -> None:
    """The morning burst through the booking service, drained by 1, 2, 3 or 4 workers from the start. Interleaved."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for w in BURST_WORKERS:
            name = f"burst/round-{n}/workers-{w}"
            burst_run(name, name.replace("/", "_"), f"burst-{n}-{w}", f"emails-burst-{n}-{w}", w)
            print(f"   {name}", flush=True)


def scaleout() -> None:
    """One burst, one worker at first; another joins every SCALE_EVERY seconds until there are 4 (3 partitions)."""
    fresh()
    burst_run("scaleout/scaleout", "scaleout", "scaleout", "emails-scaleout", 1, add_every=SCALE_EVERY)


def ordering() -> None:
    """Each room's events in order? With the room as the key, without a key, and with 10 at a time in a consumer."""
    fresh()
    for seed in ORDER_SEEDS:
        for mode, flags in ORDER_MODES.items():
            t = f"rooms-{mode}-{seed}"
            topic(t)
            compose("run", "--rm", "-T", "driver", "python", "ordering.py", "--topic", t, "--group", f"calendar-{t}",
                    "--rooms", str(ORDER_ROOMS), "--events", str(ORDER_EVENTS), "--seed", str(seed), *flags,
                    "--out", f"/runs/ordering/{mode}-{seed}.json", save=f"ordering/{mode}-{seed}.txt")
            print("   " + (RUNS / f"ordering/{mode}-{seed}.txt").read_text(encoding="utf-8").strip(), flush=True)


def batches_started(run_name: str) -> int:
    """How many batches the run's workers have started so far (from their logs)."""
    return sum(f.read_text(encoding="utf-8").count('"what": "batch"') for f in (WORKER_LOGS / run_name).glob("*.jsonl"))


def delivery() -> None:
    """One worker, killed with SIGKILL in the middle of a batch DELIVERY_KILLS times while it works through
    DELIVERY_EVENTS bookings: commit before sending, commit after, commit after + idempotency keys. Interleaved."""
    fresh()
    for n in range(1, ROUNDS + 1):
        for mode, settings in DELIVERY_MODES.items():
            name, run_dir = f"delivery/round-{n}/{mode}", f"delivery_{n}_{mode}"
            t, g = f"delivery-{n}-{mode}", f"emails-delivery-{n}-{mode}"
            topic(t)
            mail("/reset", post=True)
            compose("run", "--rm", "-T", "driver", "python", "produce.py", "--topic", t, "--count",
                    str(DELIVERY_EVENTS), save=f"{name}-produce.txt")
            sampler = lag_sampler(t, g, name, expect=DELIVERY_EVENTS, seconds=240)
            workers(1, run_dir, topic=t, group=g, **settings)
            container = next(iter(worker_names()))
            rng, kills = random.Random(n * 10 + len(mode)), []
            for k in range(DELIVERY_KILLS):
                seen = batches_started(run_dir)
                while batches_started(run_dir) == seen:        # wait for the next batch to start...
                    time.sleep(0.05)
                time.sleep(rng.uniform(0.2, 1.2))              # ...then kill it somewhere in the middle
                run("docker", "kill", "-s", "KILL", container)
                killed = container_times(container)["finishedAt"]
                run("docker", "start", container)
                kills.append({"killedAt": killed, "startedAt": container_times(container)["startedAt"]})
            wait_for(sampler)
            wait_idle(run_dir)
            collect_worker_logs(run_dir, name)
            stop_workers()
            save_inbox(name)
            save_json(f"{name}-kills.json", {"events": DELIVERY_EVENTS, "kills": kills})
            print(f"   {name}", flush=True)


def dlq() -> None:
    """A poison message (a broken address) among DLQ_EVENTS bookings, 3 workers: without a dead-letter topic the
    worker retries it forever (we stop after DLQ_CUT_S); with one, it's parked after 3 tries."""
    fresh()
    for mode in ("no-dlq", "dlq"):
        name, run_dir, t, g = f"dlq/{mode}", f"dlq_{mode}", f"poison-{mode}", f"emails-poison-{mode}"
        topic(t)
        topic(f"{t}.dlq", 1)
        mail("/reset", post=True)
        compose("run", "--rm", "-T", "driver", "python", "produce.py", "--topic", t, "--count", str(DLQ_EVENTS),
                "--poison", str(DLQ_POISON), save=f"{name}-produce.txt")
        sampler = lag_sampler(t, g, name, expect=DLQ_EVENTS, seconds=DLQ_CUT_S if mode == "no-dlq" else 120)
        workers(3, run_dir, topic=t, group=g, dlq=1 if mode == "dlq" else 0)
        wait_for(sampler)
        if mode == "dlq":
            wait_idle(run_dir)
        if mode == "dlq":
            compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server",
                    "localhost:9092", "--topic", f"{t}.dlq", "--from-beginning", "--max-messages", "1",
                    "--formatter-property", "print.headers=true", "--formatter-property", "print.key=true", "--timeout-ms", "10000",
                    save=f"{name}-dlq-topic.txt", check=False)
        kafka_tool("kafka-consumer-groups.sh", "--describe", "--group", g, save=f"{name}-describe.txt")
        collect_worker_logs(run_dir, name)
        stop_workers()
        save_inbox(name)
        print(f"   {name}", flush=True)


def replay() -> None:
    """A queue vs a log: after the email workers have read everything, can a new reader still get it?"""
    fresh()
    compose("up", "-d", "--wait", "redis")
    t, g = "replay", "emails-replay"
    topic(t)
    mail("/reset", post=True)
    compose("run", "--rm", "-T", "driver", "python", "produce.py", "--topic", t, "--count", str(REPLAY_EVENTS),
            save="replay/produce.txt")
    sampler = lag_sampler(t, g, "replay/emails", expect=REPLAY_EVENTS, seconds=240)
    workers(3, "replay", topic=t, group=g)
    wait_for(sampler)
    wait_idle("replay")
    stop_workers()
    kafka_tool("kafka-consumer-groups.sh", "--describe", "--group", g, save="replay/emails-describe.txt")
    compose("run", "--rm", "-T", "driver", "python", "queue_vs_log.py", "--topic", t, "--out", "/runs/replay/replay.json",
            save="replay/replay.txt")
    kafka_tool("kafka-consumer-groups.sh", "--describe", "--group", f"analytics-{t}", save="replay/analytics-describe.txt")
    print("   " + (RUNS / "replay/replay.txt").read_text(encoding="utf-8").strip(), flush=True)


def retention() -> None:
    """Producers faster than the consumer, for a minute, on a topic that keeps events RETENTION_S seconds."""
    fresh()
    t = "slow"
    topic(t, 1, f"retention.ms={RETENTION_S * 1000}", "segment.ms=2000")
    kafka_tool("kafka-configs.sh", "--describe", "--entity-type", "topics", "--entity-name", t,
               save="retention/topic-config.txt")
    compose("run", "--rm", "-T", "driver", "python", "retention.py", "--topic", t, "--group", "slow-reader",
            "--rate", str(RETENTION_RATE), "--seconds", str(RETENTION_SECONDS), "--work", str(RETENTION_WORK),
            "--retention-s", str(RETENTION_S), "--out", "/runs/retention/retention.json", save="retention/retention.txt")
    print("   " + (RUNS / "retention/retention.txt").read_text(encoding="utf-8").strip(), flush=True)


GROUPS = {"env": env, "latency": latency, "outage": outage, "burst": burst, "scaleout": scaleout,
          "ordering": ordering, "delivery": delivery, "dlq": dlq, "replay": replay, "retention": retention}

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--only", nargs="*", choices=list(GROUPS), help="run only these groups")
    args = a.parse_args()
    # Every folder is made here, by us, before any container writes: k6 runs as a non-root user and can't write
    # into a folder that a root container (the driver) made first.
    for folder in ("outage", "scaleout", "ordering", "dlq", "replay", "retention"):
        (RUNS / folder).mkdir(parents=True, exist_ok=True)
    for folder in ("latency", "burst", "delivery"):
        for n in range(1, ROUNDS + 1):
            (RUNS / folder / f"round-{n}").mkdir(parents=True, exist_ok=True)
    try:
        for name in args.only or list(GROUPS):
            print(f"== {name} {time.strftime('%H:%M:%S')}", flush=True)
            GROUPS[name]()
    finally:
        compose("down", "-v", "--remove-orphans", "--timeout", "2", check=False)
        if WORKER_LOGS.exists():
            shutil.rmtree(WORKER_LOGS, ignore_errors=True)
    print("done", flush=True)
