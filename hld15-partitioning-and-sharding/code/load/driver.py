"""HLD15's load: many users of the booking service at once, every query going through the app's router.

    python driver.py --name skew/round-1/hash --strategy hash --traffic skew --rate 2000 --seconds 30
    python driver.py --name ceiling/round-1/one --strategy one --users 64 --seconds 15 --mix book=1

Open load (--rate): requests arrive at random moments (a Poisson process), whether or not earlier ones were answered,
and a request's time counts from the moment it arrived, so waiting for a busy shard is part of it.
Closed load (--users): each user sends the next request the moment the last one is answered (the most a setup can do).
A request is one of: `book` (book a room: one INSERT), `room` (one room's bookings that start on a day), `week` (the company's
bookings this week, the first 50). The router says which shard(s) to ask; when it names several, they are asked at
the same moment and the request waits for all of them.
Saves /runs/<name>.json: per shard (queries, latency, CPU from its own cgroup counter), per request kind, the big
customer vs the others, and the requests that had to ask several shards.
"""
import argparse
import asyncio
import json
import math
import multiprocessing as mp
import time
from datetime import timedelta

import psycopg

from router import BIG, SHARDS, Router
from shards import connect, counters, dsn, table_stats
from traffic import TODAY, Traffic, during

SQL = {
    "book": "INSERT INTO bookings (id, customer, room, during, booked_by) "
            "VALUES (%s, %s, %s, tsrange(%s, %s), %s) ON CONFLICT DO NOTHING",
    "room": "SELECT id, lower(during), booked_by FROM bookings "
            "WHERE customer = %s AND room = %s AND lower(during) >= %s AND lower(during) < %s ORDER BY lower(during)",
    "week": "SELECT id, room, lower(during), booked_by FROM bookings "
            "WHERE customer = %s AND lower(during) >= %s AND lower(during) < %s ORDER BY lower(during) LIMIT 50",
}
KINDS = list(SQL)


class Pool:
    """A few open connections to one shard; a query waits here when they're all busy."""

    def __init__(self, shard: int, size: int):
        self.shard, self.size, self.free = shard, size, asyncio.Queue()

    async def open(self):
        for _ in range(self.size):
            conn = await psycopg.AsyncConnection.connect(dsn(self.shard), autocommit=True, prepare_threshold=0)
            self.free.put_nowait(conn)

    async def close(self):
        while not self.free.empty():
            await (self.free.get_nowait()).close()


class Requests:
    """Makes one user's requests (seeded), in the shape of --traffic and --mix."""

    def __init__(self, args, seed: int, first_id: int):
        self.t, self.router, self.next_id = Traffic(args.traffic, seed), Router(args.strategy), first_id
        acc, self.mix = 0.0, []
        for kind, share in args.mix.items():
            acc += share
            self.mix.append((acc, kind))

    def make(self) -> tuple:
        t, rng = self.t, self.t.rng
        x = rng.random() * self.mix[-1][0]
        kind = next(k for edge, k in self.mix if x < edge)
        c = t.customer()
        if kind == "book":
            self.next_id += 1
            room, day = t.room(c), t.new_day()
            start, end = during(day, t.slot())
            shards = [self.router.for_booking(c, room, day, self.next_id)]
            return kind, c, shards, (self.next_id, c, room, start, end, t.person(c))
        if kind == "room":
            room, day = t.room(c), t.new_day()
            start, end = during(day, 0)
            return kind, c, self.router.for_room_day(c, room, day), (c, room, start, start + timedelta(days=1))
        start, _ = during(TODAY, 0)
        return kind, c, self.router.for_week(c, TODAY), (c, start, start + timedelta(days=7))


async def worker(index: int, args, start_wall: float) -> dict:
    loop = asyncio.get_running_loop()
    pools = [Pool(s, args.connections) for s in range(SHARDS)]
    await asyncio.gather(*(p.open() for p in pools))
    base = loop.time() + (start_wall - time.time())         # the warm-up starts here (the same moment in every worker)
    t0 = base + args.warmup                                 # the measured window: [t0, t0 + seconds)
    t_end = t0 + args.seconds
    records, lags, errors = [], [], []

    async def query(shard: int, kind: str, params: tuple):
        pool = pools[shard]
        conn = await pool.free.get()
        started = loop.time()
        try:
            cur = await conn.execute(SQL[kind], params)
            rows = cur.rowcount if kind == "book" else await cur.fetchall()
        finally:
            pool.free.put_nowait(conn)
        return shard, started, loop.time(), rows

    async def request(req: tuple, t_sched: float):
        kind, customer, shards, params = req
        try:
            subs = await asyncio.gather(*(query(s, kind, params) for s in shards))
        except psycopg.Error as e:
            errors.append(f"{kind} on shard {shards}: {type(e).__name__}: {e}"[:300])
            return
        if kind == "book":
            n = subs[0][3]                                  # 1 = booked, 0 = that slot was already taken
        else:                                               # merge the shards' answers, in time order
            merged = sorted((r for s in subs for r in s[3]), key=lambda r: r[-2])
            n = len(merged[:50] if kind == "week" else merged)
        if t_sched >= t0 and t_sched < t_end:
            records.append((KINDS.index(kind), customer == BIG, t_sched - t0, n,
                            tuple((s, a - t0, b - t0) for s, a, b, _ in subs)))

    if args.rate:                                           # open load
        rng = Requests(args, args.seed * 1000 + index, 1_000_000_000 + index * 100_000_000)
        rate = args.rate / args.workers
        t, tasks = base, set()
        while True:
            t += rng.t.rng.expovariate(rate)
            if t >= t_end:
                break
            req = rng.make()
            delay = t - loop.time()
            await asyncio.sleep(delay if delay > 0 else 0)
            if t >= t0:
                lags.append(loop.time() - t)
            task = asyncio.create_task(request(req, t))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        while tasks:
            await asyncio.gather(*list(tasks))
    else:                                                   # closed load
        async def user(u: int):
            rng = Requests(args, args.seed * 1000 + index * 100 + u, 1_000_000_000 + (index * 100 + u) * 10_000_000)
            await asyncio.sleep(max(0.0, base - loop.time()))
            while loop.time() < t_end:
                t = loop.time()
                await request(rng.make(), t)
        await asyncio.gather(*(user(u) for u in range(args.users // args.workers)))

    for p in pools:
        await p.close()
    return {"records": records, "lags": lags, "errors": errors}


def worker_main(index, args, start_wall, pipe):
    pipe.send(asyncio.run(worker(index, args, start_wall)))
    pipe.close()


# ------------------------------------------------------------------ summaries (times in ms)
def pct(sorted_values: list, p: float):
    if not sorted_values:
        return None
    return sorted_values[max(1, math.ceil(p / 100 * len(sorted_values))) - 1]


def lat(values_ms: list) -> dict:
    v = sorted(values_ms)
    if not v:
        return {"n": 0}
    r = lambda x: round(x, 2)
    return {"n": len(v), "medMs": r(pct(v, 50)), "p95Ms": r(pct(v, 95)), "p99Ms": r(pct(v, 99)),
            "p999Ms": r(pct(v, 99.9)), "maxMs": r(v[-1]), "avgMs": r(sum(v) / len(v))}


EDGES = [0, 0.5, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 50, 75, 100, 150, 200, 300, 500, 1000, 2000, 5000, 10_000, 30_000, 1e9]


def histogram(values_ms: list) -> list[dict]:
    out = [{"fromMs": a, "toMs": b if b < 1e9 else None, "count": 0} for a, b in zip(EDGES, EDGES[1:])]
    for x in values_ms:
        for i in range(len(EDGES) - 1):
            if x < EDGES[i + 1]:
                out[i]["count"] += 1
                break
    return out


def summarize(args, results: list[dict], samples: list[dict], t0_wall: float, finished_wall: float) -> dict:
    recs = [r for w in results for r in w["records"]]
    lags = sorted(x * 1000 for w in results for x in w["lags"])
    errors = [e for w in results for e in w["errors"]]
    S = args.seconds
    secs = int(S)
    end = lambda r: max(b for _, _, b in r[4])
    lat_ms = lambda r: (end(r) - r[2]) * 1000
    closed = not args.rate
    window = (lambda r: 0 <= end(r) < S) if closed else (lambda r: True)
    done = [r for r in recs if window(r)]

    out = {"name": args.name, "strategy": args.strategy, "traffic": args.traffic, "load": "closed" if closed else "open",
           "rate": args.rate, "users": args.users, "seconds": S, "warmup": args.warmup, "workers": args.workers,
           "connectionsPerShardPerWorker": args.connections, "mix": args.mix, "seed": args.seed,
           "requests": len(done), "perSecond": round(len(done) / S, 1), "errors": len(errors),
           "errorSamples": errors[:5]}
    out["latency"] = lat([lat_ms(r) for r in done])
    out["byKind"] = {k: lat([lat_ms(r) for r in done if r[0] == i]) for i, k in enumerate(KINDS)}
    big = [r for r in done if r[1]]
    out["byCustomer"] = {"big": {**lat([lat_ms(r) for r in big]), "sharePct": round(100 * len(big) / max(1, len(done)), 2)},
                         "others": lat([lat_ms(r) for r in done if not r[1]])}
    out["byKindCustomer"] = {k: {"big": lat([lat_ms(r) for r in done if r[0] == i and r[1]]),
                                 "others": lat([lat_ms(r) for r in done if r[0] == i and not r[1]])}
                             for i, k in enumerate(KINDS)}
    books = [r for r in done if r[0] == 0]
    out["writes"] = sum(r[3] for r in books)
    out["conflicts"] = len(books) - out["writes"]           # "that room is taken": ON CONFLICT DO NOTHING
    out["writesPerSecond"] = round(out["writes"] / S, 1)

    # per shard: every query it answered (a request that asked several shards counts once on each)
    shards = []
    for s in range(SHARDS):
        subs = [(r, a, b) for r in done for sh, a, b in r[4] if sh == s]
        if closed:
            subs = [(r, a, b) for r, a, b in subs if 0 <= b < S]
        waited = [(b - r[2]) * 1000 for r, a, b in subs]
        per_sec_arrived = [0] * secs
        per_sec_done = [0] * secs
        per_sec_ms: list[list] = [[] for _ in range(secs)]
        for r, a, b in subs:
            i = int(r[2])
            if 0 <= i < secs:
                per_sec_arrived[i] += 1
                per_sec_ms[i].append((b - r[2]) * 1000)
            j = int(b)
            if 0 <= j < secs:
                per_sec_done[j] += 1
        shard_writes = sum(r[3] for r, a, b in subs if r[0] == 0)
        shards.append({
            "shard": s + 1, "queries": len(subs), "queriesPerSecond": round(len(subs) / S, 1),
            "byKind": {k: sum(1 for r, a, b in subs if r[0] == i) for i, k in enumerate(KINDS)},
            "writes": shard_writes, "writesPerSecond": round(shard_writes / S, 1),
            "sharePct": None, "latency": lat(waited), "serviceMs": lat([(b - a) * 1000 for r, a, b in subs]),
            "arrivedPerSecond": per_sec_arrived, "donePerSecond": per_sec_done,
            "p99PerSecond": [round(pct(sorted(x), 99), 1) if x else None for x in per_sec_ms],
            "histogram": histogram(waited)})
    total_q = sum(x["queries"] for x in shards)
    for x in shards:
        x["sharePct"] = round(100 * x["queries"] / max(1, total_q), 2)
    out["queries"] = total_q

    # the shards' own counters: CPU over the measured window (and second by second), Postgres's totals for the run
    at = lambda t: min(samples, key=lambda m: abs(m["t"] - t))
    a, b = at(t0_wall), at(t0_wall + S)
    for s, x in enumerate(shards):
        x["cpuPct"] = round(100 * (b["shards"][s]["cpuS"] - a["shards"][s]["cpuS"]) / (b["t"] - a["t"]), 1)
        x["cpuPerSecond"] = [round(100 * (m2["shards"][s]["cpuS"] - m1["shards"][s]["cpuS"]) / (m2["t"] - m1["t"]), 1)
                             for m1, m2 in zip(samples, samples[1:]) if t0_wall - 0.5 <= m1["t"] < t0_wall + S - 0.5]
        first, last = samples[0]["shards"][s], samples[-1]["shards"][s]
        x["pg"] = {k: last[k] - first[k] for k in ("commits", "inserted", "returned", "fetched")}  # whole run, warm-up too
    out["cpuWindow"] = {"fromS": round(a["t"] - t0_wall, 2), "toS": round(b["t"] - t0_wall, 2)}
    out["shards"] = shards

    # requests that asked several shards: the slowest one sets the pace
    multi = [r for r in done if len(r[4]) > 1]
    if multi:
        slowest = [0] * SHARDS
        spread = []
        for r in multi:
            ends = [(b, sh) for sh, a, b in r[4]]
            slowest[max(ends)[1]] += 1
            spread.append((max(ends)[0] - min(ends)[0]) * 1000)
        single_same = [lat_ms(r) for r in done if len(r[4]) == 1 and r[0] in {m[0] for m in multi}]
        by_lat = sorted(multi, key=lat_ms)
        sample = lambda r: {"ms": round(lat_ms(r), 2), "kind": KINDS[r[0]],
                            "shards": [{"shard": sh + 1, "ms": round((b - r[2]) * 1000, 2)} for sh, a, b in r[4]]}
        out["gather"] = {"requests": len(multi), "latency": lat([lat_ms(r) for r in multi]),
                         "sameKindOneShard": lat(single_same), "slowestShard": slowest,
                         "spreadMs": lat(spread),
                         "examples": {"median": sample(by_lat[len(by_lat) // 2]),
                                      "p99": sample(by_lat[max(0, math.ceil(0.99 * len(by_lat)) - 1)])}}
    out["driverLagMs"] = {"medMs": round(pct(lags, 50), 2), "p99Ms": round(pct(lags, 99), 2),
                          "maxMs": round(lags[-1], 2)} if lags else None
    out["drainS"] = round(finished_wall - (t0_wall + S), 2)
    return out


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--name", required=True)
    a.add_argument("--strategy", required=True, choices=["one", "range", "hash", "directory", "split", "booking"])
    a.add_argument("--traffic", default="base", choices=["base", "skew"])
    a.add_argument("--rate", type=float, default=0, help="open load: requests a second (all workers together)")
    a.add_argument("--users", type=int, default=0, help="closed load: users, each waiting for its answer")
    a.add_argument("--seconds", type=float, default=30)
    a.add_argument("--warmup", type=float, default=3)
    a.add_argument("--mix", default="book=0.5,room=0.4,week=0.1")
    a.add_argument("--workers", type=int, default=8)
    a.add_argument("--connections", type=int, default=4, help="connections per shard per worker")
    a.add_argument("--seed", type=int, default=1)
    args = a.parse_args()
    args.mix = {k: float(v) for k, v in (x.split("=") for x in args.mix.split(","))}
    assert args.rate or args.users, "--rate or --users"

    ctx = mp.get_context("fork")
    start_wall = time.time() + 3.0                          # time for every worker to open its connections
    t0_wall = start_wall + args.warmup
    pipes, procs = [], []
    for i in range(args.workers):
        here, there = ctx.Pipe(duplex=False)
        p = ctx.Process(target=worker_main, args=(i, args, start_wall, there))
        p.start()
        pipes.append(here)
        procs.append(p)
    # opened after the workers are forked, so no worker inherits (and on exit closes) these connections
    monitors = [connect(s) for s in range(SHARDS)]
    sample = lambda: {"t": time.time(), "shards": [counters(c) for c in monitors]}
    tables_before = [table_stats(c) for c in monitors]
    samples, results = [sample()], {}
    tick = start_wall
    while len(results) < len(pipes):                        # the shards' counters once a second, until all are done
        for i, pipe in enumerate(pipes):
            if i not in results and pipe.poll():
                results[i] = pipe.recv()
        tick += 1.0
        while time.time() < tick:
            for i, pipe in enumerate(pipes):
                if i not in results and pipe.poll(0.02):
                    results[i] = pipe.recv()
        samples.append(sample())
    finished = max(time.time(), t0_wall + args.seconds)
    for p in procs:
        p.join()
    time.sleep(1.5)                                         # closed connections flush Postgres's own counters
    samples.append(sample())
    out = summarize(args, [results[i] for i in range(len(pipes))], samples, t0_wall, finished)
    for s, (a, b) in enumerate(zip(tables_before, [table_stats(c) for c in monitors])):  # the whole run, warm-up too
        out["shards"][s]["table"] = {
            **{k: b[k] - a[k] for k in ("inserted", "autovacuums", "autoanalyzes", "seqScans", "seqTupRead")},
            "indexes": {n: {k: v[k] - a["indexes"].get(n, {}).get(k, 0) for k in v} for n, v in b["indexes"].items()}}
    with open(f"/runs/{args.name}.json", "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, indent=1)
    sh = " | ".join(f"s{x['shard']} {x['sharePct']}% cpu {x['cpuPct']}% p99 {x['latency'].get('p99Ms')}" for x in out["shards"])
    print(f"{args.name}: {out['requests']} req ({out['perSecond']}/s) writes {out['writesPerSecond']}/s "
          f"p99 {out['latency'].get('p99Ms')} ms errors {out['errors']} lag p99 {(out['driverLagMs'] or {}).get('p99Ms')} || {sh}",
          flush=True)


if __name__ == "__main__":
    main()
