"""HLD14: what a commit costs when the primary waits for a replica (synchronous replication), and what happens to
writes when that replica stops answering.

latency mode: one connection makes `count` bookings one after another, each its own transaction, with
`synchronous_commit` = `commit`; every commit timed. (Which replica the primary waits for, if any, is the primary's
synchronous_standby_names, set by run_experiments.py.)
stall mode (--threads N --seconds S): N connections book as fast as they can for S seconds; every commit's end time
is kept, so the commits per 100 ms show when writes stopped. Prints "ready" once they're going.

    python commits.py --name sync/try --commit on --count 1000 --lane 1
    python commits.py --name stall/try --threads 4 --seconds 12 --lane 2
"""
import argparse
import threading
import time

from common import connect, pct, save, slot

a = argparse.ArgumentParser()
a.add_argument("--name", required=True)
a.add_argument("--commit", default="on")
a.add_argument("--count", type=int, default=1000)
a.add_argument("--max-seconds", type=float, default=15)
a.add_argument("--threads", type=int, default=0)
a.add_argument("--seconds", type=float, default=12)
a.add_argument("--lane", type=int, default=1)
args = a.parse_args()

BOOK = "INSERT INTO bookings (room_name, during, booked_by) VALUES (%s, tsrange(%s, %s), %s)"

if not args.threads:
    db = connect("primary")
    db.execute(f"SET synchronous_commit = {args.commit}")
    for k in range(20):                                   # warm up the connection (not kept)
        db.execute(BOOK, (*slot(args.lane, 9_000_000 + k), "warm-up"))
    ms: list[float] = []
    t_end = time.time() + args.max_seconds
    for k in range(args.count):
        room, start, end = slot(args.lane, k)
        t0 = time.perf_counter()
        db.execute(BOOK, (room, start, end, "commit"))
        ms.append(round((time.perf_counter() - t0) * 1000, 4))
        if time.time() > t_end:
            break
    names = db.execute("SHOW synchronous_standby_names").fetchone()[0]
    save(args.name, {"args": vars(args), "standbys": names, "ms": ms})
    print(f"{args.name}: {len(ms)} commits ({args.commit}, standbys '{names}'): median {pct(ms, 50):.3f} "
          f"p99 {pct(ms, 99):.3f} max {max(ms):.3f} ms", flush=True)
else:
    ends: list[list[float]] = [[] for _ in range(args.threads)]
    stop = threading.Event()

    def writer(i: int) -> None:
        db = connect("primary")
        k = 0
        while not stop.is_set():
            db.execute(BOOK, (*slot(args.lane, i * 1_000_000 + k), "stall"))
            ends[i].append(time.time())
            k += 1

    threads = [threading.Thread(target=writer, args=(i,), daemon=True) for i in range(args.threads)]
    t0 = time.time()
    for t in threads:
        t.start()
    print("ready", flush=True)
    time.sleep(args.seconds)
    stop.set()
    time.sleep(0.5)        # a writer stuck in a commit stays stuck: don't wait for it
    names = connect("primary").execute("SHOW synchronous_standby_names").fetchone()[0]
    stuck = sum(t.is_alive() for t in threads)
    every = sorted(t - t0 for e in ends for t in e)
    save(args.name, {"args": vars(args), "standbys": names, "start": round(t0, 6), "stuck": stuck,
                     "ends": [round(t, 4) for t in every]})
    print(f"{args.name}: {len(every)} commits in {args.seconds} s ('{names}'), {stuck} writers still waiting",
          flush=True)
