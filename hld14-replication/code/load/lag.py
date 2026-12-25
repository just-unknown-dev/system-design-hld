"""HLD14: how long until a write on the primary can be read on a replica (replication lag), per write.

Every `every` seconds a probe thread writes one row (id 1, 2, 3, …) on the primary and notes when the primary said
"done". A watcher on the replica asks for the newest probe id every `poll_ms` ms and notes when each id first shows
up. Lag of one write = first seen on the replica − done on the primary (both on this container's clock). Meanwhile
`writers` threads make bookings on the primary (the write load), and a sampler reads pg_stat_replication on the
primary every 100 ms (how far behind each replica says it is).

    python lag.py --name lag/try --seconds 20 --writers 4 --batch 100 --replica replica1 --lane 1
"""
import argparse
import threading
import time

from common import WriteLoad, connect, save, wal_lsn

a = argparse.ArgumentParser()
a.add_argument("--name", required=True)
a.add_argument("--seconds", type=float, default=20)
a.add_argument("--every", type=float, default=0.02)       # a probe write every 20 ms (50 a second)
a.add_argument("--poll-ms", type=float, default=1)        # the watcher's pause between looks
a.add_argument("--writers", type=int, default=0)
a.add_argument("--batch", type=int, default=100)
a.add_argument("--replica", default="replica1")
a.add_argument("--lane", type=int, default=1)
args = a.parse_args()

primary, replica, sampler_db = connect("primary"), connect(args.replica), connect("primary")
start_id = primary.execute("SELECT coalesce(max(id), 0) FROM probe").fetchone()[0]
done: dict[int, float] = {}       # probe id -> when the primary answered "done"
seen: dict[int, float] = {}       # probe id -> when the replica first showed it
looks = [0]
samples: list[list] = []
stop = threading.Event()

SAMPLE = """SELECT application_name, pg_current_wal_lsn() - sent_lsn, pg_current_wal_lsn() - flush_lsn,
                   pg_current_wal_lsn() - replay_lsn, extract(epoch FROM write_lag) * 1000,
                   extract(epoch FROM flush_lag) * 1000, extract(epoch FROM replay_lag) * 1000, sync_state
            FROM pg_stat_replication ORDER BY application_name"""


def probe() -> None:
    n = start_id
    nxt = time.time()
    while not stop.is_set():
        n += 1
        primary.execute("INSERT INTO probe (id) VALUES (%s)", (n,))
        done[n] = time.time()
        nxt += args.every
        time.sleep(max(0.0, nxt - time.time()))


def watch() -> None:
    last = start_id
    while not stop.is_set() or last < max(done, default=start_id):
        newest = replica.execute("SELECT coalesce(max(id), 0) FROM probe").fetchone()[0]
        t = time.time()
        looks[0] += 1
        for i in range(last + 1, newest + 1):
            seen[i] = t
        last = max(last, newest)
        if stop.is_set() and time.time() > stop_at[0] + 30:
            break                                  # a probe that never arrives (shouldn't happen)
        time.sleep(args.poll_ms / 1000)


def sample() -> None:
    t0 = time.time()
    while not stop.is_set():
        rows = sampler_db.execute(SAMPLE).fetchall()
        samples.append([round(time.time() - t0, 3), [list(r) for r in rows]])
        time.sleep(0.1)


stop_at = [0.0]
wal0 = wal_lsn(primary)
with WriteLoad(args.writers, args.batch, args.lane) as load:
    time.sleep(2 if args.writers else 0)        # let the write load get going first
    rows0, wal1, t0 = load.rows, wal_lsn(primary), time.time()
    threads = [threading.Thread(target=f, daemon=True) for f in (probe, watch, sample)]
    for t in threads:
        t.start()
    time.sleep(args.seconds)
    stop.set()
    stop_at[0] = time.time()
    rows1, wal2, t1 = load.rows, wal_lsn(primary), time.time()
for t in threads:
    t.join()

ids = sorted(done)
probes = [[i, round(done[i], 6), round(seen[i], 6) if i in seen else None] for i in ids]
lags = [(seen[i] - done[i]) * 1000 for i in ids if i in seen]
out = {"args": vars(args), "probes": probes, "looks": looks[0],
       "writeRowsPerSecond": round((rows1 - rows0) / (t1 - t0), 1),
       "walBytesPerSecond": round((wal2 - wal1) / (t1 - t0)), "walBytes": wal2 - wal0,
       "samples": samples}
save(args.name, out)
lags.sort()
print(f"{args.name}: {len(lags)} of {len(ids)} probes seen; lag ms median {lags[len(lags) // 2]:.2f}, "
      f"p99 {lags[int(len(lags) * 0.99)]:.2f}, max {lags[-1]:.2f}; {out['writeRowsPerSecond']} rows/s, "
      f"{out['walBytesPerSecond'] / 1e6:.2f} MB WAL/s, {looks[0]} looks", flush=True)
