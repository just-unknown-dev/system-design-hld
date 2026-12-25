"""HLD14: the primary dies. How long until writes work again, and which acknowledged writes survived?

`writers` threads make bookings on the primary as fast as it takes them, each with its own name (f<lane>-<writer>-<n>),
and remember every one the primary said "done" to (acknowledged). run_experiments.py kills the primary's container
(SIGKILL: no goodbye). A watchdog tries to open a TCP connection to the primary every `check_ms` ms (the address
looked up once, at the start; each try may take `check_ms` at most); after `misses` failed tries in a row it promotes
`promote` (pg_promote) and points the writers at it. When they've written to the new primary for `after`
seconds, we count the acknowledged bookings the new primary doesn't have: written, confirmed, and gone.
A sampler reads pg_stat_replication every 50 ms while the primary is alive: how far behind replica1 was just before.
Prints "ready" once the writers are going.

    python failover.py --name failover/try --writers 8 --lane 1
"""
import argparse
import socket
import threading
import time

import psycopg

from common import connect, save, slot

a = argparse.ArgumentParser()
a.add_argument("--name", required=True)
a.add_argument("--writers", type=int, default=8)
a.add_argument("--check-ms", type=float, default=100)
a.add_argument("--misses", type=int, default=3)
a.add_argument("--after", type=float, default=3)
a.add_argument("--promote", default="replica1")
a.add_argument("--lane", type=int, default=1)
args = a.parse_args()

BOOK = "INSERT INTO bookings (room_name, during, booked_by) VALUES (%s, tsrange(%s, %s), %s)"
target = ["primary"]
moved = threading.Event()          # set once the new primary takes writes
stop = threading.Event()
acked: list[list[tuple[str, float, int]]] = [[] for _ in range(args.writers)]   # (name, when "done", 0 = the old
#                                                                                 primary said it, 1 = the new one)
unknown: list[str] = []            # sent, but the connection died before the answer: maybe written, maybe not
events: dict[str, float] = {}
samples: list[list] = []
lock = threading.Lock()


def mark(what: str) -> None:
    with lock:
        events.setdefault(what, time.time())


def writer(i: int) -> None:
    db = connect(target[0])
    k = 0
    gen = 0
    while not stop.is_set():
        name = f"f{args.lane}-{i}-{k}"
        room, start, end = slot(args.lane, i * 1_000_000 + k)
        k += 1
        try:
            db.execute(BOOK, (room, start, end, name))
            t = time.time()
            acked[i].append((name, t, gen))
            if gen:
                mark("first write on the new primary")
        except (psycopg.OperationalError, psycopg.InterfaceError):
            mark("first failed write")
            with lock:
                unknown.append(name)
            moved.wait()
            gen = 1
            while not stop.is_set():
                try:
                    db = connect(target[0], connect_timeout=1)
                    break
                except psycopg.OperationalError:
                    time.sleep(0.01)


PRIMARY_IP = socket.gethostbyname("primary")


def alive() -> bool:
    """Can we still open a connection to the primary, within one check's time?"""
    try:
        with socket.create_connection((PRIMARY_IP, 5432), timeout=args.check_ms / 1000):
            return True
    except OSError:
        return False


def watchdog() -> None:
    misses = 0
    while not stop.is_set():
        t = time.time()
        if alive():
            misses = 0
        else:
            misses += 1
            mark(f"check failed {misses}")
            if misses >= args.misses:
                break
        time.sleep(max(0.0, args.check_ms / 1000 - (time.time() - t)))
    if stop.is_set():
        return
    mark("declared dead")
    new = connect(args.promote)
    ok = new.execute("SELECT pg_promote(true, 60)").fetchone()[0]
    mark("promoted")
    target[0] = args.promote
    moved.set()
    events["promoteReturned"] = ok


SAMPLE = """SELECT application_name, pg_current_wal_lsn() - sent_lsn, pg_current_wal_lsn() - write_lsn,
                   pg_current_wal_lsn() - flush_lsn, pg_current_wal_lsn() - replay_lsn, sync_state
            FROM pg_stat_replication ORDER BY application_name"""


def sampler() -> None:
    db = connect("primary")
    while not stop.is_set():
        try:
            rows = db.execute(SAMPLE).fetchall()
        except psycopg.Error:
            return
        samples.append([time.time(), [list(r) for r in rows]])
        time.sleep(0.05)


mode = connect("primary").execute("SHOW synchronous_standby_names").fetchone()[0]
threads = [threading.Thread(target=writer, args=(i,), daemon=True) for i in range(args.writers)]
threads += [threading.Thread(target=watchdog, daemon=True), threading.Thread(target=sampler, daemon=True)]
t0 = time.time()
for t in threads:
    t.start()
print("ready", flush=True)
moved.wait(timeout=120)
time.sleep(args.after)
stop.set()
time.sleep(0.5)

failed_at = events.get("first failed write")
before = [(n, t) for w in acked for n, t, g in w if g == 0]     # acknowledged by the old primary
after = [(n, t) for w in acked for n, t, g in w if g == 1]      # acknowledged by the new one
new = connect(target[0])
have = {r[0] for r in new.execute("SELECT booked_by FROM bookings WHERE booked_by LIKE %s", (f"f{args.lane}-%",))}
lost = sorted((n for n, _ in before if n not in have), key=lambda n: [int(x) for x in n[1:].split("-")])
last_ok = max((t for _, t in before), default=None)
alive = [s for s in samples if failed_at is None or s[0] < failed_at]
out = {"args": vars(args), "standbys": mode, "start": t0,
       "events": {k: (round(v - t0, 4) if isinstance(v, float) else v) for k, v in events.items()},
       "ackedBefore": len(before), "ackedAfter": len(after), "lost": len(lost), "lostNames": lost,
       "lostAfterMs": sorted(round((failed_at - t) * 1000, 2) for n, t in before if n not in have) if lost else [],
       "unknown": len(unknown), "unknownWritten": sum(n in have for n in unknown),
       "afterMissing": sum(n not in have for n, _ in after),
       "lastAckBeforeFailMs": round((failed_at - last_ok) * 1000, 2) if failed_at and last_ok else None,  # < 0: after it
       "writesPerSecond": round(len(before) / (failed_at - t0), 1) if failed_at else None,
       "lastSamples": [[round(s[0] - t0, 3), s[1]] for s in alive[-10:]]}
save(args.name, out)
print(f"{args.name} ('{mode}'): acked {len(before)} before the crash, lost {len(lost)}; unknown {len(unknown)} "
      f"({out['unknownWritten']} written); events {out['events']}", flush=True)
