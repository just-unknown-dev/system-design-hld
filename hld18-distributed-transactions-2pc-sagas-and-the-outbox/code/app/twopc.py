"""Two-phase commit across the two databases, with Postgres's own PREPARE TRANSACTION.
The bookings service is the coordinator; Postgres A (bookings) and Postgres B (deposits) are the participants.

    python twopc.py disabled --out F        what Postgres says by default (max_prepared_transactions = 0)
    python twopc.py bench --rounds 3 --ops 500 --out F
                                            one database vs two separate commits vs two-phase commit, timed
    python twopc.py coordinator --n N --die-after-prepare
                                            book and take the deposit with 2PC; die right after both said yes
    python twopc.py block --resolve-after 60 --out F
                                            the blocking problem (run_experiments.py restarts Postgres A meanwhile)
"""
import argparse
import json
import os
import signal
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime

import psycopg
from psycopg import sql

from common import BOOKINGS_DB, DEPOSIT_CENTS, DEPOSITS_DB, say, slot

BOOK = ("INSERT INTO bookings (id, room_name, during, booked_by, status)"
        " VALUES (%s, %s, tsrange(%s, %s), %s, 'confirmed')")
DEPOSIT = ("INSERT INTO deposits (booking_id, amount_cents, status, idem_key, taken_by)"
           " VALUES (%s, %s, 'taken', %s, %s)")
DEMO_ROOM, DEMO_START, DEMO_END = "4B", datetime(2027, 1, 4, 10, 0), datetime(2027, 1, 4, 11, 0)


def connect(url: str) -> psycopg.Connection:
    return psycopg.connect(url, autocommit=True)   # we send BEGIN / PREPARE / COMMIT ourselves


def two_phase_commit(a: psycopg.Connection, b: psycopg.Connection, n: int, room: str, start, end,
                     die_after_prepare: bool = False) -> None:
    gid = f"booking-{n}"
    a.execute("BEGIN")
    a.execute(BOOK, (n, room, start, end, "2pc"))
    b.execute("BEGIN")
    b.execute(DEPOSIT, (n, DEPOSIT_CENTS, f"deposit/{n}", "2pc"))
    # Phase 1, prepare: each database writes the transaction to disk and promises it can still commit it
    a.execute(sql.SQL("PREPARE TRANSACTION {}").format(sql.Literal(gid)))
    b.execute(sql.SQL("PREPARE TRANSACTION {}").format(sql.Literal(gid)))
    if die_after_prepare:
        os.kill(os.getpid(), signal.SIGKILL)       # the coordinator crashes: both said yes, nobody decided
    # The decision, written down before anyone is told
    a.execute("INSERT INTO coordinator_log (gid, decision) VALUES (%s, 'commit')", (gid,))
    # Phase 2, commit: tell every participant
    a.execute(sql.SQL("COMMIT PREPARED {}").format(sql.Literal(gid)))
    b.execute(sql.SQL("COMMIT PREPARED {}").format(sql.Literal(gid)))


def one_database(a: psycopg.Connection, n: int, room: str, start, end) -> None:
    """Before the change request: the deposit lived in the bookings database. One transaction, one commit."""
    with a.transaction():
        a.execute(BOOK, (n, room, start, end, "one-db"))
        a.execute("INSERT INTO local_deposits (booking_id, amount_cents) VALUES (%s, %s)", (n, DEPOSIT_CENTS))


def two_commits(a: psycopg.Connection, b: psycopg.Connection, n: int, room: str, start, end) -> None:
    """Two databases, two separate transactions: fast, and not atomic (a crash in between leaves half)."""
    with a.transaction():
        a.execute(BOOK, (n, room, start, end, "two-commits"))
    with b.transaction():
        b.execute(DEPOSIT, (n, DEPOSIT_CENTS, f"deposit/{n}", "two-commits"))


def pct(values: list[float], p: float) -> float:
    s = sorted(values)
    return s[max(1, -(-len(s) * p // 100)) - 1]


def wal_syncs(conn: psycopg.Connection) -> int:
    """How many times this database has synced its write-ahead log to disk (pg_stat_wal), our own share flushed first."""
    conn.execute("SELECT pg_stat_force_next_flush()")
    return conn.execute("SELECT wal_sync FROM pg_stat_wal").fetchone()[0]


def bench(rounds: int, ops: int) -> dict:
    a, b = connect(BOOKINGS_DB), connect(DEPOSITS_DB)
    n = 100_000
    out = {"rounds": rounds, "ops": ops, "runs": []}
    for r in range(1, rounds + 1):
        for mode in ("one-db", "two-commits", "2pc"):
            syncs0 = (wal_syncs(a), wal_syncs(b))
            ms = []
            for _ in range(ops):
                n += 1
                room, start, end = slot(n)
                t = time.perf_counter()
                if mode == "one-db":
                    one_database(a, n, room, start, end)
                elif mode == "two-commits":
                    two_commits(a, b, n, room, start, end)
                else:
                    two_phase_commit(a, b, n, room, start, end)
                ms.append((time.perf_counter() - t) * 1000)
            syncs = (wal_syncs(a) - syncs0[0], wal_syncs(b) - syncs0[1])
            out["runs"].append({"round": r, "mode": mode, "ms": [round(x, 3) for x in ms],
                                "medMs": round(statistics.median(ms), 3), "p99Ms": round(pct(ms, 99), 3),
                                "maxMs": round(max(ms), 3), "walSyncsA": syncs[0], "walSyncsB": syncs[1]})
            say(mode, r, out["runs"][-1]["medMs"], out["runs"][-1]["p99Ms"])
    # every 2PC booking has its deposit, and nothing is left prepared
    two = [x[0] for x in a.execute("SELECT id FROM bookings WHERE booked_by = '2pc'")]
    deposits = {x[0] for x in b.execute("SELECT booking_id FROM deposits WHERE taken_by = '2pc'")}
    out["check"] = {"twoPcBookings": len(two), "withDeposit": sum(1 for i in two if i in deposits),
                    "depositsWithoutBooking": len(deposits - set(two)),
                    "preparedLeftA": a.execute("SELECT count(*) FROM pg_prepared_xacts").fetchone()[0],
                    "preparedLeftB": b.execute("SELECT count(*) FROM pg_prepared_xacts").fetchone()[0],
                    "logged": a.execute("SELECT count(*) FROM coordinator_log").fetchone()[0]}
    return out


def disabled() -> dict:
    """Postgres's default: prepared transactions are switched off."""
    a = connect(BOOKINGS_DB)
    setting = a.execute("SHOW max_prepared_transactions").fetchone()[0]
    a.execute("BEGIN")
    try:
        a.execute("PREPARE TRANSACTION 'try-it'")
        error = None
        a.execute("ROLLBACK PREPARED 'try-it'")   # it worked after all: don't leave it behind
    except psycopg.Error as e:
        error = {"sqlstate": e.sqlstate, "message": e.diag.message_primary, "hint": e.diag.message_hint}
    a.execute("ROLLBACK")
    return {"maxPreparedTransactions": setting, "error": error}


def rows(conn: psycopg.Connection, query: str) -> list[dict]:
    cur = conn.execute(query)
    names = [d.name for d in cur.description]
    return [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in zip(names, r)} for r in cur]


PREPARED = "SELECT gid, prepared, owner, database FROM pg_prepared_xacts ORDER BY gid"
WAITING = ("SELECT pid, state, wait_event_type, wait_event, left(query, 90) AS query FROM pg_stat_activity"
           " WHERE wait_event_type = 'Lock'")


def try_to_book(t0: float, label: str, events: list) -> None:
    """Another booking request: room 4B, 10:30–11:30, overlapping the prepared one. It waits for that lock."""
    start = time.time()
    try:
        c = connect(BOOKINGS_DB)
        c.execute("SELECT set_config('application_name', %s, false)", (label,))
        events.append({"t": round(start - t0, 3), "who": label, "what": "asks for 4B 10:30-11:30"})
        c.execute(BOOK, (9_002 if label == "waiter-2" else 9_001, DEMO_ROOM, datetime(2027, 1, 4, 10, 30),
                         datetime(2027, 1, 4, 11, 30), label))
        events.append({"t": round(time.time() - t0, 3), "who": label, "what": "booked",
                       "waitedS": round(time.time() - start, 3)})
    except psycopg.Error as e:
        events.append({"t": round(time.time() - t0, 3), "who": label, "what": "error",
                       "error": f"{type(e).__name__}: {str(e).strip().splitlines()[0]}",
                       "waitedS": round(time.time() - start, 3)})


def wait_for_db(url: str) -> psycopg.Connection:
    while True:
        try:
            return connect(url)
        except psycopg.Error:
            time.sleep(0.2)


def block(resolve_after: float) -> dict:
    events: list[dict] = []
    out: dict = {"resolveAfterS": resolve_after, "events": events}
    a, b = connect(BOOKINGS_DB), connect(DEPOSITS_DB)
    out["lockTimeout"] = a.execute("SHOW lock_timeout").fetchone()[0]
    out["maxPreparedTransactions"] = a.execute("SHOW max_prepared_transactions").fetchone()[0]
    # The coordinator books 4B 10:00–11:00 with its deposit, by 2PC, and dies right after both databases said yes
    t0 = time.time()
    p = subprocess.run([sys.executable, "-u", __file__, "coordinator", "--n", "9000", "--die-after-prepare"],
                       capture_output=True, text=True)
    events.append({"t": round(time.time() - t0, 3), "who": "coordinator", "what": "killed after prepare",
                   "exit": p.returncode})
    say("prepared")                          # run_experiments.py restarts Postgres A a few seconds from now
    out["preparedA"], out["preparedB"] = rows(a, PREPARED), rows(b, PREPARED)
    out["coordinatorLog"] = rows(a, "SELECT gid, decision FROM coordinator_log")
    # Another booking of the same room waits; other rooms and reads don't
    w1 = threading.Thread(target=try_to_book, args=(t0, "waiter-1", events))
    w1.start()
    time.sleep(1.0)
    s = time.perf_counter()
    a.execute(BOOK, (9_100, "Atlas", DEMO_START, DEMO_END, "other-room"))
    out["otherRoomMs"] = round((time.perf_counter() - s) * 1000, 3)
    s = time.perf_counter()
    seen = a.execute("SELECT count(*) FROM bookings WHERE room_name = '4B'").fetchone()[0]
    out["readMs"], out["readSees"] = round((time.perf_counter() - s) * 1000, 3), seen
    out["waiting"] = rows(a, WAITING)
    out["preparedLocks"] = rows(a, "SELECT locktype, mode, granted FROM pg_locks WHERE pid IS NULL ORDER BY 1, 2")
    w1.join(timeout=resolve_after)           # until the restart cuts its connection
    a = wait_for_db(BOOKINGS_DB)
    events.append({"t": round(time.time() - t0, 3), "who": "bookings-db", "what": "back after restart"})
    out["preparedAAfterRestart"] = rows(a, PREPARED)
    w2 = threading.Thread(target=try_to_book, args=(t0, "waiter-2", events))
    w2.start()
    time.sleep(2.0)
    out["waitingAfterRestart"] = rows(a, WAITING)
    # Someone resolves it by hand: no decision in the coordinator's log, so abort (roll back) in both databases
    time.sleep(max(0.0, t0 + resolve_after - time.time()))
    decision = a.execute("SELECT decision FROM coordinator_log WHERE gid = 'booking-9000'").fetchone()
    verb = "COMMIT PREPARED" if decision and decision[0] == "commit" else "ROLLBACK PREPARED"
    b = wait_for_db(DEPOSITS_DB)
    a.execute(f"{verb} 'booking-9000'")
    b.execute(f"{verb} 'booking-9000'")
    events.append({"t": round(time.time() - t0, 3), "who": "operator", "what": verb})
    w2.join()
    out["preparedAAfter"], out["preparedBAfter"] = rows(a, PREPARED), rows(b, PREPARED)
    out["room4B"] = rows(a, "SELECT id, booked_by, lower(during) AS start, status FROM bookings WHERE room_name = '4B'")
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["disabled", "bench", "coordinator", "block"])
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--ops", type=int, default=500)
    ap.add_argument("--n", type=int, default=9000)
    ap.add_argument("--die-after-prepare", action="store_true")
    ap.add_argument("--resolve-after", type=float, default=60)
    ap.add_argument("--out")
    args = ap.parse_args()
    if args.what == "coordinator":
        two_phase_commit(connect(BOOKINGS_DB), connect(DEPOSITS_DB), args.n, DEMO_ROOM, DEMO_START, DEMO_END,
                         die_after_prepare=args.die_after_prepare)
        sys.exit(0)
    result = {"disabled": disabled, "bench": lambda: bench(args.rounds, args.ops),
              "block": lambda: block(args.resolve_after)}[args.what]()
    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, indent=1)
        f.write("\n")
    say("saved", args.out)
