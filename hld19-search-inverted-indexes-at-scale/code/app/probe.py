"""Writes new bookings at a steady rate and measures when search can find each one.

A writer saves `rate` new bookings a second into Postgres (each commit timed). A prober searches OpenSearch every
20 ms for the bookings saved but not seen yet (an `ids` query through _search, which, like any search, only sees
what the last refresh made visible) and notes when each first appears. Also sampled: how many saved bookings search
can't see yet, and how many notes wait in the outbox.

    python probe.py --name sync/1s-round-1 --rate 20 --seconds 30
"""
import argparse
import json
import os
import threading
import time
from datetime import datetime

import psycopg

from docs import bookings
from opensearch import OpenSearch

DB = os.environ.get("DATABASE_URL", "postgresql://postgres:hld19-local-only@db/booking")
POLL_S = 0.02


def main() -> None:
    a = argparse.ArgumentParser()
    a.add_argument("--name", required=True)
    a.add_argument("--rate", type=float, default=20)
    a.add_argument("--seconds", type=float, default=30)
    a.add_argument("--drain", type=float, default=40, help="after the writes, keep looking this long at most")
    a.add_argument("--seed", type=int, default=1919)
    args = a.parse_args()
    saved, seen, samples = {}, {}, []
    lock = threading.Lock()
    writing = threading.Event()
    writing.set()
    t_start = time.time()

    def writer():
        docs = bookings(int(args.rate * args.seconds), seed=args.seed)
        with psycopg.connect(DB, autocommit=True) as db:
            for i, (_, room, starts_at, title, notes) in enumerate(docs):
                due = t_start + i / args.rate               # a steady schedule, not "as fast as possible"
                time.sleep(max(0.0, due - time.time()))
                booking_id = db.execute("INSERT INTO bookings (room, starts_at, title, notes) VALUES (%s, %s, %s, %s) "
                                        "RETURNING id", [room, datetime.fromisoformat(starts_at), title, notes]).fetchone()[0]
                with lock:
                    saved[booking_id] = time.time()        # committed (autocommit): the change is in the database
        writing.clear()

    w = threading.Thread(target=writer)
    w.start()
    es = OpenSearch()
    with psycopg.connect(DB, autocommit=True) as db:
        last_count = 0.0
        while True:
            now = time.time()
            with lock:
                pending = [i for i in saved if i not in seen]
            if pending:
                r = es.search("bookings", {"query": {"ids": {"values": [str(i) for i in pending]}},
                                           "size": len(pending), "_source": False})
                t = time.time()
                for h in r["hits"]["hits"]:
                    seen[int(h["_id"])] = t
            if now - last_count >= 0.1:                    # every 100 ms: how far behind is search?
                outbox = db.execute("SELECT count(*) FROM search_outbox").fetchone()[0]
                samples.append([round(now - t_start, 3), len(pending), outbox])
                last_count = now
            if not writing.is_set() and len(seen) == len(saved):
                break
            if not writing.is_set() and now - t_start > args.seconds + args.drain:
                break
            time.sleep(max(0.0, POLL_S - (time.time() - now)))
        w.join()
        # the final check: is every booking we wrote in OpenSearch, with the same title?
        es.call("POST", "/bookings/_refresh")
        ids = sorted(saved)
        got = {}
        for i in range(0, len(ids), 500):
            r = es.call("POST", "/bookings/_mget", {"ids": [str(x) for x in ids[i:i + 500]]})
            got.update({int(d["_id"]): d["_source"]["title"] for d in r["docs"] if d.get("found")})
        titles = dict(db.execute("SELECT id, title FROM bookings WHERE id = ANY(%s)", [ids]).fetchall())
        check = {"written": len(ids), "inSearch": len(got),
                 "missing": [i for i in ids if i not in got],
                 "different": [i for i in ids if i in got and got[i] != titles[i]],
                 "postgresCount": db.execute("SELECT count(*) FROM bookings").fetchone()[0],
                 "opensearchCount": es.call("GET", "/bookings/_count")["count"]}
    out = {"rate": args.rate, "seconds": args.seconds, "start": t_start, "pollS": POLL_S,
           "writes": [[i, round(saved[i] - t_start, 4), round(seen[i] - t_start, 4) if i in seen else None]
                      for i in sorted(saved)],
           "samples": samples, "check": {**check, "missing": check["missing"][:50], "missingCount": len(check["missing"]),
                                         "differentCount": len(check["different"])}}
    json.dump(out, open(f"/runs/{args.name}.json", "w"), indent=1)
    lags = sorted(s - c for _, c, s in out["writes"] if s is not None)
    print(f"{args.name}: {len(saved)} written, {len(lags)} seen; lag median "
          f"{lags[len(lags) // 2] * 1000 if lags else float('nan'):.0f} ms, max {lags[-1] * 1000 if lags else float('nan'):.0f} ms; "
          f"missing {check['missing'].__len__()}", flush=True)


if __name__ == "__main__":
    main()
