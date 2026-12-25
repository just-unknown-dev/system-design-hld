"""The three questions (stores.py), timed in each store, one call at a time from this container.

Each round asks every question of every store with the same seeded parameters; the stores take turns in a different
order each round (a laptop pauses now and then, so the rounds are interleaved, and the video shows each store's
fastest round by p99). Before the timed rounds: one warm-up pass (not kept), and a check that every store gives the
same answers. After them: each store's own account of the work it did (Postgres's EXPLAIN, MongoDB's explain, Redis's
command counts).

    python patterns.py --rounds 3 --out /runs/patterns
"""
import argparse
import csv
import json
import random
import time
from datetime import datetime, timedelta
from pathlib import Path

from data import SEED, weekdays
from stores import (CountingConnection, connect, mongo_booking, mongo_free_rooms, mongo_free_rooms_naive,
                    mongo_user_bookings, mongo_user_bookings_lookup, pg_booking, pg_free_rooms, pg_user_bookings,
                    redis_booking, redis_free_rooms, redis_user_bookings, same_booking, same_free, same_user_list,
                    MAX_LENGTH)

TODAY = datetime(2026, 11, 9)                          # "today" (HLD04 and HLD08's Monday)
TOMORROW_10, TOMORROW_11 = datetime(2026, 11, 10, 10), datetime(2026, 11, 10, 11)
CALLS = {"by_id": 2000, "user": 2000, "free": 200, "free-naive": 10}


def params(n_bookings: int) -> dict:
    rng = random.Random(SEED + 2)
    days = list(weekdays())
    windows = [(TOMORROW_10, TOMORROW_11)] + [
        (d.replace(hour=h), d.replace(hour=h + 1)) for d, h in
        ((rng.choice(days), rng.randint(9, 17)) for _ in range(49))]
    return {"by_id": [rng.randint(1, n_bookings) for _ in range(CALLS["by_id"])],
            "user": [rng.randint(1, 20_000) for _ in range(CALLS["user"])],
            "free": [windows[i % len(windows)] for i in range(CALLS["free"])],
            "free-naive": [windows[i % len(windows)] for i in range(CALLS["free-naive"])],
            "windows": windows}


def calls(pg, db, r):
    """Every (question, store) pair and how to ask it once."""
    return {
        "by_id": {"postgres": lambda x: pg_booking(pg, x), "mongo": lambda x: mongo_booking(db, x),
                  "redis": lambda x: redis_booking(r, x)},
        "user": {"postgres": lambda u: pg_user_bookings(pg, u, TODAY), "mongo": lambda u: mongo_user_bookings(db, u, TODAY),
                 "mongo-lookup": lambda u: mongo_user_bookings_lookup(db, u, TODAY),
                 "redis": lambda u: redis_user_bookings(r, u, TODAY)},
        "free": {"postgres": lambda w: pg_free_rooms(pg, *w), "mongo": lambda w: mongo_free_rooms(db, *w),
                 "redis": lambda w: redis_free_rooms(r, *w)},
        "free-naive": {"mongo-naive": lambda w: mongo_free_rooms_naive(db, *w)},
    }


def check(ask, p) -> dict:
    """Do all the stores give exactly the same answers as Postgres? (200 bookings, 200 users, all 50 windows.)"""
    same = {"by_id": lambda store, a, x: same_booking(store, a, x),
            "user": lambda store, a, x: same_user_list(store, a),
            "free": lambda store, a, x: same_free(store, a)}
    out = {}
    for q, ref, items in (("by_id", "by_id", p["by_id"][:200]), ("user", "user", p["user"][:200]),
                          ("free", "free", p["windows"]), ("free-naive", "free", p["windows"][:10])):
        mismatches = compared = 0
        for x in items:
            expected = same[ref]("postgres", ask[ref]["postgres"](x), x)
            for store, f in ask[q].items():
                compared += 1
                mismatches += same[ref](store, f(x), x) != expected
        out[q] = {"asked": len(items), "answersCompared": compared, "mismatches": mismatches}
    return out


def timed(f, items) -> list[float]:
    ms = []
    for x in items:
        t0 = time.perf_counter_ns()
        f(x)
        ms.append((time.perf_counter_ns() - t0) / 1e6)
    return ms


def work(pg, db, r, p) -> dict:
    """Each store's own account of one call: Postgres's plan with its buffers, MongoDB's executionStats, Redis's
    commands (INFO commandstats) and round trips (our connection's count)."""
    booking_id, user_id = p["by_id"][0], p["user"][0]
    start, end = TOMORROW_10, TOMORROW_11
    plans = {}
    explain = lambda sql, args: "\n".join(row[0] for row in pg.execute(
        "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) " + sql, args).fetchall())
    plans["postgres"] = {
        "by_id": explain("SELECT id, room_id, user_id, lower(during), upper(during), title FROM bookings WHERE id = %s",
                         (booking_id,)),
        "user": explain("SELECT b.id, lower(b.during), b.title, r.name, r.floor FROM bookings b JOIN rooms r "
                        "ON r.id = b.room_id WHERE b.user_id = %s AND lower(b.during) < %s "
                        "ORDER BY lower(b.during) DESC LIMIT 20", (user_id, TODAY)),
        "free": explain("SELECT r.id, r.name FROM rooms r WHERE NOT EXISTS (SELECT 1 FROM bookings b "
                        "WHERE b.room_id = r.id AND b.during && tsrange(%s, %s)) ORDER BY r.id", (start, end)),
    }
    stats = lambda cmd: db.command("explain", cmd, verbosity="executionStats")
    keep = lambda e: {k: e["executionStats"].get(k) for k in ("nReturned", "totalKeysExamined", "totalDocsExamined",
                                                                "executionTimeMillis")} | {
        "winningPlan": stage_names(e["queryPlanner"]["winningPlan"])}
    plans["mongo"] = {
        "by_id": keep(stats({"find": "bookings", "filter": {"_id": booking_id}})),
        "user": keep(stats({"find": "bookings", "filter": {"user_id": user_id, "start": {"$lt": TODAY}},
                            "sort": {"start": -1}, "limit": 20})),
        "free": keep(stats({"distinct": "bookings", "key": "room_id",
                            "query": {"start": {"$lt": end, "$gte": start - MAX_LENGTH}, "end": {"$gt": start}}})),
        "free-naive": keep(stats({"distinct": "bookings", "key": "room_id",
                                  "query": {"start": {"$lt": end}, "end": {"$gt": start}}})),
    }
    lookup = db.command("explain", {"aggregate": "bookings", "cursor": {}, "pipeline": [
        {"$match": {"user_id": user_id, "start": {"$lt": TODAY}}}, {"$sort": {"start": -1}}, {"$limit": 20},
        {"$project": {"room": 0}},
        {"$lookup": {"from": "rooms", "localField": "room_id", "foreignField": "_id", "as": "room"}}]},
        verbosity="executionStats")
    plans["mongo"]["user-lookup"] = lookup_stats(lookup)
    redis_counts = {}
    for q, f in (("by_id", lambda: redis_booking(r, booking_id)), ("user", lambda: redis_user_bookings(r, user_id, TODAY)),
                 ("free", lambda: redis_free_rooms(r, start, end))):
        r.config_resetstat()
        sends0 = CountingConnection.sends
        f()
        sends = CountingConnection.sends - sends0
        cmd = {k[8:]: v["calls"] for k, v in r.info("commandstats").items() if not k.startswith("cmdstat_config")}
        redis_counts[q] = {"roundTrips": sends, "commands": cmd, "commandCount": sum(cmd.values())}
    plans["redis"] = redis_counts
    plans["answers"] = {"freeTomorrow": len(pg_free_rooms(pg, start, end)),
                        "userRows": len(pg_user_bookings(pg, user_id, TODAY))}
    return plans


def plan_stages(node, out=None) -> list[dict]:
    """Every stage of a MongoDB plan, top down (a $lookup run inside the query shows up as EQ_LOOKUP)."""
    out = [] if out is None else out
    if isinstance(node, dict):
        if "stage" in node:
            out.append({k: node[k] for k in ("stage", "strategy", "indexName", "foreignCollection", "nReturned",
                                              "totalDocsExamined", "totalKeysExamined") if k in node})
        for k in ("queryPlan", "inputStage", "outerStage", "innerStage"):
            if k in node:
                plan_stages(node[k], out)
        for x in node.get("inputStages", []):
            plan_stages(x, out)
    return out


def lookup_stats(e: dict) -> dict:
    """The $lookup pipeline's own account: run inside the query (EQ_LOOKUP, MongoDB 8) or as a separate stage."""
    out = {"explainKeys": sorted(e)}
    if "executionStats" in e:
        s = e["executionStats"]
        out |= {k: s.get(k) for k in ("nReturned", "totalKeysExamined", "totalDocsExamined", "executionTimeMillis")}
        out["executionStages"] = plan_stages(s.get("executionStages"))
    if "queryPlanner" in e:
        out["winningPlan"] = plan_stages(e["queryPlanner"].get("winningPlan"))
    if "stages" in e:                                  # the classic shape: $cursor, then $lookup with its own counts
        out["stages"] = [list(st.keys())[0] for st in e["stages"]]
        out["lookup"] = [{k: st["$lookup"].get(k) for k in ("totalDocsExamined", "totalKeysExamined",
                                                            "collectionScans", "indexesUsed", "nReturned")}
                         for st in e["stages"] if "$lookup" in st]
    return out


def stage_names(plan) -> list[str]:
    out = []
    while plan:
        out.append(plan.get("stage"))
        plan = plan.get("inputStage") or (plan.get("inputStages") or [None])[0]
    return out


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--out", default="/runs/patterns")
    args = a.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    pg, db, r = connect()
    n = pg.execute("SELECT max(id) FROM bookings").fetchone()[0]
    p = params(n)
    ask = calls(pg, db, r)
    for q, stores in ask.items():                       # warm-up, not kept: every store, every question, once over
        for store, f in stores.items():
            timed(f, p[q][: max(10, len(p[q]) // 4)])
    (out / "check.json").write_text(json.dumps(check(ask, p), indent=1) + "\n")
    for rnd in range(1, args.rounds + 1):
        rows = []
        for q, stores in ask.items():
            order = list(stores)
            k = (rnd - 1) % len(order)
            for store in order[k:] + order[:k]:          # a different store goes first each round
                t = time.time()
                for i, ms in enumerate(timed(stores[store], p[q])):
                    rows.append((q, store, i, round(ms, 4)))
                print(f"round {rnd} {q:10} {store:12} {time.time() - t:6.1f} s", flush=True)
        with open(out / f"round-{rnd}.csv", "w", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(["question", "store", "call", "ms"])
            w.writerows(rows)
    (out / "work.json").write_text(json.dumps(work(pg, db, r, p), indent=1, default=str) + "\n")
    (out / "params.json").write_text(json.dumps({"today": TODAY, "tomorrow": [TOMORROW_10, TOMORROW_11],
                                                 "calls": CALLS, "bookings": n, "firstBookingId": p["by_id"][0],
                                                 "firstUserId": p["user"][0], "windows": p["windows"]},
                                                indent=1, default=str) + "\n")
    print("done", flush=True)
