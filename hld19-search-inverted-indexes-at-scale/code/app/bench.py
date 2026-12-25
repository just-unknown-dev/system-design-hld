"""How long one search takes: Postgres LIKE / ILIKE (reads every row) vs OpenSearch (looks the word up).

One client, one query at a time, timed on the client (the search box's server would see the same). Every word is
asked `reps` times a round; rounds are interleaved and alternate which engine goes first (a laptop pauses now and then).

    python bench.py --name latency --targets pg-like:bookings,pg-ilike:bookings,os:bookings --words meeting,budget
"""
import argparse
import json
import os
import time

import psycopg

from opensearch import OpenSearch

DB = os.environ.get("DATABASE_URL", "postgresql://postgres:hld19-local-only@db/booking")

# The search box: the total number of matches, and the first ten (Postgres can't rank them; OpenSearch ranks by BM25)
LIKE = "SELECT id, title, count(*) OVER () FROM {table} WHERE title LIKE %s OR notes LIKE %s LIMIT 10"
ILIKE = "SELECT id, title, count(*) OVER () FROM {table} WHERE title ILIKE %s OR notes ILIKE %s LIMIT 10"


def match(word: str) -> dict:
    return {"query": {"match": {"text": word}}, "size": 10, "track_total_hits": True, "_source": ["title"]}


def run_one(kind: str, where: str, word: str, db, es) -> tuple[float, int, float | None]:
    """One search: (client ms, matches, the engine's own ms or None)."""
    t = time.perf_counter()
    if kind.startswith("pg"):
        sql = (LIKE if kind == "pg-like" else ILIKE).format(table=where)
        rows = db.execute(sql, [f"%{word}%", f"%{word}%"]).fetchall()
        ms = (time.perf_counter() - t) * 1000
        return ms, (rows[0][2] if rows else 0), None
    r = es.search(where, match(word))
    ms = (time.perf_counter() - t) * 1000
    return ms, r["hits"]["total"]["value"], r["took"]


def main() -> None:
    a = argparse.ArgumentParser()
    a.add_argument("--name", required=True)
    a.add_argument("--targets", required=True, help="kind:table-or-index, comma separated; kind = pg-like, pg-ilike, os")
    a.add_argument("--words", required=True)
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--pg-reps", type=int, default=30)
    a.add_argument("--os-reps", type=int, default=200)
    a.add_argument("--warmup", type=int, default=3)
    args = a.parse_args()
    targets = [t.split(":") for t in args.targets.split(",")]
    words = args.words.split(",")
    es = OpenSearch()
    out = {"targets": args.targets, "words": words, "rounds": [], "plans": {}}
    with psycopg.connect(DB, autocommit=True) as db:
        for kind, where in targets:                      # warm up each engine and save Postgres's plan once
            for w in words:
                for _ in range(args.warmup):
                    run_one(kind, where, w, db, es)
            if kind.startswith("pg"):
                sql = (LIKE if kind == "pg-like" else ILIKE).format(table=where)
                plan = db.execute("EXPLAIN (ANALYZE, BUFFERS) " + sql, [f"%{words[0]}%"] * 2).fetchall()
                out["plans"][f"{kind}:{where}:{words[0]}"] = [r[0] for r in plan]
        for r in range(1, args.rounds + 1):
            order = targets if r % 2 == 1 else targets[::-1]
            for w in words:
                for kind, where in order:
                    reps = args.pg_reps if kind.startswith("pg") else args.os_reps
                    ms, took, total = [], [], None
                    for _ in range(reps):
                        m, total, t = run_one(kind, where, w, db, es)
                        ms.append(round(m, 3))
                        if t is not None:
                            took.append(t)
                    out["rounds"].append({"round": r, "kind": kind, "where": where, "word": w, "matches": total,
                                          "ms": ms, "took": took})
                    print(f"round {r} {kind}:{where} {w!r}: {total} matches, median "
                          f"{sorted(ms)[len(ms) // 2]:.2f} ms", flush=True)
    json.dump(out, open(f"/runs/{args.name}.json", "w"), indent=1)


if __name__ == "__main__":
    main()
