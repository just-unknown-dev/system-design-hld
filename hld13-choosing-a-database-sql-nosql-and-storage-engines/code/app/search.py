"""The change request: "search bookings by any word in the title".

Postgres: LIKE '%offsite%' (no ordinary index can help a pattern that starts with %, so it reads every row) vs a
full-text GIN index on the title's words. Three table sizes (the first 10,000 and 100,000 bookings, and all of them),
each with the same GIN index; three interleaved rounds; plans from EXPLAIN (ANALYZE, BUFFERS). MongoDB, in one line:
a regex (reads every document) vs a text index. Redis's core has no way to ask this at all; Redis 8 ships a search
module (the Redis Query Engine), so: one more index, declared with FT.CREATE. Every method must return exactly the
same bookings.

    python search.py --rounds 3 --out /runs/search
"""
import argparse
import csv
import json
import time
from pathlib import Path

from stores import connect

WORD = "offsite"
TABLES = {"bookings_10k": 10_000, "bookings_100k": 100_000, "bookings": None}      # None = every booking
REPS = {"like": {"bookings_10k": 60, "bookings_100k": 20, "bookings": 8}, "fts": 60,
        "mongo-regex": 6, "mongo-text": 60, "redis-ft": 60}
REDIS_FT = ["FT.CREATE", "bookings_title", "ON", "HASH", "PREFIX", "1", "booking:", "SCHEMA", "title", "TEXT"]


def redis_search(r):
    return r.execute_command("FT.SEARCH", "bookings_title", f"@title:{WORD}", "LIMIT", "0", "10000",
                             "RETURN", "1", "title")


def redis_found(found) -> tuple[int, list[str]]:
    """FT.SEARCH's answer as (total, keys), whether it came back as a RESP2 list or a RESP3 map."""
    if isinstance(found, dict):
        return int(found.get("total_results", 0)), [x["id"] for x in found.get("results", [])]
    return int(found[0]), list(found[1::2])


def as_dict(info) -> dict:
    return info if isinstance(info, dict) else dict(zip(info[::2], info[1::2]))


def like_sql(table: str) -> str:
    return f"SELECT id, title FROM {table} WHERE title LIKE '%{WORD}%'"


def fts_sql(table: str) -> str:
    return (f"SELECT id, title FROM {table} "
            f"WHERE to_tsvector('english', title) @@ to_tsquery('english', '{WORD}')")


def gin_index(table: str) -> str:   # the full-text index: every word of every title, pointing at its rows
    return f"CREATE INDEX {table}_title_fts ON {table} USING gin (to_tsvector('english', title))"


def timed(f, n) -> list[float]:
    out = []
    for _ in range(n):
        t0 = time.perf_counter_ns()
        f()
        out.append((time.perf_counter_ns() - t0) / 1e6)
    return out


def redis_setup(r) -> dict:
    """Redis's search module indexes every booking:* hash in the background; wait until it has read them all."""
    t0 = time.perf_counter()
    r.execute_command(*REDIS_FT)
    while True:
        info = as_dict(r.execute_command("FT.INFO", "bookings_title"))
        if float(info.get("indexing", 0)) == 0 and float(info.get("percent_indexed", 1)) >= 1:
            break
        time.sleep(0.2)
    keep = ("num_docs", "num_terms", "num_records", "inverted_sz_mb", "doc_table_size_mb", "offset_vectors_sz_mb",
            "key_table_size_mb", "total_index_memory_sz_mb", "hash_indexing_failures")
    return {"buildMs": round((time.perf_counter() - t0) * 1000, 1), "command": " ".join(REDIS_FT),
            "info": {k: info.get(k) for k in keep}, "usedMemoryBytes": r.info("memory")["used_memory"]}


def setup(pg, db) -> dict:
    """The smaller tables (the first N bookings), the GIN index on each, and MongoDB's text index; build times and
    sizes. The big table's GIN index is built three times (interleaved with nothing else; the fastest is shown)."""
    info = {}
    for t, n in TABLES.items():
        if n and pg.execute("SELECT to_regclass(%s)", (t,)).fetchone()[0] is None:
            pg.execute(f"CREATE TABLE {t} AS SELECT * FROM bookings WHERE id <= {n}")
            pg.execute(f"ALTER TABLE {t} ADD PRIMARY KEY (id)")
    builds = []
    for rnd in range(3):
        for t in TABLES:
            pg.execute(f"DROP INDEX IF EXISTS {t}_title_fts")
            t0 = time.perf_counter()
            pg.execute(gin_index(t))
            builds.append({"round": rnd + 1, "table": t, "ms": round((time.perf_counter() - t0) * 1000, 1)})
    pg.execute("VACUUM ANALYZE")
    for t in TABLES:
        info[t] = {"rows": pg.execute(f"SELECT count(*) FROM {t}").fetchone()[0],
                   "tableBytes": pg.execute(f"SELECT pg_table_size('{t}')").fetchone()[0],
                   "ginBytes": pg.execute(f"SELECT pg_relation_size('{t}_title_fts')").fetchone()[0],
                   "ginBuildMs": [b["ms"] for b in builds if b["table"] == t]}
    t0 = time.perf_counter()
    if "title_text" not in db.bookings.index_information():
        db.bookings.create_index([("title", "text")], name="title_text", default_language="english")
    info["mongoTextIndex"] = {"buildMs": round((time.perf_counter() - t0) * 1000, 1),
                              "bytes": db.command("collStats", "bookings")["indexSizes"].get("title_text")}
    return info


def plans(pg, db) -> dict:
    out = {}
    for t in TABLES:
        for kind, sql in (("like", like_sql(t)), ("fts", fts_sql(t))):
            text = [r[0] for r in pg.execute("EXPLAIN (ANALYZE, BUFFERS) " + sql).fetchall()]
            js = pg.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql).fetchone()[0][0]
            out[f"{kind}:{t}"] = {"text": text, "json": js}
    for kind, f in (("mongo-regex", {"title": {"$regex": WORD}}), ("mongo-text", {"$text": {"$search": WORD}})):
        e = db.command("explain", {"find": "bookings", "filter": f, "projection": {"title": 1}},
                       verbosity="executionStats")
        s = e["executionStats"]
        out[kind] = {k: s.get(k) for k in ("nReturned", "totalKeysExamined", "totalDocsExamined", "executionTimeMillis")}
        plan, stages = e["queryPlanner"]["winningPlan"], []
        while plan:
            stages.append(plan.get("stage"))
            plan = plan.get("inputStage") or (plan.get("inputStages") or [None])[0]
        out[kind]["stages"] = stages
    return out


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--out", default="/runs/search")
    args = a.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    pg, db, r = connect()
    memory0 = r.info("memory")["used_memory"]
    info = setup(pg, db)
    try:
        info["redisSearch"] = {**redis_setup(r), "usedMemoryBeforeBytes": memory0}
    except Exception as e:                              # keep Postgres's and MongoDB's results whatever happens here
        info["redisSearch"] = {"error": f"{type(e).__name__}: {e}"}
        print("redis search setup failed:", e, flush=True)
    # the same bookings either way?
    same = {}
    for t in TABLES:
        like = sorted(pg.execute(like_sql(t)).fetchall())
        fts = sorted(pg.execute(fts_sql(t)).fetchall())
        same[t] = {"like": len(like), "fts": len(fts), "identical": like == fts}
    regex = sorted(d["_id"] for d in db.bookings.find({"title": {"$regex": WORD}}, {"_id": 1}))
    text = sorted(d["_id"] for d in db.bookings.find({"$text": {"$search": WORD}}, {"_id": 1}))
    pg_ids = [i for i, _ in sorted(pg.execute(like_sql("bookings")).fetchall())]
    same["mongo"] = {"regex": len(regex), "text": len(text), "identical": regex == text, "sameAsPostgres": regex == pg_ids}
    if "error" not in info["redisSearch"]:
        raw = redis_search(r)
        total, keys = redis_found(raw)
        ids = sorted(int(k.split(":")[1]) for k in keys)
        same["redis"] = {"total": total, "returned": len(ids), "sameAsPostgres": ids == pg_ids,
                         "shape": type(raw).__name__}
    info["same"] = same
    asks = {}
    for t in TABLES:
        asks[("like", t)] = (lambda t=t: pg.execute(like_sql(t)).fetchall(), REPS["like"][t])
        asks[("fts", t)] = (lambda t=t: pg.execute(fts_sql(t)).fetchall(), REPS["fts"])
    asks[("mongo-regex", "bookings")] = (lambda: list(db.bookings.find({"title": {"$regex": WORD}}, {"title": 1})),
                                         REPS["mongo-regex"])
    asks[("mongo-text", "bookings")] = (lambda: list(db.bookings.find({"$text": {"$search": WORD}}, {"title": 1})),
                                        REPS["mongo-text"])
    if "error" not in info["redisSearch"]:
        asks[("redis-ft", "bookings")] = (lambda: redis_search(r), REPS["redis-ft"])
    for f, n in asks.values():                          # warm-up, not kept
        timed(f, max(2, n // 4))
    for rnd in range(1, args.rounds + 1):
        rows, order = [], list(asks)
        k = (rnd - 1) * 3 % len(order)
        for key in order[k:] + order[:k]:
            f, n = asks[key]
            for i, ms in enumerate(timed(f, n)):
                rows.append((key[0], key[1], i, round(ms, 4)))
            print(f"round {rnd} {key[0]:12} {key[1]:14} done", flush=True)
        with open(out / f"round-{rnd}.csv", "w", newline="") as fh:
            w = csv.writer(fh, lineterminator="\n")
            w.writerow(["method", "table", "call", "ms"])
            w.writerows(rows)
    info["plans"] = plans(pg, db)
    (out / "search.json").write_text(json.dumps(info, indent=1, default=str) + "\n")
    print(json.dumps(same), flush=True)
