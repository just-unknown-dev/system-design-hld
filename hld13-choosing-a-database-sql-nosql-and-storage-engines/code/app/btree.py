"""What a B-tree costs: reads walk one path from the root, and every index is one more tree to update on a write.

Reads: how deep Postgres's B-trees are for a million bookings (pageinspect's bt_metap), and the pages one lookup by id
touches (EXPLAIN ANALYZE's buffer count).
Writes: the same 100,000 bookings inserted into an empty table, 1,000 per transaction, with the primary key only, then
with 1, 3 and 5 more B-tree indexes, and with the full-text GIN index instead; three interleaved rounds. Rows a
second, and the write-ahead log (WAL) Postgres wrote for them (its position, and pg_stat_wal), per row. Twice per
setup: from our Python client (one INSERT per row, as an app would send them), and inside Postgres (INSERT ... SELECT
from a table that already holds the rows, 1,000 per statement), where the client's own cost is out of the way.

    python btree.py --rounds 3 --out /runs/btree
"""
import argparse
import json
import time
from itertools import islice
from pathlib import Path

from data import bookings
from stores import connect

ROWS, BATCH = 100_000, 1_000
INDEXES = {   # the secondary indexes each setup adds (the primary key is always there)
    "0": [],
    "1": ["(user_id, starts_at)"],
    "3": ["(user_id, starts_at)", "(room_id, starts_at)", "(starts_at)"],
    "5": ["(user_id, starts_at)", "(room_id, starts_at)", "(starts_at)", "(ends_at)", "(title)"],
    "gin": ["USING gin (to_tsvector('english', title))"],
}


def create(pg, setup: str):
    pg.execute("DROP TABLE IF EXISTS w")
    pg.execute("CREATE TABLE w (id BIGINT PRIMARY KEY, room_id INTEGER NOT NULL, user_id INTEGER NOT NULL, "
               "starts_at TIMESTAMP NOT NULL, ends_at TIMESTAMP NOT NULL, title TEXT NOT NULL) "
               "WITH (autovacuum_enabled = off)")
    for i, cols in enumerate(INDEXES[setup]):
        pg.execute(f"CREATE INDEX w_{i} ON w {cols}")


def wal(pg) -> dict:
    """Where the write-ahead log is (its LSN: exact), and pg_stat_wal's counters. A backend reports its counters
    lazily, so first ask it to flush them (it does so once that statement ends), then read."""
    pg.execute("SELECT pg_stat_force_next_flush()")
    lsn = pg.execute("SELECT pg_current_wal_insert_lsn()").fetchone()[0]
    r, f, b = pg.execute("SELECT wal_records, wal_fpi, wal_bytes FROM pg_stat_wal").fetchone()
    return {"lsn": str(lsn), "records": r, "fpi": f, "bytes": int(b)}


def insert(pg, rows) -> dict:
    pg.execute("CHECKPOINT")                                 # every run starts from the same place in the log
    w0 = wal(pg)
    t0 = time.perf_counter()
    with pg.cursor() as cur:
        for i in range(0, len(rows), BATCH):
            with pg.transaction():
                cur.executemany("INSERT INTO w (id, room_id, user_id, starts_at, ends_at, title) "
                                "VALUES (%s, %s, %s, %s, %s, %s)", rows[i:i + BATCH])
    s = time.perf_counter() - t0
    w1 = wal(pg)
    sizes = pg.execute("SELECT pg_table_size('w'), pg_indexes_size('w')").fetchone()
    lsn_bytes = int(pg.execute("SELECT pg_wal_lsn_diff(%s, %s)", (w1["lsn"], w0["lsn"])).fetchone()[0])
    return {"seconds": round(s, 3), "rowsPerSecond": round(len(rows) / s, 1),
            "walBytes": lsn_bytes, "walBytesStat": w1["bytes"] - w0["bytes"], "walRecords": w1["records"] - w0["records"],
            "walFpi": w1["fpi"] - w0["fpi"], "tableBytes": sizes[0], "indexBytes": sizes[1]}


def insert_inside(pg) -> dict:
    """The same rows, copied inside Postgres from w_src: 1,000 per statement (each its own transaction)."""
    pg.execute("CHECKPOINT")
    w0 = wal(pg)
    t0 = time.perf_counter()
    for i in range(0, ROWS, BATCH):
        pg.execute("INSERT INTO w SELECT * FROM w_src WHERE id > %s AND id <= %s", (i, i + BATCH))
    s = time.perf_counter() - t0
    w1 = wal(pg)
    lsn_bytes = int(pg.execute("SELECT pg_wal_lsn_diff(%s, %s)", (w1["lsn"], w0["lsn"])).fetchone()[0])
    return {"seconds": round(s, 3), "rowsPerSecond": round(ROWS / s, 1), "walBytes": lsn_bytes,
            "walRecords": w1["records"] - w0["records"], "walFpi": w1["fpi"] - w0["fpi"]}


def reads(pg) -> dict:
    """How deep the B-trees are, and the pages one lookup touches."""
    out = {}
    for index in ("bookings_pkey", "bookings_user_start"):
        level, root = pg.execute(f"SELECT level, root FROM bt_metap('{index}')").fetchone()
        pages = pg.execute(f"SELECT pg_relation_size('{index}') / current_setting('block_size')::int").fetchone()[0]
        out[index] = {"level": level, "levels": level + 1, "pages": pages}
    booking_id = 424_242
    pg.execute("SELECT * FROM bookings WHERE id = %s", (booking_id,)).fetchall()      # warm
    plan = [r[0] for r in pg.execute("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT * FROM bookings WHERE id = %s",
                                     (booking_id,)).fetchall()]
    js = pg.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM bookings WHERE id = %s",
                    (booking_id,)).fetchone()[0][0]["Plan"]
    out["lookup"] = {"bookingId": booking_id, "plan": plan,
                     "pages": js["Shared Hit Blocks"] + js["Shared Read Blocks"],
                     "rows": pg.execute("SELECT count(*) FROM bookings").fetchone()[0],
                     "tablePages": pg.execute("SELECT relpages FROM pg_class WHERE relname = 'bookings'").fetchone()[0]}
    out["blockSize"] = int(pg.execute("SHOW block_size").fetchone()[0])
    return out


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--out", default="/runs/btree")
    args = a.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    pg, _, _ = connect()
    rows = [(b["id"], b["room_id"], b["user_id"], b["start"], b["end"], b["title"]) for b in islice(bookings(), ROWS)]
    result = {"rows": ROWS, "batch": BATCH, "indexes": INDEXES, "reads": reads(pg), "runs": []}
    create(pg, "0")                                           # the rows, once, for the inside-Postgres copies
    insert(pg, rows)
    pg.execute("DROP TABLE IF EXISTS w_src")
    pg.execute("ALTER TABLE w RENAME TO w_src")
    pg.execute("ALTER INDEX w_pkey RENAME TO w_src_pkey")
    pg.execute("VACUUM ANALYZE w_src")
    create(pg, "0")                                           # a warm-up, not kept
    insert(pg, rows[:20_000])
    create(pg, "0")
    insert_inside(pg)
    setups = list(INDEXES)
    for rnd in range(1, args.rounds + 1):
        k = (rnd - 1) % len(setups)
        for setup in setups[k:] + setups[:k]:                  # a different setup goes first each round
            create(pg, setup)
            r = insert(pg, rows)
            create(pg, setup)
            r["inside"] = insert_inside(pg)
            result["runs"].append({"round": rnd, "setup": setup, **r})
            print(f"round {rnd} indexes {setup:>3}: {r['rowsPerSecond']:9.1f} rows/s from Python, "
                  f"{r['inside']['rowsPerSecond']:9.1f} inside, {r['walBytes'] / ROWS:7.1f} / "
                  f"{r['inside']['walBytes'] / ROWS:7.1f} WAL bytes a row", flush=True)
    pg.execute("DROP TABLE IF EXISTS w")
    pg.execute("DROP TABLE IF EXISTS w_src")
    (out / "btree.json").write_text(json.dumps(result, indent=1, default=str) + "\n")
