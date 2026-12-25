"""Loads the same bookings into Postgres (the source of truth) and OpenSearch (the search copy), and makes the
smaller copies used to see how each one grows.

    python load.py --docs 1000000 --out /runs/load.json
"""
import argparse
import json
import os
import time

import psycopg

from docs import bookings
from opensearch import OpenSearch, doc

DB = os.environ.get("DATABASE_URL", "postgresql://postgres:hld19-local-only@db/booking")
MAPPING = json.load(open("/opensearch/bookings.json"))


def create_index(es: OpenSearch, name: str, shards: int = 1, refresh: str = "1s") -> None:
    body = json.loads(json.dumps(MAPPING))
    body["settings"].update({"number_of_shards": shards, "refresh_interval": refresh})
    es.call("PUT", f"/{name}", body)


def settle(es: OpenSearch, name: str) -> dict:
    """Refresh, then merge each shard into one segment (a read-mostly index), so every run searches the same files."""
    es.call("PUT", f"/{name}/_settings", {"index": {"refresh_interval": "1s"}})
    es.call("POST", f"/{name}/_refresh")
    es.call("POST", f"/{name}/_forcemerge?max_num_segments=1")
    es.call("POST", f"/{name}/_refresh")
    return es.call("GET", f"/_cat/indices/{name}?format=json&bytes=b")[0]


def main() -> None:
    a = argparse.ArgumentParser()
    a.add_argument("--docs", type=int, default=1_000_000)
    a.add_argument("--sizes", default="125000,250000,500000")
    a.add_argument("--out", default="/runs/load.json")
    args = a.parse_args()
    sizes = [int(x) for x in args.sizes.split(",") if x.strip() and int(x) > 0]
    out = {"docs": args.docs}
    es = OpenSearch()

    t0 = time.perf_counter()
    with psycopg.connect(DB, autocommit=True) as db:
        with db.cursor() as cur, cur.copy("COPY bookings (id, room, starts_at, title, notes) FROM STDIN") as copy:
            for row in bookings(args.docs):
                copy.write_row(row)
        db.execute("SELECT setval(pg_get_serial_sequence('bookings', 'id'), (SELECT max(id) FROM bookings))")
        db.execute("VACUUM ANALYZE bookings")
        out["postgresS"] = round(time.perf_counter() - t0, 2)
        for n in sizes:                                  # smaller copies: the first n bookings
            db.execute(f"CREATE TABLE bookings_{n} AS SELECT * FROM bookings WHERE id <= {n}")
            db.execute(f"VACUUM ANALYZE bookings_{n}")
        out["tables"] = {t: {"rows": r, "bytes": b} for t, r, b in db.execute(
            "SELECT relname, reltuples::bigint, pg_total_relation_size(oid) FROM pg_class "
            "WHERE relkind = 'r' AND relname LIKE 'bookings%' ORDER BY relname").fetchall()}
        out["textBytes"] = db.execute("SELECT sum(octet_length(title) + 1 + octet_length(notes)) FROM bookings").fetchone()[0]

    t0 = time.perf_counter()
    create_index(es, "bookings", refresh="-1")         # no refreshes while loading
    batch, sent = [], 0
    for id, room, starts_at, title, notes in bookings(args.docs):
        batch += [{"index": {"_id": str(id)}}, doc(id, room, starts_at, title, notes)]
        if len(batch) >= 4000:
            r = es.call("POST", "/bookings/_bulk", batch, ndjson=True)
            assert not r["errors"], r
            sent += len(batch) // 2
            batch = []
    if batch:
        assert not es.call("POST", "/bookings/_bulk", batch, ndjson=True)["errors"]
    out["opensearchIndexS"] = round(time.perf_counter() - t0, 2)
    out["indexes"] = {"bookings": settle(es, "bookings")}
    out["opensearchS"] = round(time.perf_counter() - t0, 2)  # indexing + refresh + merging into one segment
    for n in sizes:
        name = f"bookings_{n}"
        create_index(es, name, refresh="-1")
        es.call("POST", "/_reindex?refresh=true",
                {"source": {"index": "bookings", "size": 5000, "query": {"range": {"id": {"lte": n}}}},
                 "dest": {"index": name}})
        out["indexes"][name] = settle(es, name)
    out["count"] = {"postgres": args.docs, "opensearch": es.call("GET", "/bookings/_count")["count"]}
    out["warnings"] = es.warnings                      # Warning headers OpenSearch sent back, with counts
    json.dump(out, open(args.out, "w"), indent=1)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
