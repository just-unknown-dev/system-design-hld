"""The sync worker: keeps OpenSearch's copy of the bookings in step with Postgres.

    MODE=outbox   read the outbox table in order, index each changed booking, then delete those notes (default).
                  If the worker is down, the notes wait in the table and it catches up when it's back.
    MODE=notify   only listen for NOTIFY messages, no table: a change made while the worker is down is never indexed.
    REFRESH=true  ask OpenSearch to refresh right after each batch (searchable at once, at a cost); default false.
    LOG=<file>    write when each batch was picked up and when OpenSearch accepted it (for the measurements).
"""
import json
import os
import time

import psycopg

from opensearch import OpenSearch, doc

DB = os.environ.get("DATABASE_URL", "postgresql://postgres:hld19-local-only@db/booking")
MODE = os.environ.get("MODE", "outbox")
REFRESH = os.environ.get("REFRESH", "false") == "true"
LOG = open(os.environ["LOG"], "a", buffering=1) if os.environ.get("LOG") else None


def index_changes(db, es: OpenSearch, ids: list[int]) -> None:
    """Copy these bookings' current rows into OpenSearch (or delete them there if they're gone). Safe to repeat."""
    picked = time.time()
    rows = {r[0]: r for r in db.execute(
        "SELECT id, room, starts_at, title, notes FROM bookings WHERE id = ANY(%s)", [ids])}
    lines = []
    for i in dict.fromkeys(ids):                       # each booking once, in order
        if i in rows:
            lines += [{"index": {"_index": "bookings", "_id": str(i)}}, doc(*rows[i])]
        else:
            lines += [{"delete": {"_index": "bookings", "_id": str(i)}}]
    r = es.call("POST", "/_bulk" + ("?refresh=true" if REFRESH else ""), lines, ndjson=True)
    assert not r["errors"], r
    if LOG:
        LOG.write(json.dumps({"picked": picked, "acked": time.time(), "ids": list(dict.fromkeys(ids))}) + "\n")


def outbox_loop(db, es: OpenSearch) -> None:
    db.execute("LISTEN search_outbox")
    while True:
        batch = db.execute("SELECT seq, booking_id FROM search_outbox ORDER BY seq LIMIT 500").fetchall()
        if not batch:
            for _ in db.notifies(timeout=1.0, stop_after=1):   # sleep until the next change (or 1 s)
                pass
            continue
        index_changes(db, es, [booking_id for _, booking_id in batch])
        db.execute("DELETE FROM search_outbox WHERE seq <= %s", [batch[-1][0]])   # only after OpenSearch said OK


def notify_loop(db, es: OpenSearch) -> None:
    db.execute("LISTEN search_outbox")
    with psycopg.connect(DB, autocommit=True) as rows:   # notifies() holds `db` while it waits: read rows on another
        for note in db.notifies():                     # only changes made while we're listening
            index_changes(rows, es, [int(note.payload)])


if __name__ == "__main__":
    with psycopg.connect(DB, autocommit=True) as conn:
        print(f"sync worker: mode {MODE}, refresh after each batch: {REFRESH}", flush=True)
        (outbox_loop if MODE == "outbox" else notify_loop)(conn, OpenSearch())
