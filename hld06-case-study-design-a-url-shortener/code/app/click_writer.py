"""HLD06: the click writer. Reads clicks from the queue (a Redis Stream, "clicks") and writes them to Postgres in
batches: one INSERT and one commit for many clicks. It takes whatever is waiting, up to BATCH clicks; when that's less
than a full batch, it lets the next clicks gather for the rest of EVERY_MS before reading again, so each commit (each
wait for the disk) carries many clicks: at most about ten commits a second, unless a backlog fills whole batches.

A click is acknowledged only after its batch is committed. If the writer dies, the clicks it read but never
acknowledged are still in the queue: on restart it reads those first. The queue's message id is the row's key, so a
batch written twice (the writer died after the commit, before the acknowledgement) still counts each click once.
"""
import json
import os
import time
from datetime import UTC, datetime

import psycopg
import redis

STREAM, GROUP = "clicks", "writers"
CONSUMER = os.environ.get("CONSUMER", "writer-1")
BATCH = int(os.environ.get("BATCH", "1000"))
EVERY = int(os.environ.get("EVERY_MS", "100")) / 1000

INSERT = """INSERT INTO clicks (event_id, code, clicked_at)
SELECT * FROM unnest(%s::text[], %s::text[], %s::timestamptz[])
ON CONFLICT (event_id) DO NOTHING"""


def main() -> None:
    r = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)  # each batch: its own transaction, below
    try:
        r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):  # the group already exists: fine
            raise
    replay = True  # first, anything this writer read before but never acknowledged
    print(f"{CONSUMER}: writing clicks from the queue, batches of up to {BATCH}, every {EVERY * 1000:.0f} ms", flush=True)
    while True:
        started = time.monotonic()
        reply = r.xreadgroup(GROUP, CONSUMER, {STREAM: "0" if replay else ">"}, count=BATCH, block=1000)
        msgs = reply[0][1] if reply else []
        if not msgs:
            replay = False
            continue
        ids = [m for m, _ in msgs]
        codes = [f["code"] for _, f in msgs]
        at = [datetime.fromtimestamp(int(f["at_us"]) / 1e6, UTC) for _, f in msgs]
        with db.transaction():
            written = db.execute(INSERT, (ids, codes, at)).rowcount
        r.xack(STREAM, GROUP, *ids)  # only now: the batch is safely in Postgres
        r.xdel(STREAM, *ids)
        print(json.dumps({"t": round(time.time(), 3), "batch": len(ids), "written": written,
                          "skipped": len(ids) - written, "replay": replay}), flush=True)
        if len(ids) < BATCH:  # the queue is nearly empty: let clicks gather, so the next commit carries many
            time.sleep(max(0.0, started + EVERY - time.monotonic()))


if __name__ == "__main__":
    main()
