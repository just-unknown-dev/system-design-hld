"""HLD06: the click writer dying at the worst moment, on purpose. It read a batch of clicks from the queue and saved it
in Postgres, then died before acknowledging it. Run this with the writer stopped; then start the writer: it reads its
unacknowledged batch again first (the pending entries list) and saves it again, and ON CONFLICT skips every click
that is already there. Nothing lost, nothing counted twice.
    python crash_demo.py <clicks>   -> one JSON line
"""
import json
import os
import sys
import time
from datetime import UTC, datetime

import psycopg
import redis

from click_writer import CONSUMER, GROUP, INSERT, STREAM


def main(n: int) -> None:
    r = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    for i in range(n):  # n clicks arrive while the writer is down
        r.xadd(STREAM, {"code": f"demo{i % 50}", "at_us": time.time_ns() // 1000})
    try:
        r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
    msgs = r.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=n)[0][1]  # the writer reads them…
    ids = [m for m, _ in msgs]
    codes = [f["code"] for _, f in msgs]
    at = [datetime.fromtimestamp(int(f["at_us"]) / 1e6, UTC) for _, f in msgs]
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        with db.transaction():
            saved = db.execute(INSERT, (ids, codes, at)).rowcount  # …saves them…
        rows = db.execute("SELECT count(*) FROM clicks").fetchone()[0]
    # …and "dies" here: no XACK. The batch stays in the pending entries list.
    print(json.dumps({"clicks": n, "read": len(ids), "savedBeforeCrash": saved, "rowsAfterCrash": rows,
                      "pendingAfterCrash": r.xpending(STREAM, GROUP)["pending"]}))


if __name__ == "__main__":
    main(int(sys.argv[1]))
