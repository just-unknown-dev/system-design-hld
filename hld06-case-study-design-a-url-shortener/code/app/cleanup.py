"""HLD06: the cleanup job (run it every hour, from cron or a scheduler). Deletes links that expired more than
GRACE_DAYS ago, 5,000 at a time so it never holds a long lock. Until then an expired link answers 410 Gone; after
that, 404. Its code never goes back into the key pool: an old printed link must never lead somewhere new.
    python cleanup.py [grace days]      (default 30)
"""
import json
import os
import sys

import psycopg

DELETE = """DELETE FROM links WHERE code IN (
    SELECT code FROM links WHERE expires_at < now() - make_interval(days => %s) LIMIT 5000)"""


def main(grace_days: int) -> None:
    deleted = 0
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as c:
        while (n := c.execute(DELETE, (grace_days,)).rowcount) > 0:
            deleted += n
    print(json.dumps({"graceDays": grace_days, "deleted": deleted}))


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 30)
