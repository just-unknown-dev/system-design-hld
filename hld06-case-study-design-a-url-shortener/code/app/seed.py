"""HLD06: fills an empty database: LINKS short links (random 7-character codes, real-looking long URLs) and KEYS spare
keys in the key pool. Seeded: the same rows every time. Then it measures how much space a link takes.
    python seed.py            (LINKS=1000000 KEYS=1000000 by default)
"""
import json
import os
import time

import psycopg

from codes import random_keys
from urls import real_looking_urls

LINKS = int(os.environ.get("LINKS", "1000000"))
KEYS = int(os.environ.get("KEYS", "1000000"))
SEED = 6


def main() -> None:
    t0 = time.perf_counter()
    keys = random_keys(LINKS + KEYS, seed=SEED)     # the first LINKS are in use, the rest wait in the pool
    urls = real_looking_urls(LINKS, seed=SEED)
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as c:
        with c.cursor() as cur:
            with cur.copy("COPY links (code, long_url) FROM STDIN") as cp:
                for code, url in zip(keys, urls):
                    cp.write_row((code, url))
            with cur.copy("COPY key_pool (key) FROM STDIN") as cp:
                for key in keys[LINKS:]:
                    cp.write_row((key,))
        c.execute("VACUUM ANALYZE links")
        c.execute("VACUUM ANALYZE key_pool")
        c.execute("SELECT pg_stat_statements_reset()")
        size = c.execute("SELECT count(*), pg_relation_size('links'), pg_indexes_size('links'), pg_total_relation_size('links'), "
                         "avg(length(long_url)), avg(pg_column_size(links.*)) FROM links").fetchone()
        pool = c.execute("SELECT count(*) FROM key_pool").fetchone()[0]
    rows, table, indexes, total, url_len, row_bytes = size
    print(json.dumps({"links": rows, "pool": pool, "tableBytes": table, "indexBytes": indexes, "totalBytes": total,
                      "bytesPerLink": round(total / rows, 1), "avgUrlChars": round(float(url_len), 1),
                      "avgRowBytes": round(float(row_bytes), 1), "seconds": round(time.perf_counter() - t0, 1)}))


if __name__ == "__main__":
    main()
