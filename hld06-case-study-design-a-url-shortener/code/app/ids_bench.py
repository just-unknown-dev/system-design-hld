"""HLD06: three ways to make a short code, each creating links with several creators at once.

Each creator is a thread with its own connection to Postgres, creating links one after another for SECONDS. One
create = one statement (and one commit), so the methods compare fairly.
    python ids_bench.py <method> <creators> <seconds>   -> one JSON line
    counter    a sequence, written in base62 (one counter for everyone)
    hash       SHA-256 of the URL, 7 base62 characters; on a collision, again with a salt
    pool       claim a pre-generated key: FOR UPDATE SKIP LOCKED (skip a key another creator is claiming)
    pool-wait  the same claim with plain FOR UPDATE (wait for that key instead)
    pool-batch each creator claims 1,000 keys at once (SKIP LOCKED) and uses them one by one (a server crash loses
               at most the keys it holds: never a problem with 3.5 trillion)
"""
import json
import os
import sys
import threading
import time

import psycopg

from codes import hash_code

COUNTER = "INSERT INTO links (code, long_url) VALUES (base62(nextval('link_ids')), %s) RETURNING code"
HASH = "INSERT INTO links (code, long_url) VALUES (%s, %s) ON CONFLICT (code) DO NOTHING RETURNING code"
CLAIM = """WITH k AS (
    DELETE FROM key_pool WHERE key = (SELECT key FROM key_pool LIMIT 1 FOR UPDATE {skip})
    RETURNING key)
INSERT INTO links (code, long_url) SELECT key, %s FROM k RETURNING code"""
CLAIM_BATCH = "DELETE FROM key_pool WHERE key IN (SELECT key FROM key_pool LIMIT 1000 FOR UPDATE SKIP LOCKED) RETURNING key"
INSERT = "INSERT INTO links (code, long_url) VALUES (%s, %s) RETURNING code"


def create(c: psycopg.Connection, method: str, url: str, held: list[str]) -> int:
    """Create one link; returns how many extra tries it took (a hash collision, or a claim that got no key)."""
    claim = CLAIM.format(skip="SKIP LOCKED" if method == "pool" else "")
    tries = 0
    while True:
        if method == "pool-batch":
            if not held:  # out of keys: claim the next thousand
                held.extend(k for (k,) in c.execute(CLAIM_BATCH).fetchall())
            row = c.execute(INSERT, (held.pop(), url)).fetchone()
        elif method == "counter":
            row = c.execute(COUNTER, (url,)).fetchone()
        elif method == "hash":
            row = c.execute(HASH, (hash_code(url, salt=tries), url)).fetchone()
        else:
            row = c.execute(claim, (url,)).fetchone()
        if row is not None:
            return tries
        tries += 1


def creator(method: str, n: int, start: float, until: float, out: list) -> None:
    times, retries, held = [], 0, []
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as c:
        time.sleep(max(0.0, start - time.perf_counter()))  # everyone starts together
        i = 0
        while time.perf_counter() < until:
            t = time.perf_counter()
            retries += create(c, method, f"https://example.com/bench/{method}/{n}/{i}/{time.time_ns()}", held)
            times.append((time.perf_counter() - t) * 1000)
            i += 1
    out.append((times, retries))


def main(method: str, creators: int, seconds: float) -> None:
    out: list = []
    start = time.perf_counter() + 1.0  # time to connect first
    until = start + seconds
    threads = [threading.Thread(target=creator, args=(method, n, start, until, out)) for n in range(creators)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    times = sorted(x for ts, _ in out for x in ts)
    pick = lambda p: round(times[max(0, -(-len(times) * p // 100) - 1)], 3)  # nearest rank
    print(json.dumps({"method": method, "creators": creators, "seconds": seconds, "creates": len(times),
                      "perSecond": round(len(times) / seconds, 1), "medMs": pick(50), "p99Ms": pick(99),
                      "maxMs": round(times[-1], 3), "retries": sum(r for _, r in out)}))


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]), float(sys.argv[3]))
