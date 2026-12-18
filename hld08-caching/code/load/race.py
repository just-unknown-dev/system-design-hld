"""HLD08: a stress test for cache-aside's race between a reader's fill and a writer's delete.

READERS threads read ROOMS rooms' prices (1 by default: the hottest) through the service as fast as they can, while
one writer changes those prices back to back. The race: a reader misses, reads the old price from Postgres, and is slow to
store it; meanwhile the writer saves the new price and deletes the cached one; then the reader stores the OLD price,
and it stays there until the TTL ends or the next change. Before changing a room again, the writer looks in Redis
itself: a cached version older than the one it saved last time is an old price put back (a stale set).
    python race.py --name race/delete-1 [--seconds 20 --readers 16 --rooms 1]
writes /runs/<name>.json: changes, checks, stale sets found (room, saved version, cached version).
"""
import argparse
import http.client
import json
import os
import random
import threading
import time
from pathlib import Path

import redis

def call(conn, method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body else None
    conn.request(method, path, body=data, headers={"Content-Type": "application/json"} if data else {})
    res = conn.getresponse()
    return json.loads(res.read())


def reader(n: int, rooms: list[str], end: float, seed: int, counts: list) -> None:
    rng = random.Random(seed * 1000 + n)
    conn = http.client.HTTPConnection("app", 8000, timeout=30)
    done = 0
    while time.time() < end:
        call(conn, "GET", f"/price?room={rng.choice(rooms)}")
        done += 1
    counts.append(done)


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--name", required=True)
    a.add_argument("--seconds", type=float, default=20)
    a.add_argument("--readers", type=int, default=16)
    a.add_argument("--rooms", type=int, default=1)
    a.add_argument("--seed", type=int, default=8)
    args = a.parse_args()
    ROOMS = [f"room-{n:03d}" for n in range(1, args.rooms + 1)]
    cache = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://redis:6379/0"))
    end = time.time() + args.seconds
    reads: list[int] = []
    threads = [threading.Thread(target=reader, args=(n, ROOMS, end, args.seed, reads)) for n in range(args.readers)]
    for t in threads:
        t.start()
    conn = http.client.HTTPConnection("app", 8000, timeout=30)
    rng = random.Random(args.seed)
    saved: dict[str, int] = {}
    changes = checks = 0
    stale = []
    i = 0
    while time.time() < end:
        room = ROOMS[i % len(ROOMS)]
        i += 1
        if room in saved:                                     # what does the cache hold since our last change?
            cached = cache.get(f"price:{room}")
            checks += 1
            if cached is not None and json.loads(cached)["version"] < saved[room]:
                stale.append({"room": room, "saved": saved[room], "cached": json.loads(cached)["version"]})
        saved[room] = call(conn, "POST", "/price", {"room": room, "cents": rng.randrange(500, 3001, 100)})["version"]
        changes += 1
    for t in threads:
        t.join()
    out = {"seconds": args.seconds, "readers": args.readers, "rooms": len(ROOMS), "reads": sum(reads),
           "changes": changes, "checks": checks, "staleFound": len(stale), "stale": stale}
    path = Path("/runs") / f"{args.name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")
    print(f"{args.name}: {sum(reads)} reads, {changes} changes, {checks} checks, {len(stale)} old prices found in the cache")
