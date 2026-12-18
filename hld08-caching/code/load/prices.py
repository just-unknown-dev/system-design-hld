"""HLD08's change request, "prices must update within one second".

Readers keep reading the 20 paid rooms' prices through the service (RATE a second in all, at random moments, a room
picked at random), while an admin changes one room's price every EVERY seconds. Every read and every change is timed
on this one clock, so afterwards we can see, for each change, how long after the admin's "saved" readers still got
the old price.
    python prices.py --name prices/ttl-60 [--seconds 60 --rate 400 --readers 16 --every 0.5 --seed 8]
writes /runs/<name>-reads.csv (start_s, room, version, ms) and /runs/<name>-updates.csv (room, version, sent_s, saved_s).
"""
import argparse
import csv
import http.client
import json
import random
import threading
import time
from pathlib import Path

ROOMS = [f"room-{n:03d}" for n in range(1, 21)]


def connect() -> http.client.HTTPConnection:
    return http.client.HTTPConnection("app", 8000, timeout=30)  # kept open: one connection per reader


def call(conn, method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body else None
    conn.request(method, path, body=data, headers={"Content-Type": "application/json"} if data else {})
    res = conn.getresponse()
    out = json.loads(res.read())
    if res.status != 200:
        raise RuntimeError(f"{method} {path}: {res.status} {out}")
    return out


def reader(n: int, rate: float, t0: float, end: float, seed: int, out: list) -> None:
    rng = random.Random(seed * 1000 + n)
    conn = connect()
    at = time.time()
    while True:
        at += rng.expovariate(rate)            # the next read, at a random moment
        if at >= end:
            return
        time.sleep(max(0.0, at - time.time()))
        room = rng.choice(ROOMS)
        start = time.time()
        version = call(conn, "GET", f"/price?room={room}")["version"]
        out.append((round(start - t0, 4), room, version, round((time.time() - start) * 1000, 3)))


def admin(every: float, t0: float, end: float, seed: int, out: list) -> None:
    rng = random.Random(seed)
    conn = connect()
    at = time.time() + every
    while at < end:
        time.sleep(max(0.0, at - time.time()))
        room, cents = rng.choice(ROOMS), rng.randrange(500, 3001, 100)
        sent = time.time()
        version = call(conn, "POST", "/price", {"room": room, "cents": cents})["version"]
        out.append((room, version, round(sent - t0, 4), round(time.time() - t0, 4)))  # saved = the admin saw "saved"
        at += every


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--name", required=True)
    a.add_argument("--seconds", type=float, default=60)
    a.add_argument("--rate", type=float, default=400)       # reads a second, all readers together
    a.add_argument("--readers", type=int, default=16)
    a.add_argument("--every", type=float, default=0.5)      # seconds between two price changes
    a.add_argument("--seed", type=int, default=8)
    args = a.parse_args()
    reads, updates = [], []
    t0 = time.time()
    end = t0 + args.seconds
    threads = [threading.Thread(target=reader, args=(n, args.rate / args.readers, t0, end, args.seed, reads))
               for n in range(args.readers)]
    threads.append(threading.Thread(target=admin, args=(args.every, t0, end, args.seed, updates)))
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    base = Path("/runs") / args.name
    base.parent.mkdir(parents=True, exist_ok=True)
    with open(f"{base}-reads.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["start_s", "room", "version", "ms"])
        w.writerows(sorted(reads))
    with open(f"{base}-updates.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["room", "version", "sent_s", "saved_s"])
        w.writerows(updates)
    print(f"{args.name}: {len(reads)} reads ({len(reads) / args.seconds:.1f} a second), {len(updates)} price changes")
