"""Our key-value store at one W / R setting: how long requests take, how many reads are stale, and (when kv-c is cut
off meanwhile) how many requests are refused.

    python quorum.py --w 1 --r 1 --name quorum/else/round-1/w1r1 --seconds 20             no partition
    python quorum.py --w 2 --r 2 --name quorum/cut/w2r2 --seconds 25 --dc2-writes         run_experiments.py cuts kv-c

Writers: one thread per key (20 keys, k00-k19), each writes its key's next number every 200 ms (100 writes a second in
all), passing the context it got back from its last write. dc1's writers go through kv-a; with --dc2-writes, keys
k10-k19 are written from dc2 through kv-c instead. Readers: 10 threads in each data center, each reads a random key
(seeded) every 100 ms (100 reads a second per data center): dc1's through kv-a or kv-b, dc2's through kv-c.
A read is STALE if it began after a newer write of that key had been acknowledged (on this one clock) and still
returned an older number. Every request: [start, ms, status, ...]. Saves /runs/<name>.json; prints READY when it starts.
"""
import argparse
import json
import random
import threading
import time

from client import KV

KEYS = [f"k{i:02d}" for i in range(20)]
WRITE_EVERY_S, READ_EVERY_S, READERS_PER_DC = 0.2, 0.1, 10


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--w", type=int, required=True)
    ap.add_argument("--r", type=int, required=True)
    ap.add_argument("--name", required=True)
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--dc2-writes", action="store_true", help="keys k10-k19 are written from dc2 (through kv-c)")
    ap.add_argument("--seed", type=int, default=17)
    args = ap.parse_args()

    acked = {k: (0, 0.0) for k in KEYS}                   # key -> (newest acknowledged number, when acknowledged)
    lock = threading.Lock()
    writes: list = []
    reads: list = []
    start_at = time.time() + 1.0
    stop = start_at + args.seconds
    print(f"READY {start_at:.6f}", flush=True)

    def writer(key: str, side: str, node: str, offset: float) -> None:
        c, seq, context = KV(node), 0, {}
        nxt = start_at + offset
        while nxt < stop:
            time.sleep(max(0.0, nxt - time.time()))
            seq += 1
            t = time.time()
            status, ans, ms = c.put(key, seq, context, args.w)
            if status == 200:
                context = ans["clock"]
                with lock:
                    if seq > acked[key][0]:
                        acked[key] = (seq, t + ms / 1000)
            writes.append([t, round(ms, 3), status, side, node, key, seq, ans.get("acked"), ans.get("failed")])
            nxt = max(nxt + WRITE_EVERY_S, time.time())   # the next write waits for this one to finish

    def reader(side: str, nodes: list[str], rng: random.Random, offset: float) -> None:
        clients = {n: KV(n) for n in nodes}
        nxt = start_at + offset
        while nxt < stop:
            time.sleep(max(0.0, nxt - time.time()))
            key, node = rng.choice(KEYS), rng.choice(nodes)
            with lock:
                newest, newest_at = acked[key]
            t = time.time()
            status, ans, ms = clients[node].get(key, args.r)
            got = None
            if status == 200:
                nums = [v["value"] for v in ans["versions"] if isinstance(v["value"], int)]
                got = max(nums) if nums else 0
            reads.append([t, round(ms, 3), status, side, node, key, got, newest, round(newest_at, 6),
                          len(ans.get("versions", [])), ans.get("replied"), ans.get("failed")])
            nxt = max(nxt + READ_EVERY_S, time.time())

    rng = random.Random(args.seed)
    threads = []
    for i, key in enumerate(KEYS):
        side, node = ("dc2", "kv-c") if args.dc2_writes and i >= 10 else ("dc1", "kv-a")
        threads.append(threading.Thread(target=writer, args=(key, side, node, i * WRITE_EVERY_S / len(KEYS))))
    for j in range(READERS_PER_DC):
        threads.append(threading.Thread(target=reader, args=("dc1", ["kv-a", "kv-b"], random.Random(rng.random()),
                                                             j * READ_EVERY_S / READERS_PER_DC)))
        threads.append(threading.Thread(target=reader, args=("dc2", ["kv-c"], random.Random(rng.random()),
                                                             j * READ_EVERY_S / READERS_PER_DC)))
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    with open(f"/runs/{args.name}.json", "w", encoding="utf-8") as f:
        json.dump({"w": args.w, "r": args.r, "n": 3, "seconds": args.seconds, "startAt": start_at,
                   "dc2Writes": args.dc2_writes, "writeEveryS": WRITE_EVERY_S, "readEveryS": READ_EVERY_S,
                   "readersPerDc": READERS_PER_DC, "keys": KEYS, "writes": writes, "reads": reads}, f)
    print(f"DONE {len(writes)} writes, {len(reads)} reads", flush=True)


if __name__ == "__main__":
    main()
