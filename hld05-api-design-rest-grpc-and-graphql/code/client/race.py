"""HLD05: a retry that arrives while the first try is still running.

For each of N meetings, two copies of the same order (same Idempotency-Key, same body) are sent at the same moment,
straight to the API (no flaky network): like a client that timed out and retried while the server was still working.
Each copy that gets "409 request in progress" waits for its Retry-After and asks again. Then the database counts
the orders per meeting: it should be exactly one each. 10 pairs run at a time.
    python race.py --pairs 500 --round 1
"""
import argparse
import json
import random
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from common import NoAnswer, call, db, now, save

ap = argparse.ArgumentParser()
ap.add_argument("--pairs", type=int, default=500)
ap.add_argument("--round", type=int, default=1)
args = ap.parse_args()

with db() as d:
    since = d.execute("SELECT coalesce(max(id), 0) FROM orders").fetchone()[0]
    meetings = [r[0] for r in d.execute("SELECT id FROM bookings ORDER BY id DESC LIMIT %s", (args.pairs,))]
rng = random.Random(f"race-{args.round}")
keys = [f'"{uuid.UUID(int=rng.getrandbits(128), version=4)}"' for _ in meetings]


def one_copy(meeting: int, key: str, start: threading.Barrier) -> dict:
    start.wait()  # both copies leave together
    seen = []
    while True:
        try:
            status, h, raw = call("POST", f"/v1/bookings/{meeting}/orders", {"item": "coffee for 8", "amount_cents": 2400},
                                  {"Idempotency-Key": key})
        except NoAnswer:
            seen.append("no answer")
            continue
        if status == 409:
            seen.append("409 in progress")
            time.sleep(int(h.get("retry-after", "1")))
            continue
        seen.append(f"{status} replayed" if h.get("idempotent-replayed") == "true" else f"{status}")
        return {"seen": seen, "id": json.loads(raw).get("id")}


def pair(i: int) -> dict:
    start = threading.Barrier(2)
    with ThreadPoolExecutor(2) as ex:
        a, b = ex.map(lambda _: one_copy(meetings[i], keys[i], start), range(2))
    return {"meeting": meetings[i], "a": a, "b": b, "sameOrder": a["id"] == b["id"]}


t0 = time.time()
with ThreadPoolExecutor(10) as ex:
    pairs = list(ex.map(pair, range(args.pairs)))
seconds = round(time.time() - t0, 1)
with db() as d:
    per = dict(d.execute("SELECT booking_id, count(*) FROM orders WHERE id > %s GROUP BY booking_id", (since,)).fetchall())
answers = [s for p in pairs for c in (p["a"], p["b"]) for s in c["seen"]]
out = {
    "when": now(), "round": args.round, "pairs": args.pairs, "requests": len(answers), "seconds": seconds,
    "ordersMade": sum(per.values()),
    "duplicates": sum(n - 1 for n in per.values() if n > 1),
    "meetingsWithOneOrder": sum(1 for p in pairs if per.get(p["meeting"]) == 1),
    "sameOrderBothCopies": sum(p["sameOrder"] for p in pairs),
    "answers": {k: answers.count(k) for k in sorted(set(answers))},
    "pairsThatSaw409": sum(1 for p in pairs if "409 in progress" in p["a"]["seen"] + p["b"]["seen"]),
}
save(f"race/round-{args.round}.json", out)
print(json.dumps(out), flush=True)
