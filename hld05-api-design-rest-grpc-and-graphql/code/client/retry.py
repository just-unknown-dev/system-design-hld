"""HLD05, the change request: "Clients retry when the network drops".

A client makes N actions through the flaky network (the proxy), one after another, and tries again whenever the
connection drops: up to 6 tries, waiting 10, 20, 40, 80, 160 ms in between. Two kinds of action:
    orders    POST /v1/bookings/{id}/orders   lunch for a meeting, charged to the team: N meetings, one order each
    bookings  POST /v1/rooms/{room}/bookings  N different free slots, one booking each
With --keys yes, each action gets its own Idempotency-Key (a random UUID, seeded), sent unchanged on each of its tries.
The network's fates come from --seed, so with and without keys the network drops exactly the same connections.
Then the database says what really happened: orders per meeting (2 = charged twice), and which bookings exist.
    python retry.py --kind orders --keys no --seed 1 --n 1000
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta

from common import NoAnswer, call, db, now, proxy, save

TRIES = 6

ap = argparse.ArgumentParser()
ap.add_argument("--kind", choices=["orders", "bookings"], required=True)
ap.add_argument("--keys", choices=["yes", "no"], required=True)
ap.add_argument("--seed", type=int, default=1)
ap.add_argument("--n", type=int, default=1000)
args = ap.parse_args()
keys = args.keys == "yes"

with db() as d:
    since_order = d.execute("SELECT coalesce(max(id), 0) FROM orders").fetchone()[0]
    since_booking = d.execute("SELECT coalesce(max(id), 0) FROM bookings").fetchone()[0]
    rooms = [r[0] for r in d.execute("SELECT name FROM rooms ORDER BY name")]
    meetings = [r[0] for r in d.execute("SELECT id FROM bookings ORDER BY id LIMIT %s", (args.n,))]
first_free = datetime(2027, 3 if not keys else 6, 1)  # slots nobody has booked (a different month with keys)


def action(i: int) -> tuple[str, dict]:
    if args.kind == "orders":
        return f"/v1/bookings/{meetings[i]}/orders", {"item": "lunch for 6", "amount_cents": 4800}
    start = first_free + timedelta(hours=i // len(rooms))
    return f"/v1/rooms/{rooms[i % len(rooms)]}/bookings", {
        "start": start.isoformat(), "end": (start + timedelta(hours=1)).isoformat(), "title": "Team sync", "booked_by": "retry-test"}


key_rng = random.Random(f"idempotency-keys-{args.kind}-{args.seed}")  # orders and bookings get different keys
proxy(f"/reset?seed={args.seed}")
started = time.time()
actions = []
for i in range(args.n):
    path, body = action(i)
    # one key per action, the same on each of its tries: a random UUID, sent as a Structured Field string (in quotes)
    headers = {"Idempotency-Key": f'"{uuid.UUID(int=key_rng.getrandbits(128), version=4)}"'} if keys else {}
    tries, dropped, final, replayed, in_progress, made = 0, 0, "gave up", False, 0, None
    while tries < TRIES:
        tries += 1
        try:
            status, h, raw = call("POST", path, body, headers, host=("proxy", 8080))
        except NoAnswer:  # request lost, or answer lost? The client can't tell. Wait a little and try again.
            dropped += 1
            time.sleep(0.01 * 2 ** (tries - 1))
            continue
        if status == 409 and raw and json.loads(raw).get("type", "").endswith("/request-in-progress"):
            in_progress += 1
            time.sleep(int(h.get("retry-after", "1")))
            continue
        final, replayed = status, h.get("idempotent-replayed") == "true"
        made = json.loads(raw).get("id") if status == 201 else None
        break
    actions.append({"i": i, "path": path, "tries": tries, "dropped": dropped, "final": final, "replayed": replayed,
                    "inProgress": in_progress, "id": made, **({"start": body["start"], "room": path.split("/")[3]} if args.kind == "bookings" else {})})
seconds = round(time.time() - started, 1)
network = proxy("/stats")

# What really happened, from the database
with db() as d:
    if args.kind == "orders":
        per_meeting = dict(d.execute("SELECT booking_id, count(*) FROM orders WHERE id > %s GROUP BY booking_id",
                                     (since_order,)).fetchall())
        for a in actions:
            a["orders"] = per_meeting.get(meetings[a["i"]], 0)
        total = sum(a["orders"] for a in actions)
        result = {"ordersMade": total, "extraOrders": total - args.n,
                  "chargedOnce": sum(a["orders"] == 1 for a in actions),
                  "chargedTwice": sum(a["orders"] == 2 for a in actions),
                  "chargedThreePlus": sum(a["orders"] >= 3 for a in actions),
                  "chargedMoreThanOnce": sum(a["orders"] >= 2 for a in actions),
                  "notOrdered": sum(a["orders"] == 0 for a in actions)}
    else:
        rows = d.execute("SELECT room_name, lower(during), id FROM bookings WHERE id > %s AND booked_by = 'retry-test'",
                         (since_booking,)).fetchall()
        exists = {(room, start.isoformat()): id_ for room, start, id_ in rows}
        for a in actions:
            a["booked"] = (a["room"], a["start"]) in exists
        result = {"bookingsMade": len(rows),
                  "told201": sum(a["final"] == 201 for a in actions),
                  "told409": sum(a["final"] == 409 for a in actions),
                  "false409": sum(a["final"] == 409 and a["booked"] for a in actions),  # "taken"... by itself
                  "true409": sum(a["final"] == 409 and not a["booked"] for a in actions),
                  "notBooked": sum(not a["booked"] for a in actions)}

out = {
    "when": now(), "kind": args.kind, "keys": keys, "seed": args.seed, "actions": args.n, "seconds": seconds,
    "maxTries": TRIES,
    "network": {"connections": network["n"], **network["fates"],
                "loseRequestPct": network["lose_request_pct"], "loseAnswerPct": network["lose_answer_pct"]},
    "tries": sum(a["tries"] for a in actions),
    "dropped": sum(a["dropped"] for a in actions),
    "retried": sum(a["tries"] > 1 for a in actions),
    "gaveUp": sum(a["final"] == "gave up" for a in actions),
    "replayed": sum(a["replayed"] for a in actions),
    "inProgress": sum(a["inProgress"] for a in actions),
    **result,
    "perAction": [[a["tries"], a["dropped"], a["final"], int(a["replayed"]), a.get("orders", int(a.get("booked", 0)))] for a in actions],
    "perActionFields": ["tries", "dropped", "final", "replayed", "orders" if args.kind == "orders" else "booked"],
}
save(f"retry/{args.kind}-{'keys' if keys else 'no-keys'}-seed{args.seed}.json", out)
print(json.dumps({k: v for k, v in out.items() if k not in ("perAction", "perActionFields")}), flush=True)
