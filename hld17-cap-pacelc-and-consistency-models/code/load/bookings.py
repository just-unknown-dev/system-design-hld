"""The change request: "Keep accepting bookings when one data center is cut off."

    python bookings.py --store kv --w 1 --r 1 --name bookings/ap-1      AP: both sides keep booking
    python bookings.py --store kv --w 2 --r 2 --name bookings/quorum-1  a majority quorum: dc2 can't reach one
    python bookings.py --store etcd --name bookings/cp-1                CP: etcd, "book it if nobody has"

120 room slots (room-101@09:00 ...). People in BOTH data centers want every slot: slot i is asked for first by one side
at i × 0.25 s (dc1 for even i, dc2 for odd i) and by the other side 0.3 s later, so two requests for one slot never
overlap in time (this tests the partition, not a race). Meanwhile run_experiments.py cuts dc2 off and heals it.
A booking:
    kv    read the slot with R; if it has a value, it's taken; else write {"by": side} with W and the context read
          (dc1's people use kv-a, dc2's use kv-c). A 503 or no answer = refused.
    etcd  one transaction: create the slot only if it doesn't exist (dc1 → etcd1, dc2 → etcd3); 3 s to answer, or
          refused.
Then, 3 s after the run, every slot is read back with all replicas (kv: R = 3; etcd: linearizable): a slot with two
versions that neither saw (concurrent clocks) = a room booked twice. Saves /runs/<name>.json; prints READY first.
"""
import argparse
import json
import threading
import time

from client import KV
from etcdapi import Etcd

SLOTS = [f"room-{101 + i // 8}@{9 + i % 8:02d}:00" for i in range(120)]
EVERY_S, GAP_S, ETCD_TIMEOUT_S = 0.25, 0.3, 3.0
NODE = {"kv": {"dc1": "kv-a", "dc2": "kv-c"}, "etcd": {"dc1": "etcd1", "dc2": "etcd3"}}


def book_kv(side: str, slot: str, r: int, w: int) -> dict:
    c = KV(NODE["kv"][side])
    status, ans, ms = c.get(slot, r)
    if status != 200:
        return {"result": "refused", "ms": round(ms, 3), "why": ans.get("error"), "step": "read"}
    if any(v["value"] for v in ans["versions"]):
        return {"result": "taken", "ms": round(ms, 3)}
    status2, ans2, ms2 = c.put(slot, {"by": side}, ans["context"], w)
    total = round(ms + ms2, 3)
    if status2 != 200:
        return {"result": "refused", "ms": total, "why": ans2.get("error"), "step": "write"}
    return {"result": "booked", "ms": total, "clock": ans2["clock"]}


def book_etcd(side: str, slot: str) -> dict:
    ok, created, ms, ans = Etcd(NODE["etcd"][side], ETCD_TIMEOUT_S).create_if_absent(slot, side)
    if not ok:
        return {"result": "refused", "ms": round(ms, 3), "why": ans.get("error") or ans.get("message")}
    return {"result": "booked" if created else "taken", "ms": round(ms, 3)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--store", choices=("kv", "etcd"), required=True)
    ap.add_argument("--w", type=int, default=1)
    ap.add_argument("--r", type=int, default=1)
    ap.add_argument("--name", required=True)
    args = ap.parse_args()
    if args.store == "etcd":                               # a clean slate: no slot booked yet
        Etcd("etcd1", 5).call("/v3/kv/deleterange", {"key": "cm9vbS0=", "range_end": "cm9vbS4="})  # "room-" .. "room."

    attempts: list = []
    start_at = time.time() + 1.0
    print(f"READY {start_at:.6f}", flush=True)

    def attempt(side: str, slot: str, at: float) -> None:
        time.sleep(max(0.0, at - time.time()))
        t = time.time()
        res = book_kv(side, slot, args.r, args.w) if args.store == "kv" else book_etcd(side, slot)
        attempts.append({"t": t, "side": side, "slot": slot, **res})

    threads = []
    for i, slot in enumerate(SLOTS):
        first, second = ("dc1", "dc2") if i % 2 == 0 else ("dc2", "dc1")
        at = start_at + i * EVERY_S
        threads += [threading.Thread(target=attempt, args=(first, slot, at)),
                    threading.Thread(target=attempt, args=(second, slot, at + GAP_S))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    time.sleep(3.0)                                        # healed by now: let in-flight copies land

    final = {}
    if args.store == "kv":
        c = KV("kv-a")
        for slot in SLOTS:
            status, ans, _ = c.get(slot, 3)
            final[slot] = ans.get("versions") if status == 200 else {"error": ans.get("error")}
    else:
        c = Etcd("etcd1", 5)
        for slot in SLOTS:
            ok, value, _, _ = c.get(slot)
            final[slot] = [value] if ok and value else []
    attempts.sort(key=lambda a: a["t"])
    with open(f"/runs/{args.name}.json", "w", encoding="utf-8") as f:
        json.dump({"store": args.store, "w": args.w, "r": args.r, "startAt": start_at, "everyS": EVERY_S,
                   "gapS": GAP_S, "etcdTimeoutS": ETCD_TIMEOUT_S, "slots": SLOTS, "attempts": attempts,
                   "final": final}, f)
    counts = {}
    for a in attempts:
        counts[a["side"] + " " + a["result"]] = counts.get(a["side"] + " " + a["result"], 0) + 1
    print(f"DONE {counts}", flush=True)


if __name__ == "__main__":
    main()
