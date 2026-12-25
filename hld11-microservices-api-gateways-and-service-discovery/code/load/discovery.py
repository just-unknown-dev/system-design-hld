"""HLD11: service discovery when a copy dies. Plays the bookings service: it finds the payments copies in etcd (the
list read once, then kept up to date by a watch), calls them round robin, RATE calls a second for SECONDS, and at AT
seconds tells payments-2 to
    crash   kill -9 itself: it can't leave the registry, so its key stays until its lease runs out
    stop    stop gracefully: it revokes its lease first (its key goes at once), keeps answering for DRAIN_S, then stops
No retries: a call to a dead copy is a failed call. Every call and every registry change is logged on this process's
clock, so they line up.
    python discovery.py --how crash --out /runs/discovery/round-1/crash-ttl10.json
"""
import argparse
import http.client
import json
import threading
import time
import urllib.request

import registry
from clients import PaymentsClient, Unavailable

a = argparse.ArgumentParser()
a.add_argument("--registry", default="http://etcd:2379")
a.add_argument("--how", required=True, choices=["crash", "stop"])
a.add_argument("--victim", default="payments-2")
a.add_argument("--rate", type=float, default=60)
a.add_argument("--seconds", type=float, default=20)
a.add_argument("--at", type=float, default=5)
a.add_argument("--out", required=True)
args = a.parse_args()

lock = threading.Lock()
t0 = time.time()
members = registry.members(args.registry, "payments")      # name -> address, read once
events = [[0.0, "LIST", name] for name in sorted(members)]


def on_change(kind: str, name: str, address: str | None) -> None:
    with lock:
        events.append([round(time.time() - t0, 4), kind, name])
        if kind == "DELETE":
            members.pop(name, None)
        else:
            members[name] = address


threading.Thread(target=registry.watch, args=(args.registry, "payments", on_change), daemon=True).start()
time.sleep(0.5)                                             # the watch is open before the first call

clients = {}
calls = []                                                  # [t, copy, ok, ms]
killed_at = None
gap = 1 / args.rate
start = time.time()
for i in range(int(args.rate * args.seconds)):
    wake = start + i * gap
    while (now := time.time()) < wake:
        time.sleep(min(wake - now, 0.002))
    if killed_at is None and now - start >= args.at:
        with lock:
            target = members[args.victim]
        killed_at = round(time.time() - t0, 4)
        try:
            urllib.request.urlopen(urllib.request.Request(f"{target}/admin/{args.how}", data=b"", method="POST"),
                                   timeout=2).read()
        except (OSError, http.client.HTTPException):
            pass                                            # a crash answers with nothing
    with lock:
        names = sorted(members)
    name = names[i % len(names)]
    client = clients.setdefault(name, PaymentsClient(f"http://{name}:8000", timeout=1))
    c0 = time.time()
    try:
        client.quote(1500, 2)
        ok = True
    except Unavailable:
        ok = False
    calls.append([round(c0 - t0, 4), name, ok, round((time.time() - c0) * 1000, 3)])

time.sleep(0.5)
with open(args.out, "w") as f:
    json.dump({"how": args.how, "victim": args.victim, "rate": args.rate, "seconds": args.seconds, "at": args.at,
               "killedAt": killed_at, "startedAt": round(start - t0, 4), "events": events, "calls": calls,
               "membersAtEnd": sorted(members)}, f)
failed = [c for c in calls if not c[2]]
gone = next((e[0] for e in events if e[1] == "DELETE" and e[2] == args.victim), None)
print(f"{args.how}: killed at {killed_at} s, removed at {gone} s, {len(failed)} of {len(calls)} calls failed")
