"""HLD11: what one call costs. Plays the bookings service calling payments.quote() (plain arithmetic, no database:
the cheapest call in the app, so what we time is the trip, not the work), CALLS times at RATE calls a second:
    inproc        a function call in the same process (the monolith)
    direct        HTTP to the payments container (one hop; a kept-alive connection)
    gateway       HTTP through the gateway to payments (two hops; the gateway's measuring port, no checks)
    gateway-auth  through the gateway's front door: its auth check (a subrequest to the auth service), the limit,
                  then payments (each call with one of 100 people's tokens)
Every call is timed with time.perf_counter_ns() around the call itself; WARMUP calls first, not kept.
    python hops.py --mode direct --out /runs/hops/round-1/direct.json
"""
import argparse
import json
import time
import urllib.request

import payments
from clients import PaymentsClient

a = argparse.ArgumentParser()
a.add_argument("--mode", required=True, choices=["inproc", "direct", "gateway", "gateway-auth"])
a.add_argument("--calls", type=int, default=2000)
a.add_argument("--rate", type=float, default=200)
a.add_argument("--warmup", type=int, default=200)
a.add_argument("--out", required=True)
args = a.parse_args()

PRICE, HOURS = 1500, 2
if args.mode == "inproc":
    call = lambda i: payments.quote(PRICE, HOURS)
else:
    if args.mode == "direct":
        client, tokens = PaymentsClient("http://payments:8000"), None
    elif args.mode == "gateway":
        client, tokens = PaymentsClient("http://gateway:8080"), None
    else:
        client = PaymentsClient("http://gateway/api")
        tokens = []
        for n in range(1, 101):
            r = urllib.request.Request("http://gateway/api/login", data=json.dumps({"user": f"hop-{n:03d}"}).encode(),
                                       headers={"Content-Type": "application/json"})
            tokens.append(json.loads(urllib.request.urlopen(r).read())["token"])
    call = lambda i: client.quote(PRICE, HOURS, headers={"Authorization": f"Bearer {tokens[i % 100]}"} if tokens else None)

expected = payments.quote(PRICE, HOURS)
times = []
gap = 1 / args.rate
start = time.perf_counter()
for i in range(args.warmup + args.calls):
    wake = start + i * gap                      # paced: one call every 1/RATE s, never back to back
    while (now := time.perf_counter()) < wake:
        time.sleep(min(wake - now, 0.002))
    t0 = time.perf_counter_ns()
    out = call(i)
    t1 = time.perf_counter_ns()
    assert out == expected, out
    if i >= args.warmup:
        times.append(t1 - t0)

with open(args.out, "w") as f:
    json.dump({"mode": args.mode, "calls": args.calls, "rate": args.rate, "warmup": args.warmup,
               "answer": expected, "ns": times}, f)
s = sorted(times)
print(f"{args.mode}: median {s[len(s) // 2] / 1000:.1f} us, p99 {s[int(len(s) * 0.99)] / 1000:.1f} us")
