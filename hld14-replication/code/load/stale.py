"""HLD14: you save a booking, then look at your bookings. Is it there?

Each try is one new person (a browser): POST /bookings, then GET /my-bookings straight away (and, with --reads N,
N times, --gap-ms apart), sending back the cookie the write set, as a browser does. A try is "missing" when the first
read doesn't list the new booking, and "went back" when a later read doesn't list it after an earlier one did.
`users` people do this at the same time; `writers` threads make other bookings on the primary meanwhile.

    python stale.py --name stale/try --tries 1000 --users 4 --writers 2 --lane 1
"""
import argparse
import http.client
import json
import threading
import time

from common import WriteLoad, save, slot

a = argparse.ArgumentParser()
a.add_argument("--name", required=True)
a.add_argument("--tries", type=int, default=1000)
a.add_argument("--users", type=int, default=4)
a.add_argument("--reads", type=int, default=1)
a.add_argument("--gap-ms", type=float, default=0)
a.add_argument("--writers", type=int, default=0)
a.add_argument("--batch", type=int, default=100)
a.add_argument("--lane", type=int, default=1)
args = a.parse_args()

tries: list[dict] = []
lock = threading.Lock()


def user(u: int) -> None:
    web = http.client.HTTPConnection("app", 8000, timeout=30)
    for i in range(u, args.tries, args.users):
        person = f"{args.lane}-{i}"
        room, start, end = slot(args.lane, i)
        t0 = time.time()
        web.request("POST", "/bookings", json.dumps({"person": person, "room": room, "start": start, "end": end}),
                    {"Content-Type": "application/json"})
        r = web.getresponse()
        wrote = json.loads(r.read())
        cookie = r.getheader("Set-Cookie").split(";")[0]
        t1 = time.time()
        reads = []
        for n in range(args.reads):
            if n and args.gap_ms:
                time.sleep(args.gap_ms / 1000)
            t2 = time.time()
            web.request("GET", f"/my-bookings?person={person}", headers={"Cookie": cookie})
            got = json.loads(web.getresponse().read())
            reads.append({"found": wrote["id"] in got["ids"], "from": got["from"], "replayed": got["replayed"],
                          "at": round(t2 - t1, 6), "ms": round((time.time() - t2) * 1000, 3)})
        found = [r["found"] for r in reads]
        went_back = any(found[j] and not found[k] for j in range(len(found)) for k in range(j + 1, len(found)))
        with lock:
            tries.append({"try": i, "id": wrote["id"], "lsn": wrote["lsn"], "writeMs": round((t1 - t0) * 1000, 3),
                          "reads": reads, "missing": not found[0], "wentBack": went_back})


with WriteLoad(args.writers, args.batch, args.lane):
    time.sleep(2 if args.writers else 0)
    threads = [threading.Thread(target=user, args=(u,)) for u in range(args.users)]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    took = time.time() - t0

tries.sort(key=lambda t: t["try"])
missing = sum(t["missing"] for t in tries)
went_back = sum(t["wentBack"] for t in tries)
save(args.name, {"args": vars(args), "seconds": round(took, 3), "tries": tries})
print(f"{args.name}: {len(tries)} tries, first read missing {missing}, went back {went_back}, {took:.1f} s", flush=True)
