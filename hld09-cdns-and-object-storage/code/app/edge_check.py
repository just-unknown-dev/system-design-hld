"""HLD09: what a CDN edge does when a photo changes. One photo under a fixed name, with a 10-second TTL
(Cache-Control: max-age=10, set when it's uploaded), asked for at edge-a step by step:
  a miss, a hit; the user replaces the photo under the same name (the edge keeps serving the old one until its TTL
  runs out); meanwhile ?v=2 (a new cache entry) and a key that ignores the query string (the old one again); once the
  TTL is out, the edge asks the origin "changed?" and gets the new photo; a TTL later it asks again: unchanged, 304;
  and a new photo under a new name (shown at once).
Each step: the edge's X-Cache-Status, which picture came back, the time; and every trip to the origin (far.py).
Prints JSON."""
import hashlib
import json
import time
import urllib.request

import pngs
import store

EDGE, FAR = "http://edge-a", "http://far:8080"
TTL = 10
NAME = "demo/7.png"                     # the naive way: the photo's name stays the same when it changes
OLD, NEW, NEWER = pngs.photo(7, 1), pngs.photo(7, 2), pngs.photo(7, 3)
PICTURE = {hashlib.sha256(OLD).hexdigest(): "old", hashlib.sha256(NEW).hexdigest(): "new",
           hashlib.sha256(NEWER).hexdigest(): "newer"}
t0 = time.time()
steps = []


def get(path: str, step: str) -> dict:
    start = time.perf_counter()
    with urllib.request.urlopen(EDGE + path, timeout=30) as r:
        body = r.read()
        row = {"step": step, "path": path, "t": round(time.time() - t0, 2), "status": r.status,
               "cache": r.headers.get("X-Cache-Status"), "picture": PICTURE.get(hashlib.sha256(body).hexdigest(), "?"),
               "ms": round((time.perf_counter() - start) * 1000, 2)}
    steps.append(row)
    return row


def trips() -> list[dict]:
    return json.loads(urllib.request.urlopen(f"{FAR}/__trips").read())


if __name__ == "__main__":
    store.put(NAME, OLD, "image/png", cache_control=f"max-age={TTL}")
    urllib.request.urlopen(f"{FAR}/__trips?reset=1").read()
    t0 = time.time()
    get(f"/photos/{NAME}", "first request")
    get(f"/photos/{NAME}", "second request")
    get(f"/noquery/photos/{NAME}", "first request, key without the query string")
    store.put(NAME, NEW, "image/png", cache_control=f"max-age={TTL}")     # the user replaces their photo
    uploaded = time.time() - t0
    get(f"/photos/{NAME}", "right after the new photo")
    get(f"/photos/{NAME}?v=2", "with ?v=2")
    get(f"/noquery/photos/{NAME}?v=2", "with ?v=2, key without the query string")
    while True:                                                            # how long does the old photo stay?
        row = get(f"/photos/{NAME}", "waiting")
        if row["picture"] == "new":
            break
        time.sleep(0.25)
    row["step"] = "first new photo"
    stale_s = round(row["t"] - uploaded, 2)
    switched = row["t"]
    get(f"/photos/{NAME}", "after the switch")
    time.sleep(max(0.0, switched + TTL + 1 - (time.time() - t0)))
    get(f"/photos/{NAME}", "a TTL later, unchanged")
    get(f"/photos/{NAME}", "after the revalidation")
    versioned = f"demo/7-{hashlib.sha256(NEWER).hexdigest()[:16]}.png"     # the usual way: a new photo, a new name
    store.put(versioned, NEWER, "image/png")
    renamed = time.time() - t0
    row = get(f"/photos/{versioned}", "a new photo under a new name")
    print(json.dumps({"ttlSeconds": TTL, "uploadedAt": round(uploaded, 2), "staleSeconds": stale_s,
                      "renamedAt": round(renamed, 2), "newNameSeconds": round(row["t"] - renamed, 2),
                      "steps": steps, "trips": [{**t, "t": round(t["t"] - t0, 2)} for t in trips()]}, indent=1))
