"""HLD11 smoke-test helper: GET a gateway path every GAP s for SECONDS, print one line per request (t, status, ms)."""
import json
import sys
import time
import urllib.error
import urllib.request

base, path, seconds, gap = sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4])
r = urllib.request.Request(f"{base}/api/login", data=json.dumps({"user": "probe"}).encode(),
                           headers={"Content-Type": "application/json"})
token = json.loads(urllib.request.urlopen(r).read())["token"]
t0 = time.time()
while time.time() - t0 < seconds:
    s = time.time()
    try:
        status = urllib.request.urlopen(urllib.request.Request(base + path, headers={"Authorization": f"Bearer {token}"}),
                                        timeout=3).status
    except urllib.error.HTTPError as e:
        status = e.code
    except OSError as e:
        status = type(e).__name__
    print(f"{s:.3f} {status} {(time.time() - s) * 1000:.1f}", flush=True)
    time.sleep(max(0, gap - (time.time() - s)))
