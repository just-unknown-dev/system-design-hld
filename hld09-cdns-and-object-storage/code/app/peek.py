"""HLD09: ask for a URL and show what came back (for trying things by hand).
    python peek.py http://app:8000/users/7/photo          the app's redirect, then the photo from the edge
    python peek.py http://edge-a/photos/avatars/7/<hash>.png
Prints the status, X-Cache-Status (the edge's HIT or MISS), the size and the time."""
import sys
import time
import urllib.request

for url in sys.argv[1:]:
    start = time.perf_counter()
    with urllib.request.urlopen(url, timeout=30) as r:      # follows the app's redirect to the edge
        body = r.read()
        print(f"{r.status}  {r.url}\n     X-Cache-Status: {r.headers.get('X-Cache-Status')}  {len(body):,} bytes  "
              f"{(time.perf_counter() - start) * 1000:.1f} ms")
