"""HLD06: real requests to the running service, printed the way `curl -i` shows them (status line, headers, body).
    python show_responses.py redirect      a short link, answered with the app's REDIRECT (301, 302 or 307)
    python show_responses.py change        the change request: aliases (201, 409, 400) and expiry (302, then 410)
"""
import http.client
import json
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from urllib.parse import urlparse

APP = urlparse(os.environ.get("SHORT_URL", "http://app:8000"))


def call(method: str, path: str, body: dict | None = None, show: bool = False) -> tuple[int, dict, dict | None]:
    """One request, redirects not followed: (status, headers, JSON body or None). With show=True, print it all."""
    c = http.client.HTTPConnection(APP.hostname, APP.port, timeout=10)
    data = json.dumps(body).encode() if body is not None else None
    c.request(method, path, body=data, headers={"Content-Type": "application/json"} if data else {})
    r = c.getresponse()
    raw = r.read()
    c.close()
    if show:
        print(f"$ {method} {path}" + (f"  {json.dumps(body)}" if body is not None else ""))
        print(f"HTTP/1.1 {r.status} {r.reason}")
        for k, v in r.getheaders():
            print(f"{k}: {v}")
        print()
        if raw:
            print(raw.decode())
        print()
    parsed = json.loads(raw) if raw and r.getheader("Content-Type") == "application/json" else None
    return r.status, dict(r.getheaders()), parsed


def redirect() -> None:
    _, _, body = call("POST", "/links", {"url": "https://www.example.com/news/2026/12/winter-sale"}, show=True)
    call("GET", f"/{body['code']}", show=True)


def change() -> None:
    long_url = "https://www.example.com/shop/summer-collection?utm_source=newsletter"
    call("POST", "/links", {"url": long_url, "alias": "summer-sale"}, show=True)
    call("GET", "/summer-sale", show=True)
    call("POST", "/links", {"url": "https://www.example.com/another-page", "alias": "summer-sale"}, show=True)
    call("POST", "/links", {"url": long_url, "alias": "admin"}, show=True)
    call("POST", "/links", {"url": long_url, "alias": "no spaces!"}, show=True)
    expires = (datetime.now(UTC) + timedelta(seconds=2)).isoformat(timespec="seconds")
    _, _, body = call("POST", "/links", {"url": "https://www.example.com/flash-deal", "expires_at": expires}, show=True)
    call("GET", f"/{body['code']}", show=True)
    time.sleep(max(0.0, (datetime.fromisoformat(expires) - datetime.now(UTC)).total_seconds()) + 0.2)
    print(f"# {datetime.now(UTC).isoformat(timespec='seconds')}: after it expired")
    call("GET", f"/{body['code']}", show=True)
    call("GET", "/zzzzzzz", show=True)


def get(*paths: str) -> None:
    for path in paths:
        call("GET", path, show=True)


if __name__ == "__main__":
    {"redirect": redirect, "change": change, "get": get}[sys.argv[1]](*sys.argv[2:])
