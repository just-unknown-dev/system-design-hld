"""Service discovery with etcd, through its v3 JSON API (standard library only).

A copy that starts registers itself: it asks etcd for a lease (a time to live, TTL, in seconds), stores its address
under /services/<service>/<name> attached to that lease, and keeps the lease alive with a keepalive every TTL / 3
seconds. If the copy stops sending keepalives (it crashed, froze, or lost the network), the lease expires and etcd
deletes its key by itself. A copy that stops gracefully revokes its lease first: its key is deleted at once.
Callers read the list once and then watch it, so they always know the live copies.
"""
import base64
import http.client
import json
import threading
from urllib.parse import urlsplit


def b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


def unb64(s: str) -> str:
    return base64.b64decode(s).decode()


def prefix_end(prefix: str) -> str:
    """etcd ranges are [key, range_end): every key that starts with prefix."""
    return prefix[:-1] + chr(ord(prefix[-1]) + 1)


def post(base: str, path: str, body: dict, timeout: float = 5) -> dict:
    url = urlsplit(base)
    c = http.client.HTTPConnection(url.hostname, url.port or 2379, timeout=timeout)
    try:
        c.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
        r = c.getresponse()
        text = r.read().decode()
    finally:
        c.close()
    return json.JSONDecoder().raw_decode(text.strip())[0] if text.strip() else {}


class Registration:
    def __init__(self, base: str, service: str, name: str, address: str, ttl: int):
        self.base, self.key, self.address, self.ttl = base, f"/services/{service}/{name}", address, ttl
        self.lease = None
        self.stopped = threading.Event()

    def join(self) -> None:
        self.lease = post(self.base, "/v3/lease/grant", {"TTL": self.ttl})["ID"]
        post(self.base, "/v3/kv/put", {"key": b64(self.key), "value": b64(self.address), "lease": self.lease})
        threading.Thread(target=self.keep_alive, daemon=True).start()

    def keep_alive(self) -> None:
        while not self.stopped.wait(self.ttl / 3):
            try:
                answer = post(self.base, "/v3/lease/keepalive", {"ID": self.lease}, timeout=self.ttl / 3)
                if int(answer.get("result", {}).get("TTL", 0)) <= 0:   # our lease had expired: join again
                    self.join()
                    return
            except (OSError, ValueError):
                pass   # etcd unreachable: try again next time (the lease runs out if this goes on)

    def leave(self) -> None:
        self.stopped.set()
        post(self.base, "/v3/lease/revoke", {"ID": self.lease})


def members(base: str, service: str) -> dict[str, str]:
    """The copies registered now: name -> address."""
    prefix = f"/services/{service}/"
    out = post(base, "/v3/kv/range", {"key": b64(prefix), "range_end": b64(prefix_end(prefix))})
    return {unb64(kv["key"])[len(prefix):]: unb64(kv["value"]) for kv in out.get("kvs", [])}


def watch(base: str, service: str, on_change) -> None:
    """Calls on_change(kind, name, address) for every change from now on ("PUT" or "DELETE"). Never returns."""
    prefix = f"/services/{service}/"
    url = urlsplit(base)
    c = http.client.HTTPConnection(url.hostname, url.port or 2379)
    c.request("POST", "/v3/watch", json.dumps({"create_request": {"key": b64(prefix),
                                                                  "range_end": b64(prefix_end(prefix))}}),
              {"Content-Type": "application/json"})
    r = c.getresponse()
    buf, decoder = "", json.JSONDecoder()
    while chunk := r.read1(65536):
        buf += chunk.decode()
        while (buf := buf.lstrip()):
            try:
                msg, end = decoder.raw_decode(buf)
            except json.JSONDecodeError:
                break   # half a message: read more
            buf = buf[end:]
            for ev in msg.get("result", {}).get("events", []):
                kv = ev["kv"]
                on_change(ev.get("type", "PUT"), unb64(kv["key"])[len(prefix):],
                          unb64(kv["value"]) if kv.get("value") else None)
