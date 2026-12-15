"""HLD04: one page that needs three dependencies, a, b and c.

GET /page?deps=a,b,c          calls them one after another: the page works only if every one answers
GET /page?deps=a,b,c&spare=1  each dependency has a spare copy (dep-a2 ...): when one fails, ask the spare
"""
import http.client
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

local = threading.local()  # each thread keeps its own open connection to each dependency


def works(host: str) -> bool:
    """Ask one dependency; True if it answered 200."""
    conns = local.__dict__.setdefault("conns", {})
    try:
        conn = conns.get(host) or http.client.HTTPConnection(host, 8000, timeout=2)
        conns[host] = conn
        conn.request("GET", "/")
        res = conn.getresponse()
        res.read()
        return res.status == 200
    except OSError:
        conns.pop(host, None)
        return False


def page(deps: list[str], spare: bool) -> bool:
    for d in deps:
        if not (works(f"dep-{d}") or (spare and works(f"dep-{d}2"))):
            return False
    return True


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def do_GET(self) -> None:
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path != "/page":
            return self.reply(404, {"error": "not found"})
        ok = page(q.get("deps", "a,b,c").split(","), q.get("spare") == "1")
        self.reply(200 if ok else 503, {"ok": ok})

    def reply(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args) -> None:
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


if __name__ == "__main__":
    print("front: /page on :8000", flush=True)
    Server(("", 8000), Handler).serve_forever()
