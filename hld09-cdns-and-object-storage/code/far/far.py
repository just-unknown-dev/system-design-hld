"""HLD09: the distance between a CDN edge and the origin, simulated.

Every request waits DELAY_MS (80 ms: a far-away origin), then goes on to the object store, and the answer comes
back unchanged. Each trip is written down (which edge asked, the path, the status, the body bytes), so the runs
can count origin hits exactly:
    GET /__trips          every trip so far, as JSON
    GET /__trips?reset=1  the same, then forget them
Standard library only.
"""
import http.client
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ORIGIN_HOST, ORIGIN_PORT = os.environ.get("ORIGIN", "store:8333").split(":")
DELAY_S = float(os.environ.get("DELAY_MS", "80")) / 1000
HOP_BY_HOP = {"connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade", "proxy-connection"}

trips: list[dict] = []
trips_lock = threading.Lock()
local = threading.local()   # one keep-alive connection to the origin per thread


def ask_origin(method: str, path: str, headers: dict) -> tuple[int, list, bytes]:
    for attempt in (1, 2):   # a kept-alive connection the origin has closed: open a new one, once
        conn = getattr(local, "conn", None) or http.client.HTTPConnection(ORIGIN_HOST, int(ORIGIN_PORT), timeout=60)
        local.conn = conn
        try:
            conn.request(method, path, headers=headers)
            resp = conn.getresponse()
            return resp.status, resp.getheaders(), resp.read()
        except (http.client.HTTPException, OSError):
            conn.close()
            local.conn = None
            if attempt == 2:
                raise


class Far(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args) -> None:
        pass

    def do_GET(self) -> None:
        if self.path.startswith("/__trips"):
            with trips_lock:
                body = json.dumps(trips).encode()
                if "reset=1" in self.path:
                    trips.clear()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.forward("GET")

    def do_HEAD(self) -> None:
        self.forward("HEAD")

    def forward(self, method: str) -> None:
        start = time.time()
        time.sleep(DELAY_S)   # the distance (simulated): the trip to a far-away origin and back
        headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP_BY_HOP}
        status, resp_headers, body = ask_origin(method, self.path, headers)
        with trips_lock:
            trips.append({"t": round(start, 3), "edge": self.headers.get("X-Edge", "-"), "method": method,
                          "path": self.path, "status": status, "bytes": len(body),
                          "ifNoneMatch": self.headers.get("If-None-Match") is not None})
        self.send_response(status)
        for k, v in resp_headers:
            if k.lower() not in HOP_BY_HOP:
                self.send_header(k, v)
        self.end_headers()
        if method != "HEAD":
            self.wfile.write(body)


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8080), Far)
    server.daemon_threads = True
    print(f"far: {DELAY_S * 1000:.0f} ms to {ORIGIN_HOST}:{ORIGIN_PORT}", flush=True)
    server.serve_forever()
