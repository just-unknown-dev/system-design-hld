"""HLD04: a dependency that works most of the time.

It answers 200, except for FAIL_PCT in every 100 requests, picked at random: those get 503.
"""
import json
import os
import random
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

FAIL = float(os.environ.get("FAIL_PCT", "1")) / 100
NAME = socket.gethostname()  # "dep-a", "dep-a2", ... (set in compose.yaml)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"   # keep connections open
    disable_nagle_algorithm = True  # send each small reply at once

    def do_GET(self) -> None:
        if random.random() < FAIL:
            return self.reply(503, {"error": "unavailable", "from": NAME})
        self.reply(200, {"ok": True, "from": NAME})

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
    print(f"{NAME}: fails {FAIL:.2%} of requests", flush=True)
    Server(("", 8000), Handler).serve_forever()
