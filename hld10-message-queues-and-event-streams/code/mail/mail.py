"""HLD10: a stand-in for an email provider's API: slow, and sometimes failing, on purpose.

    POST /send  {"to": "ana@example.com", "subject": "...", "booking_id": 17}   send one email
                header Idempotency-Key (optional): a key it has seen before is answered, not sent again
    GET  /inbox                    its log, oldest first: every email delivered, every repeat ignored ("replayed"),
                                   every 503 ("failed") and every 400 ("rejected")
    POST /reset                    empty the inbox (between runs)
    POST /outage {"seconds": 20}   the provider is down for that long: every send gets 503 at once ("down")
    GET  /health

Its settings (the stand-in's, not any real provider's measurements):
    each send takes a random time: lognormal, median MEDIAN_MS (200 ms), spread SIGMA (0.7): about 1 send in 100
      takes over a second (the long tail)
    1 send in FAIL_EVERY (50) fails with 503 "try again later" (after its wait), and nothing is sent
    an address without "@" gets 400: that one will never work
    every draw comes from one random generator seeded with SEED, so the same settings give the same distribution

The inbox is a file on a volume (/data/inbox.jsonl), so it survives the service being stopped and started again;
the idempotency keys are read back from it at start.
"""
import json
import math
import os
import random
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MEDIAN_MS = float(os.environ.get("MEDIAN_MS", "200"))
SIGMA = float(os.environ.get("SIGMA", "0.7"))
FAIL_EVERY = int(os.environ.get("FAIL_EVERY", "50"))
SEED = int(os.environ.get("SEED", "10"))
INBOX = os.environ.get("INBOX", "/data/inbox.jsonl")

rng = random.Random(SEED)
lock = threading.Lock()
sent: dict[str, int] = {}          # idempotency key -> the id of the email it already sent
next_id = 1
down_until = 0.0                   # an outage (POST /outage) lasts until this time


def draw() -> tuple[float, bool]:
    """How long this send takes (seconds), and whether it fails: one seeded draw for each."""
    with lock:
        wait = MEDIAN_MS / 1000 * math.exp(rng.gauss(0, SIGMA))   # lognormal around the median
        fails = rng.random() < 1 / FAIL_EVERY
    return wait, fails


def write(entry: dict) -> None:
    with lock, open(INBOX, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")    # one line per email, written before the answer goes back


def load_keys() -> None:
    global next_id
    if not os.path.exists(INBOX):
        return
    with open(INBOX, encoding="utf-8") as f:
        for line in f:
            e = json.loads(line)
            if e["what"] == "delivered":
                next_id = max(next_id, e["id"] + 1)
                if e.get("key"):
                    sent[e["key"]] = e["id"]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def reply(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        if self.path == "/health":
            return self.reply(200, {"ok": True})
        if self.path == "/inbox":
            with lock:
                lines = open(INBOX, encoding="utf-8").read().splitlines() if os.path.exists(INBOX) else []
            return self.reply(200, {"inbox": [json.loads(l) for l in lines]})
        self.reply(404, {"error": "not found"})

    def do_POST(self) -> None:
        global next_id, down_until
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
        if self.path == "/reset":
            with lock:
                open(INBOX, "w").close()
                sent.clear()
                next_id = 1
                down_until = 0.0
            return self.reply(200, {"ok": True})
        if self.path == "/outage":
            start = time.time()
            down_until = start + float(body["seconds"])
            return self.reply(200, {"downFrom": start, "downUntil": down_until})
        if self.path != "/send":
            return self.reply(404, {"error": "not found"})
        t0 = time.time()
        key = self.headers.get("Idempotency-Key")
        sender = self.headers.get("X-Sender", "")
        if t0 < down_until:                   # the provider is down: refused at once, nothing sent
            write({"t0": round(t0, 4), "t": round(time.time(), 4), "booking": body.get("booking_id"),
                   "sender": sender, "key": key, "bookedAt": body.get("booked_at"), "what": "down"})
            return self.reply(503, {"error": "service unavailable"})
        wait, fails = draw()
        time.sleep(wait)
        entry = {"t0": round(t0, 4), "t": round(time.time(), 4), "booking": body.get("booking_id"), "sender": sender,
                 "key": key, "bookedAt": body.get("booked_at")}
        if "@" not in body.get("to", ""):
            write({**entry, "what": "rejected"})
            return self.reply(400, {"error": f"invalid address: {body.get('to')!r}"})
        if fails:
            write({**entry, "what": "failed"})
            return self.reply(503, {"error": "try again later"})
        with lock:
            first = sent.get(key) if key else None
            if first is None:
                email_id = next_id
                next_id += 1
                if key:
                    sent[key] = email_id
        if first is not None:                 # seen this key: answer as before, send nothing
            write({**entry, "what": "replayed", "id": first})
            return self.reply(200, {"id": first, "replayed": True})
        write({**entry, "what": "delivered", "id": email_id})
        self.reply(200, {"id": email_id})

    def log_message(self, *args) -> None:
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 512


if __name__ == "__main__":
    os.makedirs(os.path.dirname(INBOX), exist_ok=True)
    load_keys()
    print(f"mail: median {MEDIAN_MS} ms, sigma {SIGMA}, 1 in {FAIL_EVERY} fails, seed {SEED}", flush=True)
    Server(("", 8025), Handler).serve_forever()
