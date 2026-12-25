"""The deposits service: a stand-in for the payments team's service, with its own database (Postgres B).

    POST /deposits  {"booking_id": 42, "amount_cents": 5000, "key": "deposit/42", "caller": "saga"}
        201 {"status": "taken"}  or  402 {"status": "declined"}  (about 1 card in 10, fixed by seed: common.declined)
    GET  /health

It's idempotent by key (episode five's idempotency key): the same key again gets the first answer back, and no second
deposit. That's what lets a saga retry this step after a crash. No real money and no card network: a deposit is a row.
"""
import json
import queue
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg

from common import DEPOSITS_DB, declined


class Pool:
    def __init__(self, size: int = 8) -> None:
        self._free: queue.Queue[psycopg.Connection] = queue.Queue()
        for _ in range(size):
            self._free.put(psycopg.connect(DEPOSITS_DB, autocommit=True))

    @contextmanager
    def conn(self):
        c = self._free.get()
        try:
            yield c
        finally:
            self._free.put(c)


def take_deposit(db: psycopg.Connection, booking_id: int, cents: int, key: str, caller: str) -> str:
    """Take the deposit once per key: a repeat of the same key gets the stored answer, not a second deposit."""
    status = "declined" if declined(booking_id) else "taken"
    with db.transaction():
        row = db.execute(
            "INSERT INTO deposits (booking_id, amount_cents, status, idem_key, taken_by) VALUES (%s, %s, %s, %s, %s)"
            " ON CONFLICT (idem_key) DO NOTHING RETURNING status",
            (booking_id, cents, status, key, caller)).fetchone()
        if row is None:  # this key came before: answer exactly as we did then
            row = db.execute("SELECT status FROM deposits WHERE idem_key = %s", (key,)).fetchone()
    return row[0]


POOL: Pool


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"   # keep-alive: a caller can reuse its connection
    disable_nagle_algorithm = True  # send the reply at once (else its body waits ~40 ms for the caller's delayed ACK)

    def reply(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        self.reply(200, {"ok": True})

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with POOL.conn() as db:
            status = take_deposit(db, body["booking_id"], body["amount_cents"], body["key"], body.get("caller", "?"))
        self.reply(201 if status == "taken" else 402, {"status": status})

    def log_message(self, *args) -> None:  # quiet
        pass


if __name__ == "__main__":
    POOL = Pool()
    ThreadingHTTPServer.daemon_threads = True
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
