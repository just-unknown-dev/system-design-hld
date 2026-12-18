"""HLD05: HLD01's booking service as a public API. Resources (nouns) in the path, verbs as HTTP methods, status codes
that say what happened, errors as problem details (RFC 9457), a version in the path, two kinds of pagination,
idempotency keys, a rate limit's headers, and GraphQL beside it.

    GET    /v1/rooms?limit=10                       the rooms, by name                       200
    GET    /v1/rooms/{room}                         one room                                 200, 404
    GET    /v1/rooms/{room}/bookings?from=&limit=   a room's bookings from a moment on        200, 404
    POST   /v1/rooms/{room}/bookings                book it                                  201 + Location, 400, 404, 409, 422
    GET    /v1/bookings?limit=20&offset=40          every booking, newest first (offset)      200
    GET    /v1/bookings?limit=20&cursor=…           the same, after a cursor (keyset)         200, 400
    GET    /v1/bookings/{id}                        one booking                              200, 404
    DELETE /v1/bookings/{id}                        cancel it                                204, 404
    POST   /v1/bookings/{id}/orders                 order catering for it (charged)          201 + Location, 404, 422
    GET    /v1/orders/{id}                          one order                                200, 404
    GET    /v2/bookings/{id}                        version 2: the same booking, a new shape 200, 404
    POST   /graphql                                 GraphQL (graphql_api.py)                 200
Every POST takes an optional Idempotency-Key header (idempotency.py). An API key (X-Api-Key) that starts with "free-"
may make 5 requests a minute: the 6th gets 429 Too Many Requests (HLD12 builds a real rate limiter).
"""
import base64
import gzip
import json
import re
import socket
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from psycopg.errors import ExclusionViolation, ForeignKeyViolation

import graphql_api
from db import COLUMNS, Pool, booking, room_bookings
from idempotency import Answer, fingerprint, once

pool = Pool()
PROBLEMS = "https://example.com/problems/"  # each kind of error has its own URI (a page that explains it)
FREE_PLAN = (5, 60)  # requests, seconds: the free plan's limit


def answer(status: int, body: dict | None = None, headers: dict | None = None) -> Answer:
    if body is None:  # 204 No Content
        return Answer(status, dict(headers or {}), b"")
    return Answer(status, {"Content-Type": "application/json", **(headers or {})}, json.dumps(body, separators=(",", ":")).encode())


def problem(status: int, kind: str, title: str, detail: str, headers: dict | None = None) -> Answer:
    """An error as RFC 9457 problem details: the same shape for every error, so clients handle all of them one way."""
    body = {"type": PROBLEMS + kind, "title": title, "status": status, "detail": detail}
    a = answer(status, body, headers)
    return Answer(status, {**a.headers, "Content-Type": "application/problem+json"}, a.body)


class Invalid(Exception):
    """A request we can't act on: becomes a 400 or a 422 problem."""

    def __init__(self, status: int, kind: str, title: str, detail: str) -> None:
        super().__init__(detail)
        self.answer = problem(status, kind, title, detail)


def parse_body(raw: bytes) -> dict:
    try:
        body = json.loads(raw)
    except ValueError:
        raise Invalid(400, "malformed-json", "Malformed JSON", "The request body isn't valid JSON.") from None
    if not isinstance(body, dict):
        raise Invalid(400, "malformed-json", "Malformed JSON", "The request body must be a JSON object.")
    return body


def text_field(body: dict, name: str) -> str:
    v = body.get(name)
    if not isinstance(v, str) or not v.strip():
        raise Invalid(422, "invalid-field", "Invalid field", f"'{name}' must be a non-empty string.")
    return v


def time_field(body: dict, name: str) -> datetime:
    try:
        return datetime.fromisoformat(text_field(body, name))
    except ValueError:
        raise Invalid(422, "invalid-field", "Invalid field", f"'{name}' must be a date and time, like 2027-03-01T09:00.") from None


def int_arg(q: dict, name: str, default: int, top: int) -> int:
    v = q.get(name, str(default))
    if not v.isdigit() or not 0 <= int(v) <= top:
        raise Invalid(400, "bad-parameter", "Bad parameter", f"'{name}' must be a whole number from 0 to {top}.")
    return int(v)


# ---- cursors: opaque to the client, (created_at, id) of the last row inside ----
def make_cursor(*key) -> str:
    return base64.urlsafe_b64encode(json.dumps(key).encode()).rstrip(b"=").decode()


def read_cursor(c: str) -> list:
    try:
        return json.loads(base64.urlsafe_b64decode(c + "=" * (-len(c) % 4)))
    except ValueError:
        raise Invalid(400, "bad-cursor", "Bad cursor", "This cursor wasn't made by this API.") from None


# ---- the resources ----
def list_rooms(q: dict) -> Answer:
    limit = int_arg(q, "limit", 10, 100)
    after = read_cursor(q["cursor"])[0] if "cursor" in q else ""
    with pool.conn() as db:
        rows = db.execute("SELECT name, capacity FROM rooms WHERE name > %s ORDER BY name LIMIT %s", (after, limit)).fetchall()
    rooms = [{"name": n, "capacity": c, "bookings": f"/v1/rooms/{n}/bookings"} for n, c in rows]
    return answer(200, {"rooms": rooms, "next_cursor": make_cursor(rows[-1][0]) if len(rows) == limit else None})


def get_room(room: str) -> Answer:
    with pool.conn() as db:
        row = db.execute("SELECT name, capacity FROM rooms WHERE name = %s", (room,)).fetchone()
    if row is None:
        return problem(404, "not-found", "Not found", f"There's no room '{room}'.")
    return answer(200, {"name": row[0], "capacity": row[1], "bookings": f"/v1/rooms/{row[0]}/bookings"})


def list_room_bookings(room: str, q: dict) -> Answer:
    try:
        start = datetime.fromisoformat(q.get("from", "2000-01-01T00:00"))
    except ValueError:
        raise Invalid(400, "bad-parameter", "Bad parameter", "'from' must be a date and time.") from None
    with pool.conn() as db:
        found = room_bookings(db, room, start, int_arg(q, "limit", 20, 100))
    if found is None:
        return problem(404, "not-found", "Not found", f"There's no room '{room}'.")
    return answer(200, {"bookings": found})


def book(db, room: str, body: dict) -> Answer:
    start, end, title, who = time_field(body, "start"), time_field(body, "end"), text_field(body, "title"), text_field(body, "booked_by")
    if end <= start:
        return problem(422, "invalid-time", "Invalid time", "'end' must be after 'start'.")
    try:
        with db.transaction():  # a savepoint: a refused insert doesn't spoil the rest of the transaction
            row = db.execute(f"INSERT INTO bookings AS b (room_name, during, title, booked_by) VALUES (%s, tsrange(%s, %s), %s, %s)"
                             f" RETURNING {COLUMNS}", (room, start, end, title, who)).fetchone()
    except ExclusionViolation:  # HLD01's rule: no two bookings of one room may overlap
        return problem(409, "room-taken", "Room already booked", f"{room} is already booked at that time.")
    except ForeignKeyViolation:
        return problem(404, "not-found", "Not found", f"There's no room '{room}'.")
    return answer(201, booking(row), {"Location": f"/v1/bookings/{row[0]}"})


def order(db, booking_id: int, body: dict) -> Answer:
    item, amount = text_field(body, "item"), body.get("amount_cents")
    if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
        return problem(422, "invalid-field", "Invalid field", "'amount_cents' must be a positive whole number.")
    try:
        with db.transaction():
            id_, created = db.execute("INSERT INTO orders (booking_id, item, amount_cents) VALUES (%s, %s, %s)"
                                      " RETURNING id, created_at", (booking_id, item, amount)).fetchone()
    except ForeignKeyViolation:
        return problem(404, "not-found", "Not found", f"There's no booking {booking_id}.")
    body = {"id": id_, "booking_id": booking_id, "item": item, "amount_cents": amount, "created_at": created.isoformat()}
    return answer(201, body, {"Location": f"/v1/orders/{id_}"})


def feed(q: dict) -> Answer:
    """Every booking, newest first, a page at a time: ?offset=N (skip N rows) or ?cursor=… (the rows after this one)."""
    limit = int_arg(q, "limit", 20, 100)
    with pool.conn() as db:
        if "cursor" in q:  # keyset: jump straight to the last row seen, in the index, and read the next ones
            created_at, id_ = read_cursor(q["cursor"])
            rows = db.execute(f"SELECT {COLUMNS} FROM bookings AS b WHERE (b.created_at, b.id) < (%s::timestamptz, %s)"
                              " ORDER BY b.created_at DESC, b.id DESC LIMIT %s", (created_at, id_, limit)).fetchall()
            extra = {}
        else:  # offset: read offset + limit rows from the top, throw the first `offset` away
            offset = int_arg(q, "offset", 0, 10_000_000)
            rows = db.execute(f"SELECT {COLUMNS} FROM bookings AS b"
                              " ORDER BY b.created_at DESC, b.id DESC LIMIT %s OFFSET %s", (limit, offset)).fetchall()
            extra = {"next_offset": offset + limit}
    nxt = make_cursor(rows[-1][6].isoformat(), rows[-1][0]) if rows else None
    return answer(200, {"bookings": [booking(r) for r in rows], "next_cursor": nxt, **extra})


def get_booking(id_: int, version: int) -> Answer:
    with pool.conn() as db:
        row = db.execute(f"SELECT {COLUMNS} FROM bookings AS b WHERE b.id = %s", (id_,)).fetchone()
    if row is None:
        return problem(404, "not-found", "Not found", f"There's no booking {id_}.")
    b = booking(row)
    if version == 2:  # a breaking change (renamed and regrouped fields) gets a new version; /v1 stays as it was
        b = {"id": b["id"], "room": b["room"], "title": b["title"], "time": {"start": b["start"], "end": b["end"]},
             "organizer": {"name": b["booked_by"]}, "created_at": b["created_at"]}
    return answer(200, b)


def cancel(id_: int) -> Answer:
    with pool.conn() as db:
        gone = db.execute("DELETE FROM bookings WHERE id = %s RETURNING id", (id_,)).fetchone()
    return answer(204) if gone else problem(404, "not-found", "Not found", f"There's no booking {id_}.")


def get_order(id_: int) -> Answer:
    with pool.conn() as db:
        row = db.execute("SELECT id, booking_id, item, amount_cents, created_at FROM orders WHERE id = %s", (id_,)).fetchone()
    if row is None:
        return problem(404, "not-found", "Not found", f"There's no order {id_}.")
    return answer(200, {"id": row[0], "booking_id": row[1], "item": row[2], "amount_cents": row[3], "created_at": row[4].isoformat()})


# ---- the free plan's limit: a fixed one-minute window per API key (just enough to show 429's shape) ----
windows: dict[str, list] = {}
windows_lock = threading.Lock()


def rate_limit(api_key: str | None) -> tuple[Answer | None, dict]:
    if not api_key or not api_key.startswith("free-"):
        return None, {}
    quota, seconds = FREE_PLAN
    now = time.time()
    with windows_lock:
        w = windows.setdefault(api_key, [now, 0])
        if now - w[0] >= seconds:
            w[:] = [now, 0]
        w[1] += 1
        used, reset = w[1], max(1, round(w[0] + seconds - now))
    # The IETF httpapi draft's fields: the policy (q requests per w seconds), and what's left (a) for the next w seconds
    headers = {"RateLimit-Policy": f'"free";q={quota};w={seconds}', "RateLimit": f'"free";a={max(0, quota - used)};w={reset}'}
    if used > quota:
        return problem(429, "rate-limited", "Too many requests",
                       f"The free plan allows {quota} requests a minute.", {**headers, "Retry-After": str(reset)}), headers
    return None, headers


ROUTES = [  # (method, path pattern, handler(match, query, body bytes, handler) -> Answer)
    ("GET", r"/v1/rooms", lambda m, q, raw, h: list_rooms(q)),
    ("GET", r"/v1/rooms/([^/]+)", lambda m, q, raw, h: get_room(m[1])),
    ("GET", r"/v1/rooms/([^/]+)/bookings", lambda m, q, raw, h: list_room_bookings(m[1], q)),
    ("POST", r"/v1/rooms/([^/]+)/bookings", lambda m, q, raw, h: h.idempotent(raw, lambda db: book(db, m[1], parse_body(raw)))),
    ("GET", r"/v1/bookings", lambda m, q, raw, h: feed(q)),
    ("GET", r"/v(1|2)/bookings/(\d+)", lambda m, q, raw, h: get_booking(int(m[2]), int(m[1]))),
    ("DELETE", r"/v1/bookings/(\d+)", lambda m, q, raw, h: cancel(int(m[1]))),
    ("POST", r"/v1/bookings/(\d+)/orders", lambda m, q, raw, h: h.idempotent(raw, lambda db: order(db, int(m[1]), parse_body(raw)))),
    ("GET", r"/v1/orders/(\d+)", lambda m, q, raw, h: get_order(int(m[1]))),
    ("POST", r"/graphql", lambda m, q, raw, h: graphql_request(q, raw)),
    ("GET", r"/health", lambda m, q, raw, h: answer(200, {"ok": True})),
]


def graphql_request(q: dict, raw: bytes) -> Answer:
    req = parse_body(raw)
    return answer(200, graphql_api.execute(pool, req.get("query", ""), req.get("variables"), q.get("loader") != "naive"))


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"   # keep connections open
    disable_nagle_algorithm = True  # send each small reply at once

    def idempotent(self, raw: bytes, work) -> Answer:
        """Run a POST's work once per Idempotency-Key (when the client sends one)."""
        key = self.headers.get("Idempotency-Key")  # a Structured Field string: "8e03978e-…" (quotes included)
        if key is not None and len(key) > 2 and key[0] == key[-1] == '"':
            key = key[1:-1]
        if key is None:
            with pool.conn() as db, db.transaction():
                return work(db)
        return once(pool, key, fingerprint(self.command, self.path, raw), work, problem)

    def handle_any(self) -> None:
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0") or 0))
        limited, rl_headers = rate_limit(self.headers.get("X-Api-Key"))
        try:
            if limited:
                out = limited
            else:
                allowed = [(meth, m) for meth, pat, fn in ROUTES if (m := re.fullmatch(pat, url.path))]
                hit = next(((m, fn) for meth, pat, fn in ROUTES if meth == self.command and (m := re.fullmatch(pat, url.path))), None)
                if hit:
                    out = hit[1](hit[0], q, raw, self)
                elif allowed:
                    out = problem(405, "method-not-allowed", "Method not allowed", f"{self.command} isn't allowed on {url.path}.",
                                  {"Allow": ", ".join(sorted({meth for meth, _ in allowed}))})
                else:
                    out = problem(404, "not-found", "Not found", f"There's nothing at {url.path}.")
                out = Answer(out.status, {**rl_headers, **out.headers}, out.body)
        except Invalid as e:
            out = e.answer
        self.send(out)

    def send(self, a: Answer) -> None:
        body, headers = a.body, dict(a.headers)
        if body and "gzip" in self.headers.get("Accept-Encoding", ""):  # compress when the client can read it
            body = gzip.compress(body, compresslevel=6, mtime=0)
            headers["Content-Encoding"] = "gzip"
        self.send_response(a.status)
        for k, v in headers.items():
            self.send_header(k, v)
        if a.status != 204:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = do_DELETE = do_PUT = do_PATCH = handle_any

    def log_message(self, *args) -> None:  # quiet: one line per request is too much
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


if __name__ == "__main__":
    print(f"{socket.gethostname()}: booking API on :8000 (REST /v1, /v2 and GraphQL /graphql)", flush=True)
    Server(("", 8000), Handler).serve_forever()
