"""HLD06: a URL shortener.

    POST /links  {"url": "https://…", "alias": "summer-sale", "expires_at": "2027-01-01T00:00:00Z"}  -> 201 {"code": …}
    GET  /{code}                                                                       -> 302, Location: the long URL

CACHE=redis|none       cache-aside: look in Redis first; on a miss, ask Postgres and keep the answer for an hour
CLICKS=off|sync|queue  count each click: not at all, an INSERT before answering, or a message on a Redis Stream
REDIRECT=302|301|307   which redirect to answer with
ACCESS_LOG=1           print one line per request (for trying the links in a browser)
"""
import json
import os
import queue
import re
import socket
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import psycopg
import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

CACHE = os.environ.get("CACHE", "redis")
CLICKS = os.environ.get("CLICKS", "off")
REDIRECT = int(os.environ.get("REDIRECT", "302"))
CACHE_TTL_MS = 3_600_000            # a cached link is kept for an hour at most…
ACCESS_LOG = os.environ.get("ACCESS_LOG") == "1"
SHORT_HOST = os.environ.get("SHORT_HOST", "http://localhost:18060")
NAME = socket.gethostname()

CODE = re.compile(r"[A-Za-z0-9_-]{1,30}")
ALIAS = re.compile(r"[A-Za-z0-9_-]{3,30}")    # custom aliases: letters, digits, - and _
RESERVED = {"links", "api", "admin", "health", "stats", "login", "static", "welcome", "help"}  # our own paths

# Claim one pre-generated key and create the link with it, in one statement. SKIP LOCKED: if another request is
# claiming a key, take the next one instead of waiting for it.
CLAIM = """
WITH k AS (
    DELETE FROM key_pool
    WHERE key = (SELECT key FROM key_pool LIMIT 1 FOR UPDATE SKIP LOCKED)
    RETURNING key
)
INSERT INTO links (code, long_url, expires_at) SELECT key, %s, %s FROM k RETURNING code"""


class Pool:
    """A few open connections to Postgres, shared by the request threads."""

    def __init__(self, url: str, size: int) -> None:
        self._free: queue.Queue[psycopg.Connection] = queue.Queue()
        for _ in range(size):
            self._free.put(psycopg.connect(url, autocommit=True))

    @contextmanager
    def conn(self):
        c = self._free.get()
        try:
            yield c
        finally:
            self._free.put(c)


class Stats:
    """Counts per second, printed as one JSON line a second when STATS=1 (for the failure runs)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.n = {"redirects": 0, "hits": 0, "misses": 0, "db": 0, "cache_errors": 0}

    def add(self, key: str) -> None:
        with self._lock:
            self.n[key] += 1

    def print_every_second(self) -> None:
        while True:
            time.sleep(1 - time.time() % 1)
            with self._lock:
                line, self.n = {"t": round(time.time()), "worker": os.getpid(), **self.n}, dict.fromkeys(self.n, 0)
            print(json.dumps(line), flush=True)


db: Pool          # each worker process opens its own connections (connect(), after the fork)
r: redis.Redis
stats = Stats()
cache_up = threading.Event()  # cleared while the cache is broken: redirects skip it until a background check sees it back
cache_up.set()
_breaker = threading.Lock()


def connect() -> None:
    global db, r
    db = Pool(os.environ["DATABASE_URL"], int(os.environ.get("DB_POOL", "8")))
    r = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, retry=Retry(NoBackoff(), 0),
                             socket_timeout=0.25, socket_connect_timeout=0.25)  # never wait long for an optional cache


def cache_broke() -> None:
    """The cache failed: stop using it at once, and let one background thread check every half second until it's
    back (a circuit breaker). A redirect never waits on a broken cache more than once."""
    stats.add("cache_errors")
    with _breaker:
        if not cache_up.is_set():
            return
        cache_up.clear()
    threading.Thread(target=check_cache, daemon=True).start()


def check_cache() -> None:
    while True:
        time.sleep(0.5)
        try:
            r.ping()
            cache_up.set()
            return
        except redis.RedisError:
            pass


def cache_get(code: str) -> str | None:
    """Look in the cache. If the cache is down, carry on without it."""
    if not cache_up.is_set():
        return None
    try:
        return r.get(f"link:{code}")
    except redis.RedisError:
        cache_broke()
        return None


def cache_put(code: str, long_url: str, ttl_ms: int) -> None:
    """Keep an answer in the cache. If the cache is down, skip it."""
    if not cache_up.is_set():
        return
    try:
        r.set(f"link:{code}", long_url, px=ttl_ms)
    except redis.RedisError:
        cache_broke()


def resolve(code: str) -> tuple[int, str | None]:
    """Where a short code goes: (302, long URL), (404, None) unknown, or (410, None) expired. Cache-aside."""
    if CACHE == "redis":
        long_url = cache_get(code)
        if long_url is not None:
            stats.add("hits")
            return REDIRECT, long_url
        stats.add("misses")
    stats.add("db")
    with db.conn() as c:
        row = c.execute("SELECT long_url, expires_at FROM links WHERE code = %s", (code,)).fetchone()
    if row is None:
        return 404, None
    long_url, expires_at = row
    now = datetime.now(UTC)
    if expires_at is not None and expires_at <= now:
        return 410, None
    if CACHE == "redis":
        ttl_ms = CACHE_TTL_MS  # …and never longer than the link itself lives
        if expires_at is not None:
            ttl_ms = min(ttl_ms, int((expires_at - now).total_seconds() * 1000))
        if ttl_ms > 0:
            cache_put(code, long_url, ttl_ms)
    return REDIRECT, long_url


def record_click(code: str) -> None:
    """Count a click: an INSERT before we answer (sync), or a message for the click writer (queue)."""
    if CLICKS == "queue":
        try:
            r.xadd("clicks", {"code": code, "at_us": time.time_ns() // 1000})
            return
        except redis.RedisError:
            pass  # the queue is down: fall back to writing the click ourselves
    with db.conn() as c:
        c.execute("INSERT INTO clicks (event_id, code, clicked_at) VALUES (%s, %s, now())", (uuid.uuid4().hex, code))


def create(body: dict) -> tuple[int, dict]:
    """POST /links. A generated code from the key pool, or the person's own alias (the change request)."""
    long_url = body.get("url", "")
    u = urlparse(long_url)
    if u.scheme not in ("http", "https") or not u.netloc or len(long_url) > 2048:
        return 400, {"error": "url must be an http(s) URL, at most 2,048 characters"}
    expires_at = None
    if body.get("expires_at"):
        try:
            expires_at = datetime.fromisoformat(body["expires_at"])
        except (TypeError, ValueError):
            expires_at = None
        if expires_at is None or expires_at.tzinfo is None:
            return 400, {"error": "expires_at: an ISO 8601 time with a time zone"}
        if expires_at <= datetime.now(UTC):
            return 400, {"error": "expires_at is in the past"}
    alias = body.get("alias")
    with db.conn() as c:
        if alias is None:
            row = c.execute(CLAIM, (long_url, expires_at)).fetchone()
            if row is None:
                return 503, {"error": "out of keys"}
        else:
            if not ALIAS.fullmatch(alias):
                return 400, {"error": "alias: 3 to 30 letters, digits, - or _"}
            if alias.lower() in RESERVED:
                return 400, {"error": f"alias '{alias}' is reserved"}
            with c.transaction():
                c.execute("DELETE FROM key_pool WHERE key = %s", (alias,))  # never hand it out later as well
                row = c.execute("INSERT INTO links (code, long_url, expires_at, custom) VALUES (%s, %s, %s, true) "
                                "ON CONFLICT (code) DO NOTHING RETURNING code", (alias, long_url, expires_at)).fetchone()
            if row is None:
                return 409, {"error": f"alias '{alias}' is taken"}
    code = row[0]
    return 201, {"code": code, "short_url": f"{SHORT_HOST}/{code}", "url": long_url,
                 "expires_at": expires_at.isoformat() if expires_at else None}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"   # keep connections open
    disable_nagle_algorithm = True  # send each small reply at once

    def send(self, status: int, body: bytes = b"", headers: dict | None = None) -> None:
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def json(self, status: int, body: dict) -> None:
        self.send(status, json.dumps(body).encode(), {"Content-Type": "application/json"})

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path == "/health":
            return self.json(200, {"ok": True, "copy": NAME})
        if path == "/welcome":  # a landing page for trying the links in a browser
            return self.send(200, b"<h1>You followed a short link.</h1>", {"Content-Type": "text/html"})
        code = path[1:]
        if not CODE.fullmatch(code):
            return self.json(404, {"error": "not found"})
        stats.add("redirects")
        status, long_url = resolve(code)
        if status == 404:
            return self.json(404, {"error": "no such link"})
        if status == 410:
            return self.json(410, {"error": "this link has expired"})
        if CLICKS != "off":
            record_click(code)
        self.send(status, headers={"Location": long_url})

    def do_POST(self) -> None:
        if self.path != "/links":
            return self.json(404, {"error": "not found"})
        size = int(self.headers.get("Content-Length", "0"))
        try:
            body = json.loads(self.rfile.read(size))
        except ValueError:
            return self.json(400, {"error": "the body must be JSON"})
        status, answer = create(body)
        self.json(status, answer)

    def log_message(self, fmt: str, *args) -> None:  # quiet, unless ACCESS_LOG=1
        if ACCESS_LOG:
            print(f"{datetime.now(UTC).isoformat(timespec='milliseconds')} {self.address_string()} {fmt % args}", flush=True)


class Server(ThreadingHTTPServer):
    request_queue_size = 1024
    daemon_threads = True


if __name__ == "__main__":
    # WORKERS processes share one listening socket (Python runs one thread at a time per process: more processes,
    # more CPUs used). Each one has its own connections and threads.
    workers = int(os.environ.get("WORKERS", "1"))
    server = Server(("", 8000), Handler)
    for _ in range(workers - 1):
        if os.fork() == 0:
            break
    connect()
    if os.environ.get("STATS") == "1":
        threading.Thread(target=stats.print_every_second, daemon=True).start()
    print(f"{NAME}/{os.getpid()}: shortener on :8000, cache={CACHE}, clicks={CLICKS}, redirect={REDIRECT}", flush=True)
    server.serve_forever()
