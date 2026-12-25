"""HLD11: a tiny HTTP server with a fixed pool of worker threads, the way most app servers work.

One asyncio loop reads requests from every connection; each request is handed to a pool of WORKERS threads (8 by
default), which run the handlers: ordinary blocking code (SQL, calls to other services). When every worker is busy,
new requests wait in line, first come, first served. That line is where a cascade starts.

Built in, answered by the loop itself (no worker needed, so they answer even when every worker is stuck):
  GET  /health        200 while the service is up
  GET  /stats         requests answered (by route and status), workers busy, requests waiting
  POST /admin/crash   the process kills itself (kill -9): no goodbye, no cleanup
  POST /admin/stop    a graceful stop, the same as `docker stop` (SIGTERM)
Routes registered with inline=True also run on the loop (fast admin switches, e.g. payments' /admin/slow).

SAMPLE_S (seconds) logs how many workers are busy and how many requests wait, that often.
A graceful stop (SIGTERM): run the before_stop hooks (leave the service registry) and keep serving for DRAIN_S
seconds while callers notice; then stop taking new connections, finish the requests already taken (up to 10 s),
and exit. LIFECYCLE_LOG (a file) gets one line per event, with this machine's clock, for the experiments.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import signal
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import parse_qs, urlsplit

NAME = socket.gethostname()   # "bookings", "payments-2"... (set in compose.yaml)
REASON = {200: "OK", 201: "Created", 202: "Accepted", 400: "Bad Request", 401: "Unauthorized", 404: "Not Found",
          500: "Internal Server Error", 503: "Service Unavailable"}
LIFECYCLE = os.environ.get("LIFECYCLE_LOG")
DRAIN_S = float(os.environ.get("DRAIN_S", "0.5"))
SAMPLE_S = float(os.environ.get("SAMPLE_S", "0"))   # every SAMPLE_S seconds, log workers busy and requests waiting


def lifecycle(event: str, **extra) -> None:
    """One line per lifecycle event (listening, stopping, stopped, slow...), for run_experiments.py."""
    if LIFECYCLE:
        with open(LIFECYCLE, "a") as f:
            f.write(json.dumps({"t": time.time(), "host": NAME, "pid": os.getpid(), "event": event, **extra}) + "\n")


class HttpError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status, self.message = status, message


class Request:
    def __init__(self, method: str, target: str, headers: dict, body: bytes):
        url = urlsplit(target)
        self.method, self.path, self.headers, self.body = method, url.path, headers, body
        self.query = {k: v[0] for k, v in parse_qs(url.query).items()}

    def json(self):
        return json.loads(self.body or b"{}")


class App:
    def __init__(self, name: str):
        self.name = name
        self.workers = int(os.environ.get("WORKERS", "8"))
        self.routes: list = []          # (method, regex, handler, label, inline)
        self.on_start: list = []        # run once the port is open (join the service registry)
        self.before_stop: list = []     # run first on a graceful stop (leave the service registry)
        self.lock = threading.Lock()
        self.counts: dict[str, int] = {}
        self.busy = 0                   # workers running a handler now
        self.waiting = 0                # requests read and waiting for a free worker
        self.gauges: dict = {}          # more numbers for the samples: name -> a function that reads it now

    def route(self, method: str, pattern: str, inline: bool = False):
        def register(handler):
            self.routes.append((method, re.compile(pattern), handler, f"{method} {pattern}", inline))
            return handler
        return register

    def find(self, req: Request):
        for method, rx, handler, label, inline in self.routes:
            m = rx.fullmatch(req.path)
            if m and method == req.method:
                return handler, m.groupdict(), label, inline
        return None, {}, "not found", True

    def run_handler(self, req: Request, handler, args: dict, label: str) -> tuple:
        """Runs a route's handler (on a worker thread, unless the route is inline) and counts the answer."""
        try:
            out = handler(req, **args) if handler else (404, {"error": "not found"})
        except HttpError as e:
            out = (e.status, {"error": e.message})
        except Exception as e:  # noqa: BLE001 - any bug is a 500, as in a real server
            out = (500, {"error": f"{type(e).__name__}: {e}"})
        with self.lock:
            key = f"{label} {out[0]}"
            self.counts[key] = self.counts.get(key, 0) + 1
        return out

    def on_worker(self, req: Request, handler, args: dict, label: str) -> tuple:
        with self.lock:
            self.waiting -= 1
            self.busy += 1
        try:
            return self.run_handler(req, handler, args, label)
        finally:
            with self.lock:
                self.busy -= 1


def run(app: App, port: int = 8000) -> None:
    asyncio.run(serve(app, port))


async def serve(app: App, port: int) -> None:
    loop = asyncio.get_running_loop()
    pool = ThreadPoolExecutor(app.workers, thread_name_prefix="worker")
    stopping = asyncio.Event()
    idle: set[asyncio.StreamWriter] = set()   # keep-alive connections waiting for their next request

    def built_in(req: Request):
        if req.method == "GET" and req.path == "/health":
            return 200, {"ok": True, "service": app.name, "host": NAME}
        if req.method == "GET" and req.path == "/stats":
            with app.lock:
                return 200, {"service": app.name, "host": NAME, "workers": app.workers, "busy": app.busy,
                             "waiting": app.waiting, "counts": dict(app.counts)}
        if req.method == "POST" and req.path == "/admin/crash":
            lifecycle("crash")
            os.kill(os.getpid(), signal.SIGKILL)       # gone at once: nothing below runs
        if req.method == "POST" and req.path == "/admin/stop":
            loop.call_soon(stopping.set)
            return 202, {"stopping": True}
        return None

    async def connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while not stopping.is_set():
                idle.add(writer)
                try:
                    head = await reader.readuntil(b"\r\n\r\n")
                finally:
                    idle.discard(writer)
                lines = head.decode("latin-1").split("\r\n")
                method, target, version = lines[0].split(" ", 2)
                headers = {k.strip().lower(): v.strip() for k, v in (h.split(":", 1) for h in lines[1:] if ":" in h)}
                body = await reader.readexactly(int(headers.get("content-length") or 0))
                req = Request(method, target, headers, body)
                out = built_in(req)
                if out is None:
                    handler, args, label, inline = app.find(req)
                    if inline:
                        out = app.run_handler(req, handler, args, label)
                    else:
                        with app.lock:
                            app.waiting += 1
                        out = await loop.run_in_executor(pool, app.on_worker, req, handler, args, label)
                status, body_out, extra = (*out, {}) if len(out) == 2 else out
                close = (stopping.is_set() or headers.get("connection", "").lower() == "close"
                         or version == "HTTP/1.0")
                data = json.dumps(body_out).encode()
                head_out = (f"HTTP/1.1 {status} {REASON.get(status, 'Status')}\r\nContent-Type: application/json\r\n"
                            f"Content-Length: {len(data)}\r\nX-Served-By: {NAME}\r\n"
                            + "".join(f"{k}: {v}\r\n" for k, v in extra.items())
                            + ("Connection: close\r\n" if close else "") + "\r\n")
                writer.write(head_out.encode() + data)
                await writer.drain()
                if close:
                    break
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError, ValueError):
            pass   # the client went away, or sent something we don't speak
        finally:
            writer.close()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stopping.set)
    server = await asyncio.start_server(connection, port=port, backlog=1024, reuse_address=True)
    lifecycle("listening", workers=app.workers)
    if SAMPLE_S:
        def sample() -> None:
            while not stopping.is_set():
                time.sleep(SAMPLE_S)
                with app.lock:
                    busy, waiting = app.busy, app.waiting
                lifecycle("sample", busy=busy, waiting=waiting, **{k: g() for k, g in app.gauges.items()})
        threading.Thread(target=sample, daemon=True).start()
    print(f"{NAME}: {app.name} on :{port}, {app.workers} workers", flush=True)
    for hook in app.on_start:
        await loop.run_in_executor(None, hook)

    await stopping.wait()
    lifecycle("stopping")
    if app.before_stop:
        for hook in app.before_stop:          # leave the registry first...
            await loop.run_in_executor(None, hook)
        await asyncio.sleep(DRAIN_S)          # ...and keep serving while callers notice
    server.close()                            # new connections are refused from now on
    for w in list(idle):
        w.close()                             # idle keep-alive connections: closed now
    deadline = time.monotonic() + 10
    while (app.busy or app.waiting) and time.monotonic() < deadline:
        await asyncio.sleep(0.01)             # finish the requests already taken
    lifecycle("stopped")
