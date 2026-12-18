"""HLD07: a small service to put behind a load balancer. Every answer says which copy answered.

GET  /page           does WORK rounds of CPU work (about 10 ms on one CPU), then answers {"copy": "app-2"}
POST /bookings       the same work, then books the id it was sent (one line in /tmp/bookings.log): 201
GET  /bookings       every id this copy has booked, to count lost and doubled bookings after a failure
GET  /health         200 {"ok": true, "copy": "app-2"} (the container's health check)
GET  /stats          how many requests this copy answered and how long it spent working on them (seconds)

One process, one thread: it works on one request at a time, and the others wait their turn (like a shop with one
checkout). It keeps any number of connections open, so a client can send request after request on one connection.
WORK=...   rounds of work per request. run_experiments.py gives a slower machine more (4x) and a faster one less (half).
"""
import asyncio
import json
import os
import socket
import time

NAME = socket.gethostname()                 # "app-1", "app-2"... (set in compose.yaml)
WORK = int(os.environ.get("WORK", "300000"))
BOOKINGS = "/tmp/bookings.log"
REASON = {200: "OK", 201: "Created", 404: "Not Found"}
STATS = {"answered": 0, "busySeconds": 0.0}   # /page and /bookings only: the real work


def work(rounds: int) -> int:
    """Plain CPU work, the same every time: stands in for building a page."""
    total = 0
    for i in range(rounds):
        total += i % 7
    return total


def answer(method: str, path: str, headers: dict, body: bytes) -> tuple[int, dict]:
    if method == "GET" and path == "/page":
        work(WORK)
        out = {"copy": NAME}
        if "x-forwarded-proto" in headers:   # set by the load balancer: how the user reached it
            out["user_came_in_over"] = headers["x-forwarded-proto"]
        return 200, out
    if method == "POST" and path == "/bookings":
        booking = json.loads(body)
        work(WORK)
        with open(BOOKINGS, "a") as f:
            f.write(booking["id"] + "\n")
        return 201, {"copy": NAME, "id": booking["id"]}
    if method == "GET" and path == "/bookings":
        ids = open(BOOKINGS).read().split() if os.path.exists(BOOKINGS) else []
        return 200, {"copy": NAME, "ids": ids}
    if method == "GET" and path == "/health":
        return 200, {"ok": True, "copy": NAME}
    if method == "GET" and path == "/stats":
        return 200, {"copy": NAME, "answered": STATS["answered"], "busySeconds": round(STATS["busySeconds"], 4)}
    return 404, {"error": "not found"}


async def connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """One client connection: read a request, answer it, and wait for the next one, until the client closes."""
    try:
        while True:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            method, target, version = head[0].split(" ", 2)
            headers = {k.strip().lower(): v.strip() for k, v in (h.split(":", 1) for h in head[1:] if ":" in h)}
            body = await reader.readexactly(int(headers.get("content-length", "0")))
            path = target.split("?")[0]
            started = time.perf_counter()
            status, out = answer(method, path, headers, body)   # the work: nothing else runs meanwhile
            if path in ("/page", "/bookings") and status in (200, 201):
                STATS["answered"] += 1
                STATS["busySeconds"] += time.perf_counter() - started
            data = json.dumps(out).encode()
            close = headers.get("connection", "").lower() == "close" or version == "HTTP/1.0"
            writer.write((f"HTTP/1.1 {status} {REASON[status]}\r\nContent-Type: application/json\r\n"
                          f"Content-Length: {len(data)}\r\nX-Served-By: {NAME}\r\n"
                          + ("Connection: close\r\n" if close else "") + "\r\n").encode() + data)
            await writer.drain()
            if close:
                break
    except (asyncio.IncompleteReadError, ConnectionError):
        pass   # the client went away
    finally:
        writer.close()


async def main() -> None:
    server = await asyncio.start_server(connection, port=8000, backlog=1024)
    print(f"{NAME}: on :8000, WORK={WORK}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
