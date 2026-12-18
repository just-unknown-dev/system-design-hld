"""HLD05: a small TCP proxy between a client and a server (standard library only), in one of two modes.

MODE=flaky   A network that drops connections. One HTTP request per connection (the client sends Connection: close).
             For each connection a seeded random draw decides its fate:
               ok            the request goes to the server and the answer comes back
               lose_request  the connection drops before the request reaches the server: nothing happened
               lose_answer   the server gets the request, does the work and answers, but the connection drops
                             before the answer reaches the client: it happened, and the client never heard
             To the client both failures look the same: a dropped connection. LOSE_REQUEST_PCT, LOSE_ANSWER_PCT, SEED.
MODE=count   Passes bytes both ways untouched and counts them, per connection: bytes on the wire (TCP payload).

Port 8080 carries the traffic to UPSTREAM (host:port). Port 9000 answers  GET /stats  (what happened so far, JSON)
and  GET /reset?seed=N  (forget it all and start the draws again from seed N).
"""
import asyncio
import json
import os
import random
import socket
import struct
from urllib.parse import parse_qs, urlparse

MODE = os.environ.get("MODE", "flaky")
UP_HOST, UP_PORT = os.environ.get("UPSTREAM", "api:8000").rsplit(":", 1)
LOSE_REQUEST = float(os.environ.get("LOSE_REQUEST_PCT", "10")) / 100
LOSE_ANSWER = float(os.environ.get("LOSE_ANSWER_PCT", "10")) / 100

state: dict = {}


def reset(seed: int) -> None:
    state.update(rng=random.Random(seed), seed=seed, n=0, fates={"ok": 0, "lose_request": 0, "lose_answer": 0},
                 connections=[])


def drop(writer: asyncio.StreamWriter) -> None:
    """Drop the connection the way a broken network does: a reset (RST), no goodbye."""
    sock = writer.get_extra_info("socket")
    if sock is not None:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()


async def read_request(reader: asyncio.StreamReader) -> bytes:
    head = await reader.readuntil(b"\r\n\r\n")
    length = 0
    for line in head.split(b"\r\n"):
        name, _, value = line.partition(b":")
        if name.strip().lower() == b"content-length":
            length = int(value)
    return head + await reader.readexactly(length)


async def flaky(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    u = state["rng"].random()  # the draws happen in connection order: the same seed, the same fates
    fate = "lose_request" if u < LOSE_REQUEST else "lose_answer" if u < LOSE_REQUEST + LOSE_ANSWER else "ok"
    state["n"] += 1
    state["fates"][fate] += 1
    try:
        request = await read_request(reader)
        if fate == "lose_request":
            return drop(writer)
        up_reader, up_writer = await asyncio.open_connection(UP_HOST, int(UP_PORT))
        up_writer.write(request)
        await up_writer.drain()
        response = await up_reader.read()  # the server closes after its answer (Connection: close)
        up_writer.close()
        if fate == "lose_answer":
            return drop(writer)
        writer.write(response)
        await writer.drain()
        writer.close()
    except (asyncio.IncompleteReadError, ConnectionError):
        writer.transport.abort()


async def count(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    conn = {"n": len(state["connections"]) + 1, "up": 0, "down": 0, "open": True}
    state["connections"].append(conn)
    up_reader, up_writer = await asyncio.open_connection(UP_HOST, int(UP_PORT))

    async def pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter, field: str) -> None:
        try:
            while data := await src.read(65536):
                conn[field] += len(data)
                dst.write(data)
                await dst.drain()
        except ConnectionError:
            pass
        finally:
            dst.close()

    await asyncio.gather(pipe(reader, up_writer, "up"), pipe(up_reader, writer, "down"))
    conn["open"] = False


async def control(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    url = urlparse((await reader.readuntil(b"\r\n")).split()[1].decode())
    if url.path == "/reset":
        reset(int(parse_qs(url.query).get("seed", ["1"])[0]))
    out = {k: v for k, v in state.items() if k != "rng"}
    body = json.dumps({"mode": MODE, "lose_request_pct": LOSE_REQUEST * 100, "lose_answer_pct": LOSE_ANSWER * 100, **out}).encode()
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: "
                 + str(len(body)).encode() + b"\r\n\r\n" + body)
    await writer.drain()
    writer.close()


async def main() -> None:
    reset(int(os.environ.get("SEED", "1")))
    traffic = await asyncio.start_server(flaky if MODE == "flaky" else count, "0.0.0.0", 8080)
    stats = await asyncio.start_server(control, "0.0.0.0", 9000)
    print(f"{socket.gethostname()}: {MODE} proxy :8080 -> {UP_HOST}:{UP_PORT}, stats on :9000", flush=True)
    async with traffic, stats:
        await asyncio.gather(traffic.serve_forever(), stats.serve_forever())


if __name__ == "__main__":
    asyncio.run(main())
