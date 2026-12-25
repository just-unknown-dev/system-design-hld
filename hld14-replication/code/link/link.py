"""HLD14: a slow network link. It passes TCP connections on to TARGET and holds every chunk of bytes DELAY_MS before
passing it on, in each direction, in order: what a long cable does (a replica in another region). Nothing is lost
and nothing is reordered; it only adds distance. replica2 streams the primary's changes through it.

    DELAY_MS=25 TARGET=primary:5432 python link.py      (listens on :5432)
"""
import asyncio
import os
import time

DELAY = float(os.environ.get("DELAY_MS", "25")) / 1000
HOST, PORT = os.environ.get("TARGET", "primary:5432").rsplit(":", 1)


async def carry(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """One direction: every chunk read now is written DELAY seconds later."""
    queue: asyncio.Queue = asyncio.Queue()

    async def take() -> None:
        try:
            while data := await reader.read(65536):
                queue.put_nowait((time.monotonic() + DELAY, data))
        except OSError:
            pass
        queue.put_nowait((time.monotonic() + DELAY, b""))  # hang up DELAY later too

    async def give() -> None:
        try:
            while True:
                due, data = await queue.get()
                if (wait := due - time.monotonic()) > 0:
                    await asyncio.sleep(wait)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()

    await asyncio.gather(take(), give())


async def connection(client_r: asyncio.StreamReader, client_w: asyncio.StreamWriter) -> None:
    try:
        server_r, server_w = await asyncio.open_connection(HOST, int(PORT))
    except OSError:
        client_w.close()
        return
    await asyncio.gather(carry(client_r, server_w), carry(server_r, client_w))


async def main() -> None:
    server = await asyncio.start_server(connection, "0.0.0.0", 5432)
    print(f"link: :5432 -> {HOST}:{PORT}, {DELAY * 1000:g} ms each way", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
