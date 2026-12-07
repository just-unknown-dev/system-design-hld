"""The latency ladder, measured from Python on this laptop (inside Docker), next to Jeff Dean's 2009 table.

Each rung runs many times; we keep the median and the 99th percentile. Python adds its own cost to every call
(tens of nanoseconds), so the bottom rungs measure "Python doing X", which is the honest number for our service.
The SSD rungs use O_DIRECT, so the operating system's file cache can't answer for the disk.
"""
import json
import mmap
import os
import random
import socket
import threading
import time
import zlib
from http.client import HTTPConnection

import psycopg

DISK_FILE = "/disk/ladder.bin"
DISK_BYTES = 512 * 1024 * 1024
BLOCK = 4096
MB = 1024 * 1024


def measure(fn, n: int, warm: int = 50, batch: int = 1) -> dict:
    """Median and p99 of fn's time in nanoseconds (per call; `batch` calls per sample for the tiny rungs)."""
    for _ in range(warm):
        fn()
    samples = []
    for _ in range(n):
        t0 = time.perf_counter_ns()
        for _ in range(batch):
            fn()
        samples.append((time.perf_counter_ns() - t0) / batch)
    samples.sort()
    return {"n": n * batch, "medianNs": samples[n // 2], "p99Ns": samples[int(n * 0.99)]}


def make_disk_file() -> None:
    if os.path.exists(DISK_FILE) and os.path.getsize(DISK_FILE) == DISK_BYTES:
        return
    with open(DISK_FILE, "wb") as f:
        for _ in range(DISK_BYTES // MB):
            f.write(os.urandom(MB))
        f.flush()
        os.fsync(f.fileno())


rungs = {}

# 1. Lock and unlock a mutex (Dean: 25 ns), from Python.
lock = threading.Lock()
def lock_unlock():
    lock.acquire()
    lock.release()
rungs["lock"] = measure(lock_unlock, 2000, batch=1000)

# 2. Compress 1 KB (Dean: Zippy, 3 us; here zlib, a slower codec).
text = (json.dumps({"room": "4B", "person": "Ana", "start": "2026-11-09T10:00", "end": "2026-11-09T11:00"}) * 20)[:1024].encode()
rungs["compress"] = measure(lambda: zlib.compress(text), 5000)

# 3. Read 1 MB sequentially from memory (Dean: 250 us): copy a 1 MB buffer.
buf = os.urandom(MB)
rungs["memory1mb"] = measure(lambda: bytearray(buf), 2000)

# 4. Round trip to another container: 64 bytes to the echo server and back (Dean: within a datacenter, 500 us).
echo = socket.create_connection(("echo", 7000))
echo.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
msg = b"x" * 64
def round_trip():
    echo.sendall(msg)
    got = 0
    while got < len(msg):
        got += len(echo.recv(65536))
rungs["container"] = measure(round_trip, 5000)

# 5. A Postgres query by primary key, over the network (one row from the 100,000 bookings).
db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
top = db.execute("SELECT max(id) FROM bookings").fetchone()[0]
rungs["postgres"] = measure(lambda: db.execute("SELECT room_name, during FROM bookings WHERE id = %s", (random.randint(1, top),)).fetchone(), 3000)

# 6. One HTTP request through the load balancer to the booking service (HLD01's stack, shared database).
http = HTTPConnection("lb", 80)
def http_get():
    http.request("GET", "/rooms/free?start=2026-11-09T10:00&end=2026-11-09T11:00&people=4")
    http.getresponse().read()
rungs["http"] = measure(http_get, 2000)

# 7 and 8. The SSD, past the file cache (O_DIRECT): 4 KB at a random spot (Dean: a disk seek, 10 ms), and 1 MB in a row
# (Dean: 20 ms from disk).
make_disk_file()
fd = os.open(DISK_FILE, os.O_RDONLY | os.O_DIRECT)
small, big = mmap.mmap(-1, BLOCK), mmap.mmap(-1, MB)   # page-aligned buffers, as O_DIRECT needs
blocks = DISK_BYTES // BLOCK
rungs["ssdRandom4k"] = measure(lambda: os.preadv(fd, [small], random.randrange(blocks) * BLOCK), 3000)
rungs["ssdSeq1mb"] = measure(lambda: os.preadv(fd, [big], random.randrange(DISK_BYTES // MB) * MB), 500)
os.close(fd)

# 9. Make a 4 KB write durable: write, then fsync (what a database does to commit).
wfd = os.open("/disk/fsync.bin", os.O_WRONLY | os.O_CREAT, 0o644)
page = os.urandom(BLOCK)
def write_sync():
    os.pwrite(wfd, page, 0)
    os.fsync(wfd)
rungs["fsync4k"] = measure(write_sync, 500)
os.close(wfd)

LABELS = {
    "lock": "lock + unlock a mutex (Python)",
    "compress": "compress 1 KB (zlib)",
    "memory1mb": "copy 1 MB in memory",
    "container": "round trip to another container",
    "postgres": "Postgres query by primary key",
    "http": "HTTP request through the load balancer",
    "ssdRandom4k": "read 4 KB at a random spot on the SSD",
    "ssdSeq1mb": "read 1 MB in a row from the SSD",
    "fsync4k": "write 4 KB and fsync it",
}


def fmt(ns: float) -> str:
    for div, unit in ((1e6, "ms"), (1e3, "us"), (1, "ns")):
        if ns >= div:
            return f"{ns / div:,.1f} {unit}" if ns < div * 100 else f"{ns / div:,.0f} {unit}"
    return f"{ns:.1f} ns"


for key, r in sorted(rungs.items(), key=lambda kv: kv[1]["medianNs"]):
    print(f"{LABELS[key]:<42} median {fmt(r['medianNs']):>9}   p99 {fmt(r['p99Ns']):>9}   ({r['n']:,} runs)")
with open("/runs/ladder.json", "w") as f:
    json.dump({"rungs": rungs, "labels": LABELS}, f, indent=1)
