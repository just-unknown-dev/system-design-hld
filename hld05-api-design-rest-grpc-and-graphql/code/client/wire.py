"""HLD05: the same 20 bookings, as REST + JSON and as gRPC + Protocol Buffers.

1. Size of the answer's body: JSON, JSON gzipped (Accept-Encoding: gzip), and the protobuf message.
2. Bytes on the wire per call: CALLS calls over one kept-open connection, through a proxy that counts every byte both
   ways (HTTP/1.1 headers and all; HTTP/2 frames and all), divided by the number of calls.
3. Time per call: CALLS calls one after another on one kept-open connection (one gRPC channel), straight to the
   server, the answer decoded each time: the median call. ROUNDS rounds, interleaved, the order rotating each round.
   Both servers are Python with 1 CPU, on one laptop: this compares these two servers, not REST and gRPC everywhere.
    python wire.py
"""
import gzip
import http.client
import json
import time
from datetime import datetime

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

import booking_pb2 as pb
import booking_pb2_grpc as pb_grpc
from common import now, proxy, save, summary_ms

ROOM, FROM, LIMIT = "4B", "2026-12-14T09:00", 20
CALLS, ROUNDS, WARM = 1000, 5, 100
PATH = f"/v1/rooms/{ROOM}/bookings?from={FROM}&limit={LIMIT}"
since = Timestamp()
since.FromDatetime(datetime.fromisoformat(FROM))
REQUEST = pb.ListBookingsRequest(room=ROOM, from_time=since, limit=LIMIT)


class Rest:
    def __init__(self, host: str, port: int, gz: bool) -> None:
        self.conn = http.client.HTTPConnection(host, port, timeout=30)
        self.headers = {"Accept-Encoding": "gzip"} if gz else {}

    def call(self) -> tuple[list[int], int]:
        self.conn.request("GET", PATH, headers=self.headers)
        r = self.conn.getresponse()
        raw = r.read()
        body = gzip.decompress(raw) if r.getheader("Content-Encoding") == "gzip" else raw
        return [b["id"] for b in json.loads(body)["bookings"]], len(raw)

    def close(self) -> None:
        self.conn.close()


class Rpc:
    def __init__(self, host: str, port: int) -> None:
        self.channel = grpc.insecure_channel(f"{host}:{port}")
        grpc.channel_ready_future(self.channel).result(timeout=30)
        self.stub = pb_grpc.BookingServiceStub(self.channel)

    def call(self) -> tuple[list[int], int]:
        resp = self.stub.ListBookings(REQUEST)
        return [b.id for b in resp.bookings], resp.ByteSize()

    def close(self) -> None:
        self.channel.close()


def client(kind: str, metered: bool = False):
    if kind == "grpc":
        return Rpc("meter-rpc", 8080) if metered else Rpc("rpc", 50051)
    return Rest("meter-rest", 8080, kind == "json-gzip") if metered else Rest("api", 8000, kind == "json-gzip")


KINDS = ("json", "json-gzip", "grpc")

# 1. The same 20 bookings, three ways: sizes of the body
sizes, ids = {}, {}
for kind in KINDS:
    c = client(kind)
    ids[kind], sizes[kind] = c.call()
    c.close()
assert ids["json"] == ids["json-gzip"] == ids["grpc"] and len(ids["json"]) == LIMIT, ids
rest = http.client.HTTPConnection("api", 8000)
rest.request("GET", PATH)
json_body = rest.getresponse().read()
rest.close()
rpc = Rpc("rpc", 50051)
message = rpc.stub.ListBookings(REQUEST)
rpc.close()

# 2. Bytes on the wire, per call, through the counting proxies
wire = {}
for kind in KINDS:
    meter = "meter-rpc" if kind == "grpc" else "meter-rest"
    proxy("/reset?seed=0", host=meter)
    c = client(kind, metered=True)
    for _ in range(CALLS):
        c.call()
    c.close()
    time.sleep(1)  # let the proxy see the connection close
    conn = proxy("/stats", host=meter)["connections"]
    up, down = sum(x["up"] for x in conn), sum(x["down"] for x in conn)
    wire[kind] = {"calls": CALLS, "connections": len(conn), "upBytes": up, "downBytes": down,
                  "upPerCall": round(up / CALLS, 1), "downPerCall": round(down / CALLS, 1),
                  "totalPerCall": round((up + down) / CALLS, 1)}
    print(kind, wire[kind], flush=True)

# 3. Time per call, rounds interleaved
rounds = []
for rnd in range(1, ROUNDS + 1):
    order = KINDS[rnd % 3:] + KINDS[:rnd % 3]
    this = {"round": rnd, "order": list(order)}
    for kind in order:
        c = client(kind)
        for _ in range(WARM):
            c.call()
        times = []
        t_all = time.perf_counter_ns()
        for _ in range(CALLS):
            t = time.perf_counter_ns()
            c.call()
            times.append(time.perf_counter_ns() - t)
        seconds = (time.perf_counter_ns() - t_all) / 1e9
        c.close()
        this[kind] = {**summary_ms(times), "perSecond": round(CALLS / seconds, 1)}
        print(f"round {rnd} {kind}: median {this[kind]['medMs']} ms, {this[kind]['perSecond']} / s", flush=True)
    rounds.append(this)

save("wire/compare.json", {
    "when": now(), "room": ROOM, "from": FROM, "limit": LIMIT, "ids": ids["json"], "calls": CALLS, "warmup": WARM,
    "bodyBytes": sizes, "grpcFrameBytes": sizes["grpc"] + 5,  # gRPC puts a 5-byte header before each message
    "jsonBody": json_body.decode(), "protobufText": str(message), "protobufHex": message.SerializeToString().hex(),
    "wire": wire, "rounds": rounds})
