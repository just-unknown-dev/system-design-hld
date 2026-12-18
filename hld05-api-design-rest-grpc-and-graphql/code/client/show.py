"""HLD05: the API's answers, one of each kind, saved verbatim: what each status code, problem, header and version
looks like. Also one gRPC call and one GraphQL query. Like `curl -i`, written in Python (the image has no curl).
    python show.py
"""
import json
from datetime import datetime

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

import booking_pb2 as pb
import booking_pb2_grpc as pb_grpc
from common import RUNS, call, now, save

SHOWN_HEADERS = ("content-type", "location", "content-length", "retry-after", "ratelimit-policy", "ratelimit",
                 "idempotent-replayed", "allow")
exchanges, text = [], []


def ex(name: str, method: str, path: str, body=None, headers: dict | None = None) -> dict:
    raw_body = body if isinstance(body, bytes) else None if body is None else json.dumps(body).encode()
    status, h, raw = call(method, path, raw_body, headers)
    shown = {k: h[k] for k in SHOWN_HEADERS if k in h}
    try:
        parsed = json.loads(raw) if raw else None
    except ValueError:
        parsed = None
    e = {"name": name, "method": method, "path": path, "requestHeaders": headers or {},
         "requestBody": raw_body.decode() if raw_body else None, "status": status, "headers": shown,
         "body": raw.decode(), "json": parsed}
    exchanges.append(e)
    text.append(f"### {name}\n> {method} {path}\n" + "".join(f"> {k}: {v}\n" for k, v in (headers or {}).items())
                + (f">\n> {e['requestBody']}\n" if raw_body else "") + f"< {status}\n"
                + "".join(f"< {k}: {v}\n" for k, v in shown.items()) + (f"<\n< {raw.decode()}\n" if raw else "") + "\n")
    print(f"{status} {method} {path}", flush=True)
    return e


slot = {"start": "2027-02-01T10:00", "end": "2027-02-01T11:00", "title": "Design review", "booked_by": "ana"}
ex("a room", "GET", "/v1/rooms/4B")
made = ex("book it", "POST", "/v1/rooms/4B/bookings", slot)
where = made["headers"]["location"]
ex("follow the Location", "GET", where)
ex("the same slot again", "POST", "/v1/rooms/4B/bookings", slot)
ex("end before start", "POST", "/v1/rooms/4B/bookings", {**slot, "start": "2027-02-01T12:00"})
ex("broken JSON", "POST", "/v1/rooms/4B/bookings", b'{"start": "2027-02-01T10:00",')
ex("a room that doesn't exist", "GET", "/v1/rooms/9Z")
ex("cancel it", "DELETE", where)
ex("cancel it again", "DELETE", where)
ex("a verb the resource doesn't have", "PUT", "/v1/rooms/4B", {"capacity": 8})
ex("version 1", "GET", "/v1/bookings/1")
ex("version 2", "GET", "/v2/bookings/1")
ex("the feed, first page", "GET", "/v1/bookings?limit=3")
ex("the feed, offset", "GET", "/v1/bookings?limit=3&offset=3")
key = {"Idempotency-Key": '"8e0f6d5c-3b1a-4f7e-9c2d-5a6b7c8d9e01"'}
lunch = {"item": "lunch for 6", "amount_cents": 4800}
ex("an order with a key", "POST", "/v1/bookings/2/orders", lunch, key)
ex("the same key again", "POST", "/v1/bookings/2/orders", lunch, key)
ex("the same key, another order", "POST", "/v1/bookings/2/orders", {**lunch, "item": "lunch for 12", "amount_cents": 9600}, key)
for n in range(1, 7):
    ex(f"free plan, request {n}", "GET", "/v1/rooms/4B", headers={"X-Api-Key": "free-demo"})
ex("GraphQL", "POST", "/graphql", {"query": '{ rooms(first: 2) { name bookings(from: "2026-12-14T09:00", first: 3) { title } } }'})

since = Timestamp()
since.FromDatetime(datetime.fromisoformat("2026-12-14T09:00"))
with grpc.insecure_channel("rpc:50051") as channel:
    reply = pb_grpc.BookingServiceStub(channel).ListBookings(pb.ListBookingsRequest(room="4B", from_time=since, limit=2))
    try:
        pb_grpc.BookingServiceStub(channel).ListBookings(pb.ListBookingsRequest(room="9Z", from_time=since, limit=2))
        missing = "OK"
    except grpc.RpcError as e:
        missing = f"{e.code().name}: {e.details()}"
rpc = {"request": 'ListBookings(room="4B", from_time=2026-12-14T09:00, limit=2)', "reply": str(reply),
       "replyBytes": reply.ByteSize(), "missingRoom": missing}
text.append(f"### gRPC\n> {rpc['request']}\n< {reply}\n> ListBookings(room=\"9Z\")\n< {missing}\n")

save("shapes/exchanges.json", {"when": now(), "exchanges": exchanges, "grpc": rpc})
(RUNS / "shapes" / "exchanges.txt").write_text("".join(text), encoding="utf-8", newline="\n")
