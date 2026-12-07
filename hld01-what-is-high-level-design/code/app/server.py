"""HLD01: LLD01's booking service behind HTTP, so we can run one copy or many.

STORE=memory   -> LLD01's BookingService, unchanged (bookings live in this process)
STORE=postgres -> SharedBookingService (bookings live in the shared database)
"""
import json
import os
import socket
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from booking import BookingService, Room, RoomUnavailable, TimeSlot

if os.environ.get("STORE") == "postgres":
    from store_pg import SharedBookingService
    service = SharedBookingService(os.environ["DATABASE_URL"])
else:
    service = BookingService([Room("4B", 6), Room("Atlas", 12)])


NAME = socket.gethostname()   # "app-1", "app-2", "app-3" (set in compose.yaml)


def slot_from(start: str, end: str) -> TimeSlot:
    return TimeSlot(datetime.fromisoformat(start), datetime.fromisoformat(end))


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"   # keep connections open
    disable_nagle_algorithm = True  # send each small reply at once (no 40 ms wait)

    def reply(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Served-By", NAME)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        url = urlparse(self.path)
        if url.path == "/health":
            return self.reply(200, {"ok": True, "copy": NAME})
        if url.path == "/rooms/free":
            q = {k: v[0] for k, v in parse_qs(url.query).items()}
            rooms = service.free_rooms(slot_from(q["start"], q["end"]),
                                       int(q.get("people", "1")))
            return self.reply(200, {"rooms": [r.name for r in rooms]})
        self.reply(404, {"error": "not found"})

    def do_POST(self) -> None:
        if self.path != "/bookings":
            return self.reply(404, {"error": "not found"})
        size = int(self.headers.get("Content-Length", "0"))
        req = json.loads(self.rfile.read(size))
        try:
            b = service.book(req["room"], slot_from(req["start"], req["end"]),
                             req["person"])
        except RoomUnavailable as e:
            return self.reply(409, {"error": str(e)})
        self.reply(201, {"id": b.id, "room": b.room.name,
                         "person": b.booked_by})

    def log_message(self, *args) -> None:  # quiet: one line per request is too much
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128  # connections waiting to be accepted (the default is 5)


if __name__ == "__main__":
    print(f"{NAME}: booking service on :8000, store={os.environ.get('STORE', 'memory')}", flush=True)
    Server(("", 8000), Handler).serve_forever()
