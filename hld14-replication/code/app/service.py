"""HLD14: the booking service, with its data on a Postgres primary and its streaming replicas.

    POST /bookings  {"person": "u-17", "room": "room-042", "start": "2030-01-01T09:00", "end": "2030-01-01T10:00"}
                    written on the primary; answers {"id", "lsn"} and a cookie `wrote=<lsn>~<unix ms>`: where the
                    write ended in the primary's log (its LSN, log sequence number) and when
    GET  /my-bookings?person=u-17    that person's bookings (their ids), read where READS says (router.py); the
                    browser sends the cookie back, so read-your-writes can use it
    GET  /day?date=2026-11-09&people=4   HLD04's day view: which of the office's rooms are free in each hour of a day
    GET  /stats     reads per server, the lsn mode's waits
"""
import json
import os
import threading
import time
from collections import Counter
from http.cookies import SimpleCookie
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from psycopg.errors import ExclusionViolation

import router
import server  # HLD01's service as it is (its Handler: JSON replies, quiet logs)

BOOK = """INSERT INTO bookings (room_name, during, booked_by) VALUES (%s, tsrange(%s, %s), %s) RETURNING id"""
MINE = """SELECT array(SELECT id FROM bookings WHERE booked_by = %s ORDER BY id),
                 pg_last_wal_replay_lsn()::text"""
DAY = """
WITH hours AS (
    SELECT %(date)s::timestamp + make_interval(hours => hour) AS start
    FROM generate_series(9, 16) AS hour
)
SELECT to_char(h.start, 'HH24:MI'), array_agg(r.name ORDER BY r.name)
FROM hours AS h CROSS JOIN rooms AS r
WHERE r.capacity >= %(people)s
  AND NOT EXISTS (SELECT 1 FROM bookings AS b
                  WHERE b.room_name = r.name AND b.during && tsrange(h.start, h.start + interval '1 hour'))
GROUP BY h.start
ORDER BY h.start
"""  # HLD04's day view, as it was

reads: Counter[str] = Counter()
reads_lock = threading.Lock()


def book(person: str, room: str, start: str, end: str) -> tuple[int, str]:
    """Every write goes to the primary. Then ask where its log ends now:
    our write is at or before that point."""
    with router.PRIMARY.conn() as db:
        booking_id = db.execute(BOOK, (room, start, end, person)).fetchone()[0]
        lsn = db.execute("SELECT pg_current_wal_insert_lsn()::text").fetchone()[0]
    return booking_id, lsn


def my_bookings(person: str, wrote_lsn: str | None, wrote_ms: float | None) -> dict:
    node = router.for_read(person, wrote_lsn, wrote_ms)
    ids, replayed = node.one(MINE, (person,))
    with reads_lock:
        reads[node.name] += 1
    return {"ids": ids, "from": node.name, "replayed": replayed}


def day_view(day: str, people: int) -> dict:
    node = router.for_read()
    with node.conn() as db:
        rows = db.execute(DAY, {"date": day, "people": people}).fetchall()
    with reads_lock:
        reads[node.name] += 1
    return {"free": {hour: rooms for hour, rooms in rows}, "from": node.name}


def cookie(headers) -> tuple[str | None, float | None]:
    c = SimpleCookie(headers.get("Cookie", ""))
    if "wrote" not in c:
        return None, None
    lsn, ms = c["wrote"].value.split("~")
    return lsn, float(ms)


class Handler(server.Handler):
    def do_GET(self) -> None:
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/my-bookings":
            return self.reply(200, my_bookings(q["person"], *cookie(self.headers)))
        if url.path == "/day":
            return self.reply(200, day_view(q["date"], int(q.get("people", "1"))))
        if url.path == "/stats":
            return self.reply(200, {"reads": router.READS, "replicas": [n.name for n in router.REPLICAS],
                                    "byServer": dict(reads), "waits": router.waits})
        super().do_GET()

    def do_POST(self) -> None:
        if self.path != "/bookings":
            return super().do_POST()
        req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        try:
            booking_id, lsn = book(req["person"], req["room"], req["start"], req["end"])
        except ExclusionViolation:
            return self.reply(409, {"error": f"{req['room']} is already booked"})
        self.wrote = f"{lsn}~{time.time() * 1000:.0f}"
        self.reply(201, {"id": booking_id, "lsn": lsn})

    def end_headers(self) -> None:
        if getattr(self, "wrote", None):
            self.send_header("Set-Cookie", f"wrote={self.wrote}; Path=/; Max-Age=60")
            self.wrote = None
        super().end_headers()


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 1024


if __name__ == "__main__":
    print(f"{server.NAME}: HLD14 booking service on :8000, READS={router.READS} "
          f"REPLICAS={[n.name for n in router.REPLICAS]} WRITE_COMMIT={router.WRITE_COMMIT}", flush=True)
    Server(("", 8000), Handler).serve_forever()
