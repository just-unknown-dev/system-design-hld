"""HLD04: HLD01's booking service with one worker, and a day view.

One worker answers one request at a time. The others wait in line, in the operating system's queue of incoming
connections (up to 1,024 of them), like customers at a shop with one checkout.
    GET /day?date=2026-11-09&people=4   the day view: which of the office's rooms are free in each hour of one
                                        working day, 9:00 to 17:00 (one Postgres query)
    GET /busy                           how long the worker has spent answering requests so far, in seconds
"""
import os
import time
from http.server import HTTPServer
from urllib.parse import parse_qs, urlparse

import psycopg

import server  # HLD01's service as it is: /health, /rooms/free, /bookings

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
"""
db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)  # one worker, one connection


class Handler(server.Handler):
    def do_GET(self) -> None:
        url = urlparse(self.path)
        if url.path == "/busy":
            return self.reply(200, {"busy_s": OneWorker.busy})
        if url.path != "/day":
            return super().do_GET()
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        rows = db.execute(DAY, {"date": q["date"], "people": int(q.get("people", "1"))}).fetchall()
        self.reply(200, {"free": {hour: rooms for hour, rooms in rows}})


class OneWorker(HTTPServer):  # HTTPServer, not ThreadingHTTPServer: one request at a time
    request_queue_size = 1024  # how many may wait in line
    busy = 0.0                 # seconds the worker has spent answering

    def process_request(self, request, client_address) -> None:
        start = time.perf_counter()
        super().process_request(request, client_address)
        OneWorker.busy += time.perf_counter() - start


if __name__ == "__main__":
    print(f"{server.NAME}: booking service with one worker on :8000", flush=True)
    OneWorker(("", 8000), Handler).serve_forever()
