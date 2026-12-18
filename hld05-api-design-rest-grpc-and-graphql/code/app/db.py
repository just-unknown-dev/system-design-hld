"""HLD05: the database side shared by the REST API (api.py), the gRPC server (rpc_server.py) and GraphQL (graphql_api.py).
The same Postgres and the same SQL behind all three, so only the API style changes between them."""
import os
import queue
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime

import psycopg


class Pool:
    """A few autocommit connections shared by the server's threads (Postgres allows 100 in all)."""

    def __init__(self, url: str = os.environ.get("DATABASE_URL", ""), size: int = 8) -> None:
        self._free: queue.Queue[psycopg.Connection] = queue.Queue()
        for _ in range(size):
            self._free.put(psycopg.connect(url, autocommit=True))

    @contextmanager
    def conn(self) -> Iterator[psycopg.Connection]:
        db = self._free.get()  # waits for a free connection
        try:
            yield db
        finally:
            self._free.put(db)


# One booking's columns, in the order booking() below reads them.
COLUMNS = "b.id, b.room_name, b.title, lower(b.during), upper(b.during), b.booked_by, b.created_at"

# A room's bookings from a moment on, in time order. One query: no rows at all means there's no such room (404);
# one row of NULLs means the room exists but has no bookings then.
ROOM_BOOKINGS = f"""
SELECT r.name, {COLUMNS}
FROM rooms AS r
LEFT JOIN LATERAL (
    SELECT * FROM bookings
    WHERE room_name = r.name AND lower(during) >= %(from)s
    ORDER BY lower(during)
    LIMIT %(limit)s
) AS b ON true
WHERE r.name = %(room)s
"""


def booking(row) -> dict:
    """A booking as the API shows it (v1)."""
    id_, room, title, start, end, booked_by, created_at = row
    return {"id": id_, "room": room, "title": title, "start": start.isoformat(), "end": end.isoformat(),
            "booked_by": booked_by, "created_at": created_at.isoformat()}


def room_booking_rows(db: psycopg.Connection, room: str, start: datetime, limit: int) -> list[tuple] | None:
    """A room's next bookings from `start` (rows of COLUMNS), or None when there's no such room."""
    rows = db.execute(ROOM_BOOKINGS, {"room": room, "from": start, "limit": limit}).fetchall()
    if not rows:
        return None
    return [r[1:] for r in rows if r[1] is not None]


def room_bookings(db: psycopg.Connection, room: str, start: datetime, limit: int) -> list[dict] | None:
    """The same, as the REST API shows them."""
    rows = room_booking_rows(db, room, start, limit)
    return None if rows is None else [booking(r) for r in rows]
