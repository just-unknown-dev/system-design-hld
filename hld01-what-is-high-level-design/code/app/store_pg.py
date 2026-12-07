"""The booking service with its data in Postgres, shared by every copy.

Same methods as LLD01's BookingService (book, free_rooms), so the HTTP layer
doesn't change. The overlap check moves into the database's EXCLUDE rule.
"""
import queue
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg.errors import ExclusionViolation

from booking import Booking, Room, RoomUnavailable, TimeSlot


class SharedBookingService:
    def __init__(self, url: str, connections: int = 8) -> None:
        # A few connections, shared by all of this copy's threads
        # (Postgres allows 100 in total, across every copy).
        self._pool: queue.Queue[psycopg.Connection] = queue.Queue()
        for _ in range(connections):
            self._pool.put(psycopg.connect(url, autocommit=True))

    @contextmanager
    def _db(self) -> Iterator[psycopg.Connection]:
        conn = self._pool.get()  # waits for a free connection
        try:
            yield conn
        finally:
            self._pool.put(conn)

    def book(self, room_name: str, slot: TimeSlot, person: str) -> Booking:
        try:
            with self._db() as db:
                row = db.execute(
                    "INSERT INTO bookings (room_name, during, booked_by)"
                    " VALUES (%s, tsrange(%s, %s), %s)"
                    " RETURNING id, (SELECT capacity FROM rooms WHERE name = %s)",
                    (room_name, slot.start, slot.end, person, room_name),
                ).fetchone()
        except ExclusionViolation:
            raise RoomUnavailable(f"{room_name} is already booked") from None
        assert row is not None
        return Booking(row[0], Room(room_name, row[1]), slot, person)

    def free_rooms(self, slot: TimeSlot, people: int) -> list[Room]:
        with self._db() as db:
            rows = db.execute(
                "SELECT name, capacity FROM rooms r"
                " WHERE capacity >= %s AND NOT EXISTS ("
                "   SELECT 1 FROM bookings b"
                "   WHERE b.room_name = r.name AND b.during && tsrange(%s, %s))"
                " ORDER BY name",
                (people, slot.start, slot.end),
            ).fetchall()
        return [Room(name, capacity) for name, capacity in rows]
