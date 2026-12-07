import sqlite3
from datetime import datetime
from pathlib import Path

import pytest

from booking import BookingService, Room, TimeSlot

SCHEMA = Path(__file__).with_name("schema.sql").read_text()


@pytest.fixture
def slot():
    """slot("10:00", "11:00") -> a TimeSlot on 9 November 2026."""
    def make(start: str, end: str) -> TimeSlot:
        day = "2026-11-09"
        return TimeSlot(datetime.fromisoformat(f"{day}T{start}"),
                        datetime.fromisoformat(f"{day}T{end}"))
    return make


@pytest.fixture
def service() -> BookingService:
    return BookingService([Room("4B", 6), Room("Atlas", 12)])


@pytest.fixture
def db():
    """A real SQLite database (in memory) with the schema and one booking."""
    db = sqlite3.connect(":memory:")
    db.execute("PRAGMA foreign_keys = ON")
    db.executescript(SCHEMA)
    db.execute("INSERT INTO rooms VALUES ('4B', 6)")
    db.execute("INSERT INTO bookings (room_name, starts_at, ends_at, booked_by)"
               " VALUES ('4B', '2026-11-09T10:00', '2026-11-09T11:00', 'Ana')")
    yield db
    db.close()
