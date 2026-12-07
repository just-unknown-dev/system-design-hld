"""Integration tests: the table schema in a real SQLite database."""
import sqlite3

import pytest

CLASH = """SELECT id FROM bookings
           WHERE room_name = :room
             AND starts_at < :end AND :start < ends_at"""


def test_the_clash_query_finds_an_overlap(db):
    new = {"room": "4B", "start": "2026-11-09T10:30", "end": "2026-11-09T11:30"}
    assert db.execute(CLASH, new).fetchall() == [(1,)]


def test_back_to_back_is_not_a_clash_in_sql_either(db):
    new = {"room": "4B", "start": "2026-11-09T11:00", "end": "2026-11-09T12:00"}
    assert db.execute(CLASH, new).fetchall() == []


def test_the_database_rejects_a_backwards_booking(db):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute("INSERT INTO bookings (room_name, starts_at, ends_at, booked_by)"
                   " VALUES ('4B', '2026-11-09T11:00', '2026-11-09T10:00', 'Ben')")


def test_the_database_rejects_an_unknown_room(db):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute("INSERT INTO bookings (room_name, starts_at, ends_at, booked_by)"
                   " VALUES ('9Z', '2026-11-09T10:00', '2026-11-09T11:00', 'Ben')")
