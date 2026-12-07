"""Integration tests: the shared store against the real Postgres from compose.yaml."""
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import psycopg
import pytest

from booking import RoomUnavailable, TimeSlot
from store_pg import SharedBookingService

URL = os.environ["DATABASE_URL"]


def copy() -> SharedBookingService:
    """One more copy of the service (a small pool: the tests make several)."""
    return SharedBookingService(URL, connections=4)


def slot(start: str, end: str) -> TimeSlot:
    day = "2026-11-09"
    return TimeSlot(datetime.fromisoformat(f"{day}T{start}"),
                    datetime.fromisoformat(f"{day}T{end}"))


@pytest.fixture(autouse=True)
def empty_bookings():
    with psycopg.connect(URL, autocommit=True) as db:
        db.execute("TRUNCATE bookings RESTART IDENTITY")


def test_double_booking_is_refused_across_copies():
    copy_1, copy_2 = copy(), copy()
    copy_1.book("4B", slot("10:00", "11:00"), "Ana")
    with pytest.raises(RoomUnavailable):
        copy_2.book("4B", slot("10:30", "11:30"), "Ben")


def test_back_to_back_bookings_are_allowed():
    copies = copy(), copy()
    copies[0].book("4B", slot("10:00", "11:00"), "Ana")
    copies[1].book("4B", slot("11:00", "12:00"), "Ben")


def test_free_rooms_sees_bookings_from_every_copy():
    copy_1, copy_2 = copy(), copy()
    copy_1.book("Atlas", slot("10:00", "11:00"), "Ana")
    free = copy_2.free_rooms(slot("10:30", "11:30"), people=4)
    assert [room.name for room in free] == ["4B"]


def test_thirty_requests_at_once_one_booking():
    copies = [copy() for _ in range(3)]

    def attempt(i: int) -> bool:
        try:
            copies[i % 3].book("4B", slot("10:00", "11:00"), f"person {i}")
            return True
        except RoomUnavailable:
            return False

    with ThreadPoolExecutor(max_workers=30) as pool:
        won = list(pool.map(attempt, range(30)))
    assert won.count(True) == 1
