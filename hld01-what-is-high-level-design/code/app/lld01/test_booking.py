"""Unit tests: TimeSlot and BookingService on their own, no database."""
import pytest

from booking import RoomUnavailable


def test_overlapping_slots_clash(slot):
    assert slot("10:00", "11:00").overlaps(slot("10:30", "11:30"))


def test_back_to_back_slots_do_not_clash(slot):
    assert not slot("10:00", "11:00").overlaps(slot("11:00", "12:00"))


def test_a_slot_must_end_after_it_starts(slot):
    with pytest.raises(ValueError):
        slot("11:00", "10:00")


def test_double_booking_is_refused(service, slot):
    service.book("4B", slot("10:00", "11:00"), "Ana")
    with pytest.raises(RoomUnavailable):
        service.book("4B", slot("10:30", "11:30"), "Ben")


def test_back_to_back_bookings_are_allowed(service, slot):
    service.book("4B", slot("10:00", "11:00"), "Ana")
    service.book("4B", slot("11:00", "12:00"), "Ben")


def test_only_the_booker_can_cancel(service, slot):
    booking = service.book("4B", slot("10:00", "11:00"), "Ana")
    with pytest.raises(PermissionError):
        service.cancel(booking.id, "Ben")
    service.cancel(booking.id, "Ana")
    service.book("4B", slot("10:00", "11:00"), "Ben")  # free again


def test_free_rooms_checks_seats_and_clashes(service, slot):
    service.book("Atlas", slot("10:00", "11:00"), "Ana")
    free = service.free_rooms(slot("10:30", "11:00"), people=4)
    assert [room.name for room in free] == ["4B"]
    assert service.free_rooms(slot("10:30", "11:00"), people=8) == []
