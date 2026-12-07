"""Meeting-room booking, version 1: the LLD01 example."""
import threading
from dataclasses import dataclass
from datetime import datetime
from itertools import count


@dataclass(frozen=True)
class TimeSlot:
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise ValueError("a slot must end after it starts")

    def overlaps(self, other: TimeSlot) -> bool:
        return self.start < other.end and other.start < self.end


@dataclass(frozen=True)
class Room:
    name: str
    capacity: int


@dataclass(frozen=True)
class Booking:
    id: int
    room: Room
    slot: TimeSlot
    booked_by: str

    def can_cancel(self, person: str) -> bool:
        return person == self.booked_by


class RoomUnavailable(Exception):
    """The room is already booked for part of that slot."""


class BookingService:
    def __init__(self, rooms: list[Room]) -> None:
        self._rooms = {room.name: room for room in rooms}
        self._bookings: dict[int, Booking] = {}
        self._ids = count(1)
        self._lock = threading.Lock()

    def book(self, room_name: str, slot: TimeSlot, person: str) -> Booking:
        with self._lock:
            room = self._rooms[room_name]
            if not self._is_free(room, slot):
                raise RoomUnavailable(f"{room_name} is already booked")
            booking = Booking(next(self._ids), room, slot, person)
            self._bookings[booking.id] = booking
            return booking

    def cancel(self, booking_id: int, person: str) -> None:
        with self._lock:
            booking = self._bookings[booking_id]
            if not booking.can_cancel(person):
                raise PermissionError(f"{person} can't cancel this")
            del self._bookings[booking_id]

    def free_rooms(self, slot: TimeSlot, people: int) -> list[Room]:
        with self._lock:
            return [room for room in self._rooms.values()
                    if room.capacity >= people
                    and self._is_free(room, slot)]

    def _is_free(self, room: Room, slot: TimeSlot) -> bool:
        return not any(b.room == room and b.slot.overlaps(slot)
                       for b in self._bookings.values())
