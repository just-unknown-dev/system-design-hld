CREATE TABLE rooms (
    name      TEXT PRIMARY KEY,
    capacity  INTEGER NOT NULL CHECK (capacity > 0)
);

CREATE TABLE bookings (
    id         INTEGER PRIMARY KEY,
    room_name  TEXT NOT NULL REFERENCES rooms (name),
    starts_at  TEXT NOT NULL,  -- ISO 8601: 2026-11-09T10:00
    ends_at    TEXT NOT NULL,
    booked_by  TEXT NOT NULL,
    CHECK (ends_at > starts_at)
);

CREATE INDEX bookings_by_room ON bookings (room_name, starts_at);
