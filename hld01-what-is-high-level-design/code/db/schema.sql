-- HLD01: the shared database every copy of the booking service talks to.
-- Same rooms and the same overlap rule as LLD01, but the database is now the referee.
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE rooms (
    name      TEXT PRIMARY KEY,
    capacity  INTEGER NOT NULL CHECK (capacity > 0)
);

CREATE TABLE bookings (
    id         SERIAL PRIMARY KEY,
    room_name  TEXT NOT NULL REFERENCES rooms (name),
    during     TSRANGE NOT NULL,  -- [start, end): back to back is fine
    booked_by  TEXT NOT NULL,
    -- No two bookings of one room may overlap, whichever copy sends them.
    EXCLUDE USING gist (
        room_name WITH =,
        during WITH &&
    )
);

INSERT INTO rooms VALUES ('4B', 6), ('Atlas', 12);
