-- HLD13: the booking service's tables in Postgres. Loaded by app/load.py (tables first, then the rows, then the
-- rules and indexes below the line, which is faster than checking every row as it arrives).
CREATE EXTENSION IF NOT EXISTS btree_gist;   -- lets one GiST index mix an equality (room_id) and a range (during)
CREATE EXTENSION IF NOT EXISTS pageinspect;  -- to look inside a B-tree (how many levels deep it is)

CREATE TABLE rooms (
    id        INTEGER PRIMARY KEY,
    name      TEXT NOT NULL UNIQUE,
    floor     INTEGER NOT NULL,
    capacity  INTEGER NOT NULL CHECK (capacity > 0)
);

CREATE TABLE users (
    id    INTEGER PRIMARY KEY,
    name  TEXT NOT NULL,
    team  TEXT NOT NULL
);

CREATE TABLE bookings (
    id       BIGINT PRIMARY KEY,
    room_id  INTEGER NOT NULL REFERENCES rooms (id),
    user_id  INTEGER NOT NULL REFERENCES users (id),
    during   TSRANGE NOT NULL,          -- [start, end): back to back is fine
    title    TEXT NOT NULL
);

-- A booking's payment (the ACID test): a whole number of cents, or nothing.
CREATE TABLE payments (
    booking_id  BIGINT PRIMARY KEY REFERENCES bookings (id),
    cents       INTEGER NOT NULL CHECK (cents > 0)
);

-- ---- after the rows are in ----
-- No two bookings of one room may overlap (HLD01's rule). Its GiST index also answers "which rooms are busy then?"
ALTER TABLE bookings ADD CONSTRAINT no_overlap EXCLUDE USING gist (room_id WITH =, during WITH &&);
-- A user's bookings, newest first
CREATE INDEX bookings_user_start ON bookings (user_id, lower(during));
ANALYZE;
