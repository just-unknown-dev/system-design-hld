-- HLD05: HLD01's tables (rooms, bookings with the EXCLUDE rule), made ready for a public API.

-- A booking gets a title, and the moment it was made: the feed shows the newest first.
ALTER TABLE bookings
    ADD COLUMN title      TEXT NOT NULL DEFAULT 'Meeting',
    ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();
CREATE INDEX bookings_feed ON bookings (created_at, id);                 -- the feed, read backwards: newest first
CREATE INDEX bookings_room_time ON bookings (room_name, lower(during));  -- a room's bookings in time order

-- Catering for a meeting (lunch, coffee), charged to the team. Two orders for one meeting can both be real,
-- so nothing in the data can tell a retry's duplicate from a second order.
CREATE TABLE orders (
    id           SERIAL PRIMARY KEY,
    booking_id   INTEGER NOT NULL REFERENCES bookings (id) ON DELETE CASCADE,
    item         TEXT NOT NULL,
    amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX orders_booking ON orders (booking_id);

-- Idempotency keys (app/idempotency.py): one row per key; a retry with the same key gets the stored answer.
CREATE TABLE idempotency_keys (
    key         TEXT PRIMARY KEY,                    -- unique: only one request can claim a key
    fingerprint TEXT NOT NULL,                       -- what the request asked for: one key, one request
    state       TEXT NOT NULL DEFAULT 'started',     -- 'started' while the first try runs, then 'done'
    status      INTEGER,                             -- the stored answer: status, headers, body
    headers     JSONB,
    body        TEXT,
    claimed_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Postgres's own count of the queries it ran (for the GraphQL N + 1 comparison).
CREATE EXTENSION pg_stat_statements;
