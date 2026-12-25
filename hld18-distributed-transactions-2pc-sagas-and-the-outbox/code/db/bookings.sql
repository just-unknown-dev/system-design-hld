-- HLD18: the bookings service's own database (Postgres A). HLD01's rooms and overlap rule, plus what this episode
-- needs: a booking's status (a saga holds it 'pending' until the deposit is taken), the outbox, the saga log and
-- the two-phase-commit coordinator's decision log.
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE rooms (
    name      TEXT PRIMARY KEY,
    capacity  INTEGER NOT NULL CHECK (capacity > 0)
);
-- HLD01's two rooms, and 100 more for the long runs (room-001 … room-100)
INSERT INTO rooms VALUES ('4B', 6), ('Atlas', 12);
INSERT INTO rooms SELECT 'room-' || lpad(i::text, 3, '0'), 4 + i % 9 FROM generate_series(1, 100) AS i;

CREATE TABLE bookings (
    id         BIGINT PRIMARY KEY,           -- the booking request's number (request_seq)
    room_name  TEXT NOT NULL REFERENCES rooms (name),
    during     TSRANGE NOT NULL,             -- [start, end)
    booked_by  TEXT NOT NULL,
    status     TEXT NOT NULL CHECK (status IN ('pending', 'confirmed', 'cancelled')),
    -- No two bookings of one room may overlap (HLD01's rule), unless one was cancelled
    EXCLUDE USING gist (room_name WITH =, during WITH &&) WHERE (status <> 'cancelled')
);
CREATE SEQUENCE request_seq;                 -- every booking request gets the next number

-- The transactional outbox: an event is a row, written in the same transaction as the booking.
-- A relay (relay.py) publishes unsent rows to Kafka, then marks them sent.
CREATE TABLE outbox (
    id          BIGSERIAL PRIMARY KEY,
    event_id    TEXT NOT NULL UNIQUE,        -- e.g. booking.created/1234: consumers use it to skip duplicates
    topic       TEXT NOT NULL,
    key         TEXT NOT NULL,
    payload     JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    sent_at     TIMESTAMPTZ
);
CREATE INDEX outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

-- The orchestrated saga's log: one row per booking, written with each step (saga.py)
CREATE TABLE sagas (
    booking_id  BIGINT PRIMARY KEY,
    state       TEXT NOT NULL CHECK (state IN ('deposit', 'done', 'cancelled')),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- The two-phase-commit coordinator's decisions (twopc.py): written before it sends a single COMMIT PREPARED
CREATE TABLE coordinator_log (
    gid       TEXT PRIMARY KEY,
    decision  TEXT NOT NULL CHECK (decision IN ('commit', 'abort')),
    at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Before the change request, the deposit lived in this same database: one transaction did both (twopc.py's baseline)
CREATE TABLE local_deposits (
    booking_id    BIGINT PRIMARY KEY REFERENCES bookings (id),
    amount_cents  INTEGER NOT NULL
);
