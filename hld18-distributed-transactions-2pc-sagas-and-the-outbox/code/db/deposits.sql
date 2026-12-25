-- HLD18: the deposits service's own database (Postgres B). The bookings service can't reach in here: it asks the
-- deposits service (HTTP, deposits_api.py) or sends it an event (Kafka, consumer.py).
CREATE TABLE deposits (
    id            BIGSERIAL PRIMARY KEY,
    booking_id    BIGINT NOT NULL,
    amount_cents  INTEGER NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('taken', 'declined')),
    idem_key      TEXT UNIQUE,              -- the caller's idempotency key (HTTP; NULL for Kafka consumers)
    event_id      TEXT,                     -- the event that asked for it (Kafka consumers)
    kafka_offset  BIGINT,                   -- where the consumer read that event: tells a redelivery from a duplicate
    taken_by      TEXT NOT NULL,            -- which caller or consumer took it
    at            TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX deposits_booking ON deposits (booking_id);

-- An idempotent consumer's memory: the events it has already handled, written in the same transaction as the effect
CREATE TABLE processed_events (
    consumer  TEXT NOT NULL,
    event_id  TEXT NOT NULL,
    PRIMARY KEY (consumer, event_id)
);

-- The deposits service's own outbox (the choreographed saga: it answers with an event)
CREATE TABLE outbox (
    id          BIGSERIAL PRIMARY KEY,
    event_id    TEXT NOT NULL UNIQUE,
    topic       TEXT NOT NULL,
    key         TEXT NOT NULL,
    payload     JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    sent_at     TIMESTAMPTZ
);
CREATE INDEX outbox_unsent ON outbox (id) WHERE sent_at IS NULL;
