-- HLD11: one Postgres, three owners. Each module (and, split up, each service) owns one schema; its role can't
-- even see the others' tables. The monolith's role is a member of all three, as one process with one database.
-- No foreign key crosses a schema: payments and notifications keep a booking's id, not a reference to its row.

CREATE SCHEMA bookings;
CREATE SCHEMA payments;
CREATE SCHEMA notifications;

CREATE TABLE bookings.rooms (
    name        TEXT PRIMARY KEY,
    seats       INTEGER NOT NULL,
    price_cents INTEGER NOT NULL            -- per hour
);

CREATE TABLE bookings.bookings (
    id         BIGSERIAL PRIMARY KEY,
    room       TEXT NOT NULL REFERENCES bookings.rooms (name),
    starts_at  TIMESTAMPTZ NOT NULL,
    hours      INTEGER NOT NULL,
    booked_by  TEXT NOT NULL,
    status     TEXT NOT NULL,               -- new, confirmed, payment_pending, failed
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE payments.payments (
    id           BIGSERIAL PRIMARY KEY,
    booking_id   BIGINT NOT NULL,           -- the booking's id: bookings' table is not ours to reference
    amount_cents INTEGER NOT NULL,
    idem_key     TEXT NOT NULL UNIQUE,      -- one charge per key (episode 5)
    status       TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ON payments.payments (booking_id);

CREATE TABLE notifications.notifications (
    id         BIGSERIAL PRIMARY KEY,
    booking_id BIGINT NOT NULL,
    user_name  TEXT NOT NULL,
    text       TEXT NOT NULL,
    sent_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ON notifications.notifications (booking_id);
CREATE INDEX ON notifications.notifications (user_name);

-- The office: 20 rooms, and 1,000 earlier bookings by 200 people, each paid for and confirmed by a message.
INSERT INTO bookings.rooms
SELECT 'room-' || lpad(i::text, 2, '0'), 4 + (i % 4) * 2, 1000 + (i % 5) * 500
FROM generate_series(1, 20) AS i;

INSERT INTO bookings.bookings (room, starts_at, hours, booked_by, status)
SELECT 'room-' || lpad((1 + i % 20)::text, 2, '0'), timestamptz '2026-11-02 09:00+00' + (i % 400) * interval '1 hour',
       1 + i % 3, 'user-' || lpad((1 + i % 200)::text, 3, '0'), 'confirmed'
FROM generate_series(1, 1000) AS i;

INSERT INTO payments.payments (booking_id, amount_cents, idem_key, status)
SELECT b.id, r.price_cents * b.hours * 118 / 100, 'booking-' || b.id, 'paid'
FROM bookings.bookings b JOIN bookings.rooms r ON r.name = b.room;

INSERT INTO notifications.notifications (booking_id, user_name, text)
SELECT id, booked_by, room || ' is booked' FROM bookings.bookings;

-- One role per owner. Each can reach its own schema only.
CREATE ROLE bookings_svc LOGIN PASSWORD 'hld11-local-only';
CREATE ROLE payments_svc LOGIN PASSWORD 'hld11-local-only';
CREATE ROLE notifications_svc LOGIN PASSWORD 'hld11-local-only';
GRANT USAGE ON SCHEMA bookings TO bookings_svc;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA bookings TO bookings_svc;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA bookings TO bookings_svc;
GRANT USAGE ON SCHEMA payments TO payments_svc;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA payments TO payments_svc;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA payments TO payments_svc;
GRANT USAGE ON SCHEMA notifications TO notifications_svc;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA notifications TO notifications_svc;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA notifications TO notifications_svc;
-- The monolith: one process, one role with all three.
CREATE ROLE monolith LOGIN PASSWORD 'hld11-local-only' IN ROLE bookings_svc, payments_svc, notifications_svc;

ANALYZE;
