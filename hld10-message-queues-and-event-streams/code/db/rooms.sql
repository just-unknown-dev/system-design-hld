-- HLD10: 100 more rooms for the morning burst (room-001 ... room-100), on HLD01's schema (rooms + bookings,
-- where Postgres refuses two overlapping bookings of one room).
INSERT INTO rooms (name, capacity)
SELECT 'room-' || lpad(n::text, 3, '0'), 8 FROM generate_series(1, 100) AS n;
