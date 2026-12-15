-- HLD04: a busy office, so the week view has real work to do. HLD01's 2 rooms plus 98 more (100 in all), and about
-- half of every room's working hours booked for the five weeks from 2 November 2026. The same rows every time.
INSERT INTO rooms
SELECT 'room-' || lpad(n::text, 3, '0'), 4 + (n % 5) * 4
FROM generate_series(1, 98) AS n;

INSERT INTO bookings (room_name, during, booked_by)
SELECT r.name, tsrange(t, t + interval '1 hour'), 'seed'
FROM rooms AS r,
     generate_series(timestamp '2026-11-02 09:00', timestamp '2026-12-04 16:00', interval '1 hour') AS t
WHERE extract(isodow FROM t) <= 5
  AND extract(hour FROM t) BETWEEN 9 AND 16
  AND hashtext(r.name || t::text) % 2 = 0;

ANALYZE;
