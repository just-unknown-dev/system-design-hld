-- HLD05: an office's bookings, the same rows every time. HLD01's 2 rooms plus 98 more (100 in all); about a third of
-- every room's working hours booked for the four weeks from Monday 14 December 2026, each with a title, a person and
-- the moment it was booked (one every 7 seconds from 1 December, in a shuffled order). Ids follow that order.
INSERT INTO rooms
SELECT 'room-' || lpad(n::text, 3, '0'), 4 + (n % 5) * 4
FROM generate_series(1, 98) AS n;

INSERT INTO bookings (room_name, during, booked_by, title, created_at)
SELECT name, tsrange(t, t + interval '1 hour'), who, what,
       timestamptz '2026-12-01 08:00+00' + row_number() OVER (ORDER BY h, name, t) * interval '7 seconds'
FROM (
    SELECT r.name, t,
           abs(hashtext(r.name || t::text)::bigint) AS h,
           (ARRAY['ana', 'ben', 'chen', 'dara', 'eli', 'farah', 'gus', 'hana'])[1 + abs(hashtext(t::text || r.name)::bigint) % 8] AS who,
           (ARRAY['Standup', 'Design review', '1:1', 'Sprint planning', 'Interview', 'Retro', 'Customer call',
                  'Lunch and learn', 'Budget review', 'Onboarding'])[1 + abs(hashtext(r.name || 'title' || t::text)::bigint) % 10] AS what
    FROM rooms AS r,
         generate_series(timestamp '2026-12-14 09:00', timestamp '2027-01-08 16:00', interval '1 hour') AS t
    WHERE extract(isodow FROM t) <= 5
      AND extract(hour FROM t) BETWEEN 9 AND 16
) AS slots
WHERE h % 3 = 0
ORDER BY h, name, t;

ANALYZE;
