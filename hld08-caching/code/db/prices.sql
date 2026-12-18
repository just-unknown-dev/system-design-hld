-- HLD08: the 20 paid rooms' prices (room-001 to room-020), which an admin changes; version counts the changes.
-- (HLD01's schema and HLD04's busy office are loaded first: 100 rooms, 10,058 bookings.)
CREATE TABLE prices (
    room_name  TEXT PRIMARY KEY REFERENCES rooms (name),
    cents      INTEGER NOT NULL,           -- the price an hour
    version    INTEGER NOT NULL DEFAULT 1
);
INSERT INTO prices (room_name, cents)
SELECT name, 500 * (1 + capacity / 4) FROM rooms WHERE name BETWEEN 'room-001' AND 'room-020';

-- The database's own count of every query it ran (calls, total time): a second witness besides the app's counter.
CREATE EXTENSION pg_stat_statements;
