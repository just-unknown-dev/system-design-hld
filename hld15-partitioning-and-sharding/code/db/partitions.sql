-- HLD15: partitioning inside ONE server, with Postgres's own declarative partitioning, to compare with sharding.
-- Run on a shard that holds all 200,000 bookings (seed.py --strategy one). One table, four partitions by a hash of
-- the customer; a query that names the customer reads one partition ("partition pruning"). Then it's dropped.
CREATE TABLE bookings_parted (id BIGINT, customer INTEGER, room INTEGER, during TSRANGE, booked_by TEXT)
    PARTITION BY HASH (customer);
CREATE TABLE bookings_parted_1 PARTITION OF bookings_parted FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE bookings_parted_2 PARTITION OF bookings_parted FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE bookings_parted_3 PARTITION OF bookings_parted FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE bookings_parted_4 PARTITION OF bookings_parted FOR VALUES WITH (MODULUS 4, REMAINDER 3);
INSERT INTO bookings_parted SELECT id, customer, room, during, booked_by FROM bookings;
CREATE INDEX ON bookings_parted (customer, lower(during));
ANALYZE bookings_parted;
SELECT tableoid::regclass AS partition, count(*) AS bookings FROM bookings_parted GROUP BY 1 ORDER BY 1;
EXPLAIN (COSTS OFF) SELECT * FROM bookings_parted
    WHERE customer = 42 AND lower(during) >= '2026-11-02' AND lower(during) < '2026-11-09';
EXPLAIN (COSTS OFF) SELECT count(*) FROM bookings_parted
    WHERE lower(during) >= '2026-11-02' AND lower(during) < '2026-11-09';
DROP TABLE bookings_parted;
