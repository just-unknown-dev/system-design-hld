-- HLD15: the same table on every shard. Each shard holds some of the bookings; the app's router
-- (app/router.py) decides which. Nothing here knows that other shards exist.
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE bookings (
    id         BIGINT PRIMARY KEY,           -- made by the app, unique across all shards
    customer   INTEGER NOT NULL,             -- the company that booked (one of 1,000 customers)
    room       INTEGER NOT NULL,             -- one of that company's rooms
    during     TSRANGE NOT NULL,             -- [start, end), as in HLD01
    booked_by  TEXT NOT NULL,
    -- HLD01's rule: no two bookings of one room may overlap. A shard can only check the rows it holds,
    -- so the rule holds only if every booking of a room lives on the same shard.
    EXCLUDE USING gist (customer WITH =, room WITH =, during WITH &&)
);

-- "This company's bookings this week", in time order
CREATE INDEX bookings_customer_start ON bookings (customer, lower(during));
-- "This room's bookings on this day"
CREATE INDEX bookings_room_start ON bookings (customer, room, lower(during));
