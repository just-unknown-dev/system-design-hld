-- HLD09, the naive way: the photo's bytes in the database row.
CREATE TABLE users (
    id     INTEGER PRIMARY KEY,
    name   TEXT NOT NULL,
    photo  BYTEA          -- the whole image file, about 200 KB
);
