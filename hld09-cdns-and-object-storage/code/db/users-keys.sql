-- HLD09, the usual way: the photo lives in the object store; the row keeps its name.
CREATE TABLE users (
    id         INTEGER PRIMARY KEY,
    name       TEXT NOT NULL,
    photo_key  TEXT       -- e.g. avatars/42/3f9a0c1e6b2d4a85.png (about 40 bytes)
);
