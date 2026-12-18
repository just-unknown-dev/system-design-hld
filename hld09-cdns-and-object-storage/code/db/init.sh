#!/bin/sh
# HLD09: two copies of the booking database, with the same rooms and bookings (HLD01's schema, HLD04's busy office).
#   blobs: each user's profile photo in the database itself (a bytea column)
#   keys:  only each photo's name (its key in the object store)
set -e
for db in blobs keys; do
    createdb -U postgres "$db"
    psql -v ON_ERROR_STOP=1 -q -U postgres -d "$db" -f /seed/schema.sql -f /seed/seed.sql -f "/seed/users-$db.sql"
done
