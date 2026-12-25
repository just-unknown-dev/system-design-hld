#!/bin/sh
# HLD14, the primary's first start (after HLD01's schema and HLD04's busy office are loaded):
#  1. a role that may only copy the database (replication), for the replicas to log in with;
#  2. a line in pg_hba.conf that lets it connect for replication (the image only lets "all" databases in, and a
#     replication connection isn't one of them);
#  3. an index for "my bookings" (every booking of one person), and the table the lag probe writes to.
psql -v ON_ERROR_STOP=1 -U postgres -d booking <<'SQL'
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'hld14-local-only';
CREATE INDEX bookings_by_person ON bookings (booked_by);
CREATE TABLE probe (id bigint PRIMARY KEY, written timestamptz NOT NULL DEFAULT clock_timestamp());
SQL
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
