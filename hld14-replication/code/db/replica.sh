#!/bin/sh
# HLD14: a streaming replica (a "hot standby"). On its first start it copies the whole primary with pg_basebackup
# (-R: start as a standby that follows the primary; -C -S: a replication slot, so the primary keeps every change
# until this replica has it), then runs Postgres in recovery: it receives the primary's write-ahead log (WAL) as it's
# written, replays it, and answers read-only queries meanwhile.
#   NAME      this replica's name (the primary sees it in pg_stat_replication and synchronous_standby_names)
#   UPSTREAM  where its changes come from: `primary`, or `link` (the same primary, 25 ms away)
set -e
if [ ! -s "$PGDATA/PG_VERSION" ]; then
	until pg_isready -h primary -U replicator -d booking -q; do sleep 0.5; done
	mkdir -p "$PGDATA" && chown postgres "$PGDATA" && chmod 700 "$PGDATA"
	su-exec postgres pg_basebackup -h primary -U replicator -D "$PGDATA" -X stream -R -C -S "$NAME"
	# Where to stream from, and under which name (this line wins over the one pg_basebackup -R wrote)
	echo "primary_conninfo = 'host=$UPSTREAM port=5432 user=replicator password=$PGPASSWORD application_name=$NAME'" \
		>> "$PGDATA/postgresql.auto.conf"
fi
exec su-exec postgres postgres -c hot_standby=on
