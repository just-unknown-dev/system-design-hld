"""Connecting to the four shards, and reading what each one counts about itself."""
import os

import psycopg

HOSTS = os.environ.get("SHARD_HOSTS", "shard-1,shard-2,shard-3,shard-4").split(",")


def dsn(shard: int) -> str:
    password = os.environ.get("PGPASSWORD", "hld15-local-only")
    return f"host={HOSTS[shard]} dbname=booking user=postgres password={password}"


def connect(shard: int) -> psycopg.Connection:
    return psycopg.connect(dsn(shard), autocommit=True)


# The shard's own counters: its container's CPU time (cgroup v2, read through Postgres: the file is the shard's own
# container's) and what Postgres has counted (transactions, rows written and read).
SELF = ("SELECT pg_read_file('/sys/fs/cgroup/cpu.stat'), xact_commit, tup_inserted, tup_returned, tup_fetched "
        "FROM pg_stat_database WHERE datname = current_database()")


def counters(conn: psycopg.Connection) -> dict:
    stat, commits, inserted, returned, fetched = conn.execute(SELF).fetchone()
    usage = next(int(line.split()[1]) for line in stat.splitlines() if line.startswith("usage_usec"))
    return {"cpuS": usage / 1e6, "commits": commits, "inserted": inserted, "returned": returned, "fetched": fetched}


# Which index each query used, and how many entries it read; and whether Postgres analyzed or vacuumed the table on
# its own. Read at the start and the end of a run (a plan that changes mid-run shows up as one index read far more).
TABLE = ("SELECT n_tup_ins, autovacuum_count, autoanalyze_count, seq_scan, seq_tup_read FROM pg_stat_user_tables "
         "WHERE relname = 'bookings'")
INDEXES = "SELECT indexrelname, idx_scan, idx_tup_read FROM pg_stat_user_indexes WHERE relname = 'bookings'"


def table_stats(conn: psycopg.Connection) -> dict:
    ins, av, aa, seq, seq_read = conn.execute(TABLE).fetchone()
    return {"inserted": ins, "autovacuums": av, "autoanalyzes": aa, "seqScans": seq, "seqTupRead": seq_read,
            "indexes": {name: {"scans": n, "entriesRead": read} for name, n, read in conn.execute(INDEXES)}}
