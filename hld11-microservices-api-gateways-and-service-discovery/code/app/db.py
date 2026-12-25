"""One Postgres connection per worker thread, opened on first use.

DATABASE_URL names the role: as services, each one logs in with its own role, which can only reach its own schema
(db/init.sql: bookings_svc, payments_svc, notifications_svc); the monolith logs in as `monolith`, a member of all three.
"""
import os
import threading

import psycopg

_local = threading.local()


def conn() -> psycopg.Connection:
    c = getattr(_local, "conn", None)
    if c is None or c.closed:
        c = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
        _local.conn = c
    return c


def rows(sql: str, args: tuple = ()) -> list[tuple]:
    return conn().execute(sql, args).fetchall()


def one(sql: str, args: tuple = ()) -> tuple | None:
    return conn().execute(sql, args).fetchone()
