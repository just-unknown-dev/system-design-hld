"""How many bytes does one booking really take? Insert 100,000 bookings into HLD01's schema, then ask Postgres.

100 rooms (HLD01's 4B and Atlas, plus 98 more), one-hour bookings from 9:00 to 17:00, booked by user IDs like
"user00042". Prints the table, its indexes and the total, per booking.
"""
import json
import os
from datetime import datetime, timedelta

import psycopg

URL = os.environ["DATABASE_URL"]
N = 100_000
EXTRA_ROOMS = [(f"R{i:03d}", 8) for i in range(1, 99)]

with psycopg.connect(URL, autocommit=True) as db:
    db.execute("TRUNCATE bookings RESTART IDENTITY")
    db.execute("DELETE FROM rooms WHERE name NOT IN ('4B', 'Atlas')")
    with db.cursor() as cur:
        cur.executemany("INSERT INTO rooms VALUES (%s, %s)", EXTRA_ROOMS)
    rooms = [r[0] for r in db.execute("SELECT name FROM rooms ORDER BY name")]
    day0 = datetime(2027, 1, 4, 9)
    with db.cursor() as cur, cur.copy("COPY bookings (room_name, during, booked_by) FROM STDIN") as copy:
        for i in range(N):
            slot, room = divmod(i, len(rooms))
            day, hour = divmod(slot, 8)
            start = day0 + timedelta(days=day, hours=hour)
            copy.write_row((rooms[room], f"[{start:%Y-%m-%d %H:%M}, {start + timedelta(hours=1):%Y-%m-%d %H:%M})", f"user{i % 50_000:05d}"))
    db.execute("VACUUM ANALYZE bookings")
    q = lambda sql: db.execute(sql).fetchone()[0]
    out = {
        "rows": q("SELECT count(*) FROM bookings"),
        "rooms": len(rooms),
        "tableBytes": q("SELECT pg_relation_size('bookings')"),
        "indexBytes": q("SELECT pg_indexes_size('bookings')"),
        "totalBytes": q("SELECT pg_total_relation_size('bookings')"),
        "avgRowDataBytes": float(q("SELECT avg(pg_column_size(b.*)) FROM bookings b")),
        "indexes": dict(db.execute(
            "SELECT indexrelid::regclass::text, pg_relation_size(indexrelid) FROM pg_index WHERE indrelid = 'bookings'::regclass ORDER BY 1").fetchall()),
        "postgres": q("SHOW server_version"),
    }

per = lambda k: out[k] / out["rows"]
print(f"{out['rows']:,} bookings in {out['rooms']} rooms (PostgreSQL {out['postgres']})")
print(f"  one row's data      {out['avgRowDataBytes']:.0f} B on average")
print(f"  the table           {out['tableBytes']:,} B = {per('tableBytes'):.0f} B per booking")
for name, size in out["indexes"].items():
    print(f"  index {name:<24} {size:,} B = {size / out['rows']:.0f} B per booking")
print(f"  all indexes         {out['indexBytes']:,} B = {per('indexBytes'):.0f} B per booking")
print(f"  total               {out['totalBytes']:,} B = {per('totalBytes'):.0f} B per booking")
with open("/runs/storage.json", "w") as f:
    json.dump(out, f, indent=1)
