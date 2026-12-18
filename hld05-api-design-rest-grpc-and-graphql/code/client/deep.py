"""HLD05: how long one page takes, deeper and deeper into a big feed: offset vs cursor.

First a million more bookings go into the database (made by SQL, older than the office's own), then ANALYZE.
For each page number, the same 20 rows are fetched two ways through the API, on one kept-open connection:
    offset   GET /v1/bookings?limit=20&offset=(page - 1) * 20   Postgres reads offset + 20 rows and throws `offset` away
    cursor   GET /v1/bookings?limit=20&cursor=…                  Postgres jumps to the cursor in the index, reads 20
Each measurement is 11 timed calls (after 1 warm-up); its median counts. The whole set of pages runs ROUNDS times,
the rounds interleaved (the order of pages and of the two methods flips each round), because a laptop pauses now and
then. Both methods must return exactly the same 20 rows. EXPLAIN ANALYZE of the deepest page is saved too.
    python deep.py
"""
import base64
import http.client
import json
import time

from common import API, db, now, save, summary_ms

PAGES = (1, 10, 100, 1_000, 10_000, 50_000)
ROUNDS, CALLS = 5, 11
BIG = 1_000_000

with db() as d:
    t0 = time.time()
    for part in range(10):  # 10 inserts of 100,000 rows: 100 rooms x 10,000 half-hour slots, from June 2027
        d.execute("""
            WITH r AS (SELECT array_agg(name ORDER BY name) AS names FROM rooms)
            INSERT INTO bookings (room_name, during, booked_by, title, created_at)
            SELECT r.names[1 + n %% 100],
                   tsrange(timestamp '2027-06-01' + (n / 100) * interval '30 minutes',
                           timestamp '2027-06-01' + (n / 100 + 1) * interval '30 minutes'),
                   'archive', 'Standup', timestamptz '2026-11-01 00:00+00' + n * interval '1 second'
            FROM r, generate_series(%s, %s) AS n""", (part * BIG // 10, (part + 1) * BIG // 10 - 1))
    d.execute("ANALYZE bookings")
    total = d.execute("SELECT count(*) FROM bookings").fetchone()[0]
    load_s = round(time.time() - t0, 1)
print(f"{total} bookings ({load_s} s to add {BIG})", flush=True)

conn = http.client.HTTPConnection(*API, timeout=60)


def get(path: str) -> tuple[int, dict]:
    t = time.perf_counter_ns()
    conn.request("GET", path)
    r = conn.getresponse()
    body = json.loads(r.read())
    return time.perf_counter_ns() - t, body


# The cursor that leads to each page: the next_cursor of the page before it (made by the API, opaque to us).
cursors = {1: None}
for page in PAGES[1:]:
    _, body = get(f"/v1/bookings?limit=20&offset={(page - 2) * 20}")
    cursors[page] = body["next_cursor"]


def path(method: str, page: int) -> str:
    if method == "offset":
        return f"/v1/bookings?limit=20&offset={(page - 1) * 20}"
    return "/v1/bookings?limit=20" + (f"&cursor={cursors[page]}" if cursors[page] else "")


rounds = []
for rnd in range(1, ROUNDS + 1):
    order = PAGES if rnd % 2 else tuple(reversed(PAGES))
    this = {"round": rnd, "pages": {}}
    for page in order:
        methods = ("offset", "cursor") if (rnd + page) % 2 else ("cursor", "offset")
        res = {}
        for m in methods:
            _, body = get(path(m, page))  # warm-up
            ids = [b["id"] for b in body["bookings"]]
            res[m] = {**summary_ms([get(path(m, page))[0] for _ in range(CALLS)]), "ids": ids}
        assert res["offset"]["ids"] == res["cursor"]["ids"], f"page {page}: offset and cursor disagree"
        this["pages"][page] = {m: {k: v for k, v in res[m].items() if k != "ids"} for m in res}
        print(f"round {rnd} page {page}: offset {res['offset']['medMs']} ms, cursor {res['cursor']['medMs']} ms", flush=True)
    rounds.append(this)
conn.close()

# What Postgres does for the deepest page, both ways
deepest = PAGES[-1]
created_at, id_ = json.loads(base64.urlsafe_b64decode(cursors[deepest] + "=" * (-len(cursors[deepest]) % 4)))
COLUMNS = "b.id, b.room_name, b.title, lower(b.during), upper(b.during), b.booked_by, b.created_at"  # the API's SQL (db.py)
with db() as d:
    plan_offset = [r[0] for r in d.execute(
        f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT {COLUMNS} FROM bookings AS b"
        " ORDER BY b.created_at DESC, b.id DESC LIMIT %s OFFSET %s", (20, (deepest - 1) * 20))]
    plan_cursor = [r[0] for r in d.execute(
        f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT {COLUMNS} FROM bookings AS b"
        " WHERE (b.created_at, b.id) < (%s::timestamptz, %s) ORDER BY b.created_at DESC, b.id DESC LIMIT %s", (created_at, id_, 20))]

save("deep/pages.json", {"when": now(), "rows": total, "added": BIG, "loadSeconds": load_s, "pageSize": 20,
                         "pages": list(PAGES), "rounds": rounds, "callsPerMeasurement": CALLS,
                         "explain": {"page": deepest, "offset": plan_offset, "cursor": plan_cursor}})
