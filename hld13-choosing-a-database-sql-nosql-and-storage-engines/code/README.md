# HLD13 · Choosing a Database: SQL, NoSQL & Storage Engines · code

The booking service's data at company scale (1,000 rooms, 20,000 people, a year of bookings: just over a million, `app/data.py`, seeded) loaded into **three databases at once**: **Postgres** (tables, a join, a time range with the no-overlap rule), **MongoDB** (documents, each booking with a copy of its room inside) and **Redis** (keys, plus the extra keys we must build and keep up to date ourselves). Then the same three questions asked of each (this booking by ID; a user's bookings with room details; the rooms free tomorrow 10–11), what a room rename costs when the room is copied into its bookings, a booking and its payment written together when the payment fails (who rolls back), the change request **"search bookings by any word in the title"** (`LIKE '%word%'` vs a GIN full-text index at 10 thousand, 100 thousand and a million rows; MongoDB's regex vs its text index; Redis's search module), what every extra B-tree index costs an insert (rows a second and write-ahead-log bytes), and a small **LSM-tree model** in Python (ours, not a database's). Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/data.py` | The data, seeded: rooms, users, bookings (weekdays 9:00–18:00 in half hours, up to 2 hours long, never overlapping in a room), titles from a few templates (the word `offsite` in about one booking in a thousand) |
| `db/schema.sql` | Postgres: `rooms`, `users`, `bookings` (`during tsrange`), `payments` (`cents int CHECK > 0`); after the rows are in, the no-overlap rule (`EXCLUDE USING gist (room_id WITH =, during WITH &&)`, HLD01's) and an index on `(user_id, lower(during))` |
| `app/load.py` | Loads the same rows into all three (Postgres with `COPY`; MongoDB in batches, each booking with its room's name and floor inside, three indexes and a `$jsonSchema` rule on payments; Redis in pipelines: a hash per booking and room, a sorted set of each user's bookings, a set of busy rooms per half hour). Prints load times and every store's own size count |
| `app/stores.py` | The questions and the writes, one small function per store: `pg_*` (SQL), `mongo_*` (`find`, `aggregate` with `$lookup`, `distinct`), `redis_*` (`HGETALL`, `ZREVRANGEBYSCORE` + pipelines, `SDIFF`; `redis_book` keeps the busy-room sets right with `WATCH` / `MULTI`). A counting connection counts Redis round trips |
| `app/sample.py` | One real booking read back from each store, as each holds it (rows, documents, keys), for the "three shapes" picture |
| `app/patterns.py` | The three questions, one call at a time: first every store's answers compared with Postgres's (200 IDs, 200 users, 50 time windows), then a warm-up, then 3 rounds with the store order rotated; `EXPLAIN (ANALYZE, BUFFERS)` and MongoDB's `executionStats` for one call of each; Redis's commands and round trips per call |
| `app/rename.py` | Renames one room in each store (3 rounds, renamed back after each): rows, documents and keys written |
| `app/acid.py` | A booking and its payment, the payment's amount wrong on purpose (`"25.00"` where whole cents belong): Postgres in one transaction and as two separate writes; MongoDB in a multi-document transaction, as two writes, and as one document; Redis in `MULTI` / `EXEC`. What was saved afterwards |
| `app/search.py` | The change request: tables of the first 10,000 and 100,000 bookings beside the full one, the same GIN index on each (built 3 times), `LIKE '%offsite%'` vs `to_tsvector('english', title) @@ to_tsquery('english', 'offsite')`; MongoDB regex vs text index; Redis Query Engine (`FT.CREATE` / `FT.SEARCH`); every method checked to return the same bookings; 3 rotated rounds; plans |
| `app/btree.py` | B-trees: the levels of two of Postgres's indexes (`pageinspect`'s `bt_metap`) and the pages one lookup touches; then 100,000 rows into a fresh table with 0, 1, 3 or 5 secondary B-tree indexes, or the full-text GIN index, two ways: sent from Python (one `INSERT` per row, 1,000 per transaction) and copied inside Postgres (`INSERT … SELECT`, 1,000 a statement, the client out of the way); rows a second and the write-ahead log per row (`pg_wal_lsn_diff` of the WAL position, plus `pg_stat_wal` records and full-page images after `pg_stat_force_next_flush()`), 3 rotated rounds |
| `app/redis_split.py` | Where Redis's search time goes: the same `FT.SEARCH` returning titles, keys only, or the count only, 3 rounds of 40; our client's time vs Redis's own time a call (`INFO commandstats`) |
| `app/lsm_model.py` | Our LSM-tree model (not a database): a million keys through a 10,000-entry memtable, size-tiered merges of 4 runs, a Bloom filter per run (10 bits a key); entries written (write amplification) and runs searched per read, with and without the filters |
| `compose.yaml` | Postgres 16.8, MongoDB 8.3.18 (a one-member replica set, so transactions work; WiredTiger cache capped at 0.25 GB), Redis 8.12.2 (nothing saved to disk), and the Python driver (HLD03's image + `pymongo`); 2 CPUs and 1 GB each; no ports published |
| `run_experiments.py` | Starts a fresh stack, loads the data, runs everything and saves `runs/` (about 5 minutes, 2 of them loading the data; `--only <group>` for some parts: `env load sample patterns rename search btree acid lsm redis-split`) |
| `make_hld13_data.py` | Builds the video's data file (`remotion/src/episodes/hld13/hld13Data.ts`) and `output_data_summary.txt` |

The runs in `runs/` (timed parts three times, interleaved, the store order rotated, because a laptop pauses now and then; the video shows each one's fastest round by p99, and every round):

- `environment.txt`: versions, settings, row counts. `load/load.json`: load times and sizes (Postgres on disk, MongoDB on disk and before compression, Redis in memory, Redis keys by kind). `sample/sample.json`: one booking from each store.
- `patterns/round-<n>.csv` (every call: question, store, ms), `check.json` (answers that differ from Postgres's: none), `work.json` (plans, documents and keys examined, Redis commands and round trips), `params.json`.
- `rename/rename.json`, `acid/acid.json`, `search/round-<n>.csv` + `search.json` + `redis-split.json`, `btree/btree.json`, `lsm/model.json`; each part's console log as `log.txt`.

Run (Docker with Compose v2; Python 3.10+ on the host; keep the HLD01 and HLD03 folders beside this one and build their images once: `docker compose build base01`, then `docker compose build base03`):

```
python run_experiments.py
python make_hld13_data.py
```

Try it by hand (`up` with `--wait`, then load once, about two minutes):

```
docker compose up -d --wait postgres mongo redis
docker compose run --rm driver python load.py
docker compose exec postgres psql -U postgres -d booking -c "EXPLAIN ANALYZE SELECT id FROM bookings WHERE title LIKE '%offsite%'"
docker compose exec mongo mongosh booking --eval 'db.bookings.findOne()'
docker compose exec redis redis-cli HGETALL booking:1
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/environment.txt`). The numbers show the shape, not production scale: one machine, small containers, one client asking one question at a time, timings that change from run to run and machine to machine; quote the saved run. The LSM numbers are our model's counts, not RocksDB's or Cassandra's. `docker compose down -v` when you're done.
