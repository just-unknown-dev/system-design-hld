# HLD19 · Search: Inverted Indexes at Scale · code

The office's **bookings** (a million of them, each with a title and some notes) and a **search box**. First the naive way: Postgres `LIKE '%meeting%'`, which has to read every row. Then the idea behind every search engine, built by hand: a **tiny inverted index in plain Python** (a tokenizer, a small Porter-style stemmer, postings lists, **BM25** ranking). Then the real thing: the same bookings in **OpenSearch** (Lucene inside), timed against `LIKE` and `ILIKE`; the change request **"Searching 'meeting' must also find 'Meetings'"** counted exactly; why the top hit is the top hit (BM25's own explanation); **keeping the index in sync** with the database through an outbox table, a trigger and `LISTEN/NOTIFY` (how long until a new booking is searchable, and what happens when the sync worker goes down); and **shards and replicas** on one node. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/docs.py` | The bookings, made up from a fixed seed (19): titles like "Weekly payments sync" or "Interview: QA engineer, round 2", and 0–3 sentences of notes ("Follow-up from last week's meeting."). The same bookings every time, for every engine |
| `app/tiny_index.py` | The tiny inverted index, standard library only: `tokens()` (split, lowercase, drop Lucene's English stop words, stem), `stem()` (step 1 of Porter's 1980 algorithm: plurals, -ed, -ing, y → i), `Index.add()` (postings: booking ids and counts per term), `Index.search()` (BM25, computed the way Lucene does: k1 = 1.2, b = 0.75), `save()` (the postings as d-gaps in varints). Run alone, it builds over the bookings and saves its sizes, the top hits of a few queries and how long a search takes |
| `app/opensearch.py` | Talking to OpenSearch with `http.client` (no client package), and `doc()`: a booking as OpenSearch stores it (title and notes searched as one `text` field) |
| `app/load.py` | Loads the bookings into Postgres (`COPY`) and OpenSearch (`_bulk`, then refresh and merge into one segment), and makes the smaller copies (the first 125,000 / 250,000 / 500,000) |
| `app/bench.py` | One search at a time, timed on the client: Postgres `LIKE` / `ILIKE` (the number of matches and the first ten) vs OpenSearch's `match` query (the exact number of matches and the ten best by BM25). Rounds interleaved |
| `app/inspect_search.py` | Exact counts: what `LIKE`, `ILIKE` and the english analyzer each find for "meeting" (and every way the bookings write it), "review" inside "preview", "news" stemmed to "new"; OpenSearch's `_analyze` stage by stage; our stemmer vs OpenSearch's on every word; BM25's explanation of the top hits next to our tiny index's |
| `app/shards.py` | The same bookings in an index of 4 primary shards (scatter-gather, profiled per shard); then 1 replica asked for on a single node |
| `app/skip.py` | How much of a postings list OpenSearch really works through: its profile per word (1 and 4 shards, after a warm-up), and, unprofiled, our query timed against the same with `"min_score": 0` (which keeps every match but makes it score and count each one) |
| `app/sync.py` | The sync worker: reads the outbox in order, copies each changed booking into OpenSearch (`_bulk`), then deletes those notes. `MODE=notify` listens to `NOTIFY` alone, without the table; `REFRESH=true` refreshes after each batch |
| `app/probe.py` | Saves new bookings at a steady rate and searches every 20 ms for the ones not seen yet: when does each become searchable? Then checks every one is in OpenSearch with the same title |
| `db/schema.sql`, `db/outbox.sql` | The bookings table; the outbox table and the trigger that fills it and calls `pg_notify` (added after the first full copy, the snapshot) |
| `opensearch/bookings.json` | The index: 1 shard, no replicas, refresh every second, `text` through the built-in `english` analyzer |
| `compose.yaml` | Postgres 16.8 (2 CPUs, 1 GB), OpenSearch 3.10.1 (2 CPUs, 1.5 GB, a 512 MB heap, security off: local only), the tools and the sync worker on HLD03's image (Python 3.14 + psycopg), the tiny index on `python:3.14-slim` |
| `run_experiments.py` | Runs everything on a fresh stack and saves `runs/` (about 30 minutes; `--only env|tiny|search|sync|skip` for one part) |
| `make_hld19_data.py` | Builds the video's data file (`remotion/src/episodes/hld19/hld19Data.ts`) and `output_data_summary.txt` |

The runs in `runs/`:

- `tiny/tiny.json`: the tiny index over the million bookings (alone on the machine): build time, terms, postings, its file size (d-gaps + varints) vs the raw text, our stem of every word, the top 10 of three queries, and each word's search 20 times × 3 rounds.
- `search/load.json`: load times and sizes (Postgres tables, OpenSearch indexes). `stats-*.json`: each container's memory.
- `search/latency.json`: five words from very common to rare ("meeting", "review", "budget", "projector", "interpreter"), each 30 times per round in Postgres (`LIKE`, `ILIKE`) and 200 times in OpenSearch, 3 rounds interleaved; Postgres's `EXPLAIN (ANALYZE, BUFFERS)` once per query shape.
- `search/scale.json`: "meeting" and "interpreter" on the first 125,000 / 250,000 / 500,000 / 1,000,000 bookings: how each engine's time grows.
- `search/inspect.json`: the exact counts, the analyzer's output and the rankings (see `inspect_search.py`).
- `shards/setup.json`, `latency.json`, `replicas.json`: 1 vs 4 primary shards on one node (layout, a profiled search, the same five words), and the cluster's answer when 1 replica is asked for on a single node.
- `skip/profile.json`: OpenSearch's profile for the five words after 100 warm-up searches each (with profiling on, every match is scored, so this shows each shard's share of the work, not the skipping), and the five words timed 100 times × 3 rounds, plain vs `min_score: 0`, unprofiled. `skip/load.json`: that stack's own load.
- `db-encoding.txt`: the database's encoding and collation (UTF8, `en_US.utf8`: why `ILIKE` lowercases every row's text first).
- `sync/<mode>-round-<n>.json` (+ `-worker.jsonl`, `-refreshes.json`): 20 new bookings a second for 30 s, how long until each is searchable, with `refresh_interval` 1 s, 10 s, and a refresh after every batch; 3 rounds interleaved. `sync/outage-{outbox,notify}.json`: the worker stopped for 15 s while bookings keep coming, with the outbox and with `NOTIFY` alone; `-events.json`: Docker's own stop and start times.

Run (Docker with Compose v2; Python 3.10+ on the host; keep the HLD01 and HLD03 folders beside this one, and build the tools' image once: `docker compose build base01`, then `docker compose build base03`):

```
python run_experiments.py
python make_hld19_data.py
```

Try it by hand:

```
docker compose up -d --wait db opensearch
docker compose run --rm tools python load.py --docs 200000 --sizes ""
docker compose run --rm tools python bench.py --name try --targets pg-like:bookings,os:bookings --words meeting --rounds 1
docker compose run --rm tiny python tiny_index.py --docs 200000 --out /runs
docker compose exec opensearch curl -s -H "Content-Type: application/json" localhost:9200/_analyze -d "{\"analyzer\": \"english\", \"text\": \"Weekly Meetings\"}"
docker compose exec -T db psql -U postgres -d booking < db/outbox.sql
docker compose --profile sync up -d sync
docker compose run --rm tools python probe.py --name try-sync --seconds 10
docker compose down -v
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/environment.txt`). The numbers show the shape, not production scale: a million short bookings fit in memory on one node; real search clusters hold billions of documents on many machines. Timings change from run to run and machine to machine; quote the saved run. OpenSearch's index here is merged into one segment per shard after loading (a read-mostly index), so every run searches the same files. OpenSearch sends a `TASK_RESOURCE_USAGE` header for every batch of a `_reindex`, more than Python's `http.client` accepts by default (100), so `app/opensearch.py` raises that limit and counts unusual headers.
