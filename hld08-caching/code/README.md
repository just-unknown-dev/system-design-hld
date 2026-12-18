# HLD08 · Caching · code

HLD04's **day view** (which of the office's 100 rooms are free in each hour of a day: one Postgres query over 10,058 bookings), its five-day sibling **this week's view**, and the **paid rooms' prices**, with **Redis** in front of **Postgres**. First the plain win: the same load on Postgres alone and through a cache-aside cache. Then everything that goes wrong: a hot key that expires and sends a burst of identical queries to the database (a **cache stampede**, counted) and the fixes (a lock so one request rebuilds, serving the old answer meanwhile, early refresh, TTL jitter, a local copy of a hot key); the change request **"prices must update within one second"** (how stale readers' prices really are with a long TTL, a 1-second TTL, delete-on-write, write-through, and a lease); the race that puts an old price back after a delete (counted under stress); and what Redis keeps when it runs out of memory (LRU vs LFU). Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/patterns.py` | The caching patterns, one small function each: `cache_aside`, `single_flight` (a Redis lock: `SET … NX PX`), `serve_stale`, `early_refresh` (probabilistic early expiration, VLDB 2015), and for writes `invalidate`, `write_through`, `invalidate_lease` + `fill_with_lease` |
| `app/service.py` | The service (HLD01's HTTP handler): `GET /day`, `GET /week` (five days in one query), `POST /warm` (a cache warmer: stores the 20 days at the same moment), `GET /price`, `POST /price`, and its own counters (`/stats`: hits, misses, waits…; `/queries`: when every day-view and week-view query was asked for, started and ended). `READ` picks the read pattern, `TTL`, `JITTER` and `LOCAL_TTL` its settings; `WRITE` picks how a price change reaches the cache. A small pool of 10 Postgres connections |
| `db/prices.sql` | The 20 paid rooms' prices (`version` counts the changes), and `pg_stat_statements`, the database's own count of every query it ran |
| `compose.yaml` | Postgres 16.8 (1 CPU; HLD01's schema and HLD04's busy office, `db/seed.sql`, from their folders), Redis 8.12.2 (1 CPU, nothing saved to disk), our service (2 CPUs, on HLD03's image: Python 3.14, psycopg, redis-py), k6 and a Python driver |
| `load/days.js` | k6: the day view for one of 20 days (a fixed pseudo-random sequence), `RATE` requests a second arriving at random moments |
| `load/hot.js` | k6: everyone asks for the same page (one hot key: today's day view, or `URL_PATH`, e.g. this week's view), `RATE` a second at random moments |
| `load/prices.py` | 16 readers read the 20 prices (400 a second in all, at random moments) while an admin changes one every 0.5 s; every read and change timed on one clock |
| `load/race.py` | A stress test: 16 readers hammer one room's price while a writer changes it back to back; before each change the writer looks in Redis for an old price put back. With `EVENTS=1` the service also logs every price read, fill and delete, and sends each price write to Redis together with an `INCR` of a counter in one transaction, so every write carries the order Redis itself applied it in; `run_experiments.py` finds each stale set in that log |
| `load/eviction.py` | Redis with 4 MB for 10,000 answers of 1 KB: cache-aside requests in a Zipf shape (a few answers asked for all the time), with and without a one-off scan (every 5th request an answer nobody asks for again); Redis's own hit count, and the hit rate of the ordinary requests alone |
| `run_experiments.py` | Runs everything on a fresh stack and saves `runs/` (about 35 minutes; `--only <group>` for one part) |
| `make_hld08_data.py` | Builds the video's data file (`remotion/src/episodes/hld08/hld08Data.ts`) and `output_data_summary.txt` |

The runs in `runs/` (each timed run three times, interleaved, because a laptop pauses now and then):

- `compare/round-<n>/{none,aside}.*`: 40 day views a second for 45 s, Postgres alone vs cache-aside (TTL 60 s, the cache starts empty), after a 10-second warm-up at the same load that isn't kept (and every fresh stack runs `VACUUM ANALYZE` and asks for each day twice first). `.txt` / `.json` are k6's own summary, `-requests.csv` every request (k6's raw rows are turned into it, then deleted), `-counts.json` what the service, `pg_stat_statements`, Redis (`INFO`) and the containers' CPU counters said, `-queries.json` every day-view query the service ran.
- `stampede/round-<n>/{aside,lock,stale,early}.*`: this week's view (`/week?start=2026-11-09&people=4`, five days in one query: the office's busiest page), 50 requests a second for 40 s, cached for 10 s at a time: no protection, single flight (the others wait), serve the old answer (the others don't wait), early refresh. The same files. A burst = the key's queries asked within a second of each other, one per expiry.
- `hotkey/{no-local,local-1s}.*`: today's day view, 200 requests a second for 30 s, cached for 5 s: without, then with a 1-second copy in the service's own memory (how often it still asks Redis: Redis's own `GET` count).
- `jitter/jitter-{0,20}.*`: a cache warmer (`POST /warm`) stores all 20 days at the same moment, cached for 5 s, then 200 day views a second for 30 s: every TTL the same, then spread by ± 20 %.
- `prices/<mode>-reads.csv`, `-updates.csv`, `-counts.json`: the change request, 60 s each: `ttl-60`, `ttl-1`, `delete`, `write-through`, `lease`.
- `race/round-<n>/<mode>.json`, `-counts.json`: the stress test, 20 s each, `delete`, `write-through`, `lease`; the service's own log of every price read, fill and delete is summarised (stale sets in Redis's own order, fills refused, and the first stale set's story) into `-counts.json` and not kept (several MB a run). `<mode>.json` also has the writer's own check: before each change it looks in Redis for an older price than the one it saved last (a second, independent count that can only miss some).
- `eviction/{zipf,scan}-{lru,lfu}-<seed>.json`: 100,000 requests after 20,000 to warm up, three seeds.

Run (Docker with Compose v2; Python 3.10+ on the host; keep the HLD01, HLD03 and HLD04 folders beside this one, and build the images once: `docker compose build base01`, then `docker compose build base03`):

```
python run_experiments.py
python make_hld08_data.py
```

Try it by hand: Postgres alone, then a cache.

```
READ=none docker compose up -d --wait db redis app
docker compose run --rm -e RATE=40 k6 run days.js
READ=aside TTL=60 docker compose up -d --wait app
docker compose run --rm -e RATE=40 k6 run days.js
```

Then a stampede, and a fix (watch `db week` in `/stats`: the queries the database ran for the week view):

```
READ=aside TTL=10 docker compose up -d --wait app
docker compose run --rm -e RATE=50 -e URL_PATH="/week?start=2026-11-09&people=4" k6 run hot.js
docker compose exec app python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8000/stats').read())"
READ=lock TTL=10 docker compose up -d --wait app
docker compose run --rm -e RATE=50 -e URL_PATH="/week?start=2026-11-09&people=4" k6 run hot.js
```

And the change request:

```
WRITE=ttl PRICE_TTL=60 docker compose up -d --wait app
docker compose run --rm driver python prices.py --name try/ttl-60 --seconds 30
WRITE=lease docker compose up -d --wait app
docker compose run --rm driver python race.py --name try/lease --seconds 10
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/environment.txt`). The numbers show the shape, not production scale: timings change from run to run and machine to machine; quote the saved run. The stampede's size depends on how long a rebuild takes and how many requests arrive meanwhile, so a slower query or more traffic makes it bigger. `docker compose down -v` when you're done.
