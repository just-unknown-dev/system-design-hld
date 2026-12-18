# HLD06 · Case Study: Design a URL Shortener · code

A URL shortener, built and measured: a Python service with Postgres for the links and Redis in front of it as a cache and as a queue for click counts. It follows the interview flow of the video: the estimate as a worksheet; three ways to make a short code (a counter, a hash with a collision check, pre-generated keys), each measured; 301 vs 302 as real answers; a million links clicked with a few links getting most of the clicks, Postgres alone vs Redis in front (cache hit rate, database lookups, p50 and p99); counting every click inside the redirect vs through a queue; the click writer and the cache killed mid-run; and the change request, custom aliases and links that expire, tested. Every number in the video comes from `runs/`.

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, a Linux VM with 24 CPUs; `runs/environment.txt`). The numbers show the shape, not production scale.

| File | What it is |
|---|---|
| `app/shortener.py` | The service: `POST /links` (a code from the key pool, or your own alias; optional `expires_at`) and `GET /{code}` (a redirect). `CACHE=redis\|none` (cache-aside: Redis first; on a miss, Postgres, and the answer kept for an hour, never longer than the link lives; if Redis breaks, the service skips it at once and a background check turns it back on when it answers again), `CLICKS=off\|sync\|queue` (count each click with an `INSERT` before answering, or as a message on a Redis Stream), `REDIRECT=302\|301\|307`. Four worker processes share one port (`WORKERS`) |
| `app/click_writer.py` | The click writer: reads the clicks from the queue (a Redis Stream and a consumer group) and writes them to Postgres in batches (whatever is waiting, up to 1,000; when less than that, it waits out the rest of 100 ms so the next batch carries more); acknowledges a batch only after its commit; on restart, reads its unacknowledged clicks again; the queue's message id is the row's key, so nothing is counted twice |
| `app/crash_demo.py` | The click writer dying at the worst moment, on purpose: a batch read and saved, then no acknowledgement. Started again, the writer reads that batch again and every click is skipped as already saved |
| `app/codes.py` | Base62, and the three ways to make a code: `base62(counter)`, `hash_code(url)` (SHA-256 mod 62⁷), `random_keys()` (for the key pool) |
| `app/urls.py` | Real-looking long URLs (made up and seeded; nothing ever fetches them) |
| `app/seed.py` | A million links (random 7-character codes) and a million spare keys in the pool, the same rows every time; measures the space a link takes |
| `app/traffic.py` | The clicks for a load test: which link each click goes to. A few links get most of them (a Zipf curve: the k-th most popular link gets 1/k of the top link's clicks), seeded |
| `app/collisions.py` | The birthday problem: a million URLs hashed into 4, 5, 6 and 7 characters; collisions counted next to the maths |
| `app/ids_bench.py` | Links created a second by each way of making a code, with 1 and 16 creators at once: `counter`, `hash`, `pool` (`FOR UPDATE SKIP LOCKED`), `pool-wait` (plain `FOR UPDATE`), `pool-batch` (1,000 keys claimed at once) |
| `app/estimate.py` | The back-of-the-envelope estimate as a worksheet (assumptions marked) |
| `app/show_responses.py` | Real requests, printed the way `curl -i` shows them |
| `app/test_change_request.py` | The change request, tested against the running service: aliases (201, 409 taken, 400 reserved or invalid; an alias leaves the key pool), expiry (410 Gone even after the link was cached; the cache never outlives the link), the cleanup job |
| `app/cleanup.py` | The cleanup job: deletes links that expired more than 30 days ago (until then they answer 410) |
| `db/schema.sql` | The tables: `links`, `clicks`, `key_pool`, the `link_ids` sequence and a `base62()` function |
| `load/redirects.js` | k6: clicks at `RATE` a second, arriving at random moments, links from `traffic.py`'s list; the redirect isn't followed |
| `load/warm.js` | k6: every click in a list, sent as fast as the answers come back (fills the cache before a measured run) |
| `compose.yaml` | Postgres 16.8 (on a disk volume, `pg_stat_statements` on), Redis 8.12.2 (512 MB, least-recently-used eviction), the service (4 CPUs, published on `localhost:18060`), the click writer, a tools container and k6. Reuses HLD03's image (`hld03-app`) |
| `run_experiments.py` | Runs everything on fresh stacks and saves `runs/` (about 30 minutes; `--only <part>` for one part) |
| `make_hld06_data.py` | Builds the video's data file (`remotion/src/episodes/hld06/hld06Data.ts`) and `output_data_summary.txt` |

The runs in `runs/`:

- `estimate.txt` / `.json`: the worksheet. `seed.json`: a million links in Postgres, and the bytes each one takes (table + primary key index).
- `ids/collisions-seed-<n>.json`: a million URLs (three different sets), hashed into 4 to 7 characters: collisions vs expected. `ids/round-<r>/<method>-<creators>.json`: links created a second, median and p99 per create, three rounds (interleaved: every method in round 1, then every method in round 2…). `ids/counter-codes.json`: the counter's first codes.
- `redirect/301.txt`, `302.txt`, `307.txt`: a link created and followed, each answer as `curl -i` shows it. `redirect/browser-301-access-log.txt`, `-302-…`: the service's access log while a short link was opened five times in a browser (see below).
- `cache/traffic.json`: the click list's shape. `cache/round-<r>/none.*` and `redis.*`: 1,500 clicks a second for 40 s on a million links, Postgres alone and with Redis in front (warmed first with 120,000 other clicks: `warm.*`): k6's summary (`.json`, `.txt`), every request summarised (`-latency.json`: a histogram, the times lined up, each second), and `-counts.json` (Postgres's own count of lookups from `pg_stat_statements`, Redis's hits and misses, the CPU time the database, the service and Redis used (each container's own cgroup count), the service's counts per second). Three rounds, interleaved.
- `clicks/round-<r>/off.*`, `sync.*`, `queue.*`: the same clicks (every link already cached), not counted, then each one counted both ways: the redirect's times, and `-counts.json` (redirects answered vs rows in the clicks table, the delay from the click to its row, Postgres's own count of the times it waited for the disk to confirm a write: `pg_stat_wal`, the click writer's batches).
- `failures/writer.*`: the click writer killed at 20 s and started at 35 s (the queue's length every half second, every batch it wrote). `failures/crash-demo.json`: the writer dying between saving a batch and acknowledging it, and what it did when started again. `failures/cache.*`: Redis killed at 20 s and started at 35 s (the service's lookups per second). Our kill / start times are converted to the Docker VM's clock (k6's and the service's), measured each time (`clockOffsetS`).
- `change/pytest.txt`, `change/responses.txt`, `change/cleanup.txt`: the change request's tests and real answers; `change/old-promo-before.txt` and `-after.txt`: a link that expired 40 days ago, before the cleanup job (410) and after it (404).

## Run it

Docker with Compose v2, Python 3.10+ on the host. Keep HLD01's and HLD03's folders beside this one, and build their images once:

```
docker compose build base01
docker compose build base03
python run_experiments.py
python make_hld06_data.py
```

`python run_experiments.py --quick` runs the whole pipeline with tiny runs in a few minutes (a smoke test; delete its `runs/` after).

Try it by hand:

```
docker compose up -d --wait db redis app
docker compose run --rm tools python seed.py
curl -i -X POST localhost:18060/links -d '{"url": "https://example.com/a/very/long/page"}'
curl -i localhost:18060/<the code it gave you>
curl -i -X POST localhost:18060/links -d '{"url": "https://example.com/sale", "alias": "summer-sale"}'
curl -i -X POST localhost:18060/links -d '{"url": "https://example.com/sale", "alias": "summer-sale"}'   # 409
docker compose run --rm tools pytest -v test_change_request.py
```

## 301 vs 302 in a browser

`run_experiments.py` can't drive a browser, so this one is by hand. Start the service with `REDIRECT=301 ACCESS_LOG=1 docker compose up -d --wait db redis app`, create a link to `http://localhost:18060/welcome`, and open the short link five times (type it in the address bar each time; don't reload). `docker compose logs app` shows the short link asked for once: the browser kept the 301 and went straight to `/welcome` after that. Do it again with `REDIRECT=302`: five times. That's why a shortener that counts clicks answers 302 (or 307).

The saved check in `runs/redirect/` was done this way on 2026-12-15 in a Chromium browser (its user agent is in `browser.txt`): each visit a new navigation to the short link, not a reload, the browser's cache kept between visits. `browser-<status>-code.txt` is the link's code, `browser-<status>-opened.txt` the number of visits, and `browser-<status>-access-log.txt` the service's log afterwards (with 301: the short link once, `/welcome` five times; with 302: both five times).

Timings change from run to run and from machine to machine; quote the saved run. The counts (collisions, lookups, clicks written) don't.
