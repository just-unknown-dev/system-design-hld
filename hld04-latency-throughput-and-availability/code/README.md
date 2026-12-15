# HLD04 · Latency, Throughput & Availability · code

HLD01's booking service with **one worker** (one request at a time; the rest wait in line) and a new page, the **day view**, pushed until it bends: how long a request takes (latency, as percentiles), how many it can answer a second (throughput, and Little's law), how busy it gets before the wait explodes (the knee), and what a target like "p99 under 200 ms" leaves you. Then availability: a page that needs three small dependencies, each failing 1 request in 100, in a row and with spares. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/one_worker.py` | HLD01's service as it is (`import server`), served by **one worker** (`HTTPServer`, not `ThreadingHTTPServer`), plus `GET /day?date=…&people=4` (which of the office's rooms are free in each hour of a working day: one Postgres query) and `GET /busy` (how long the worker has spent answering, for utilization) |
| `db/seed.sql` | A busy office: HLD01's 2 rooms plus 98 more, and about half of every room's working hours booked for five weeks from 2 November 2026 (10,058 bookings, the same rows every time) |
| `deps/dep.py` | A small dependency: answers 200, except `FAIL_PCT` in every 100 requests, at random: 503 |
| `deps/front.py` | A page that needs dependencies a, b and c, one after another (`?deps=a,b,c`); with `?spare=1` it asks a dependency's spare copy when the first one fails |
| `compose.yaml` | Postgres (HLD01's schema + the seed), the one-worker service (1 CPU), `dep-a/b/c` and their spares `dep-a2/b2/c2`, the page (`front`), k6. Reuses HLD01's image (`hld01-app`) and the pinned `python:3.14-slim` |
| `load/closed.js` | k6, closed load: `USERS` people who each ask again the moment they're answered (Little's law) |
| `load/open.js` | k6, open load: `RATE` requests a second arriving at random moments (each starts at its turn plus a random wait, 0.5 s on average), whether or not the last ones were answered |
| `load/deps.js` | k6: `RATE` page views a second (random moments) against the page, with `DEPS` and `SPARE` |
| `run_experiments.py` | Runs everything on a fresh stack and saves `runs/` (about 45 minutes) |
| `make_hld04_data.py` | Builds the video's data file (`remotion/src/episodes/hld04/hld04Data.ts`) and `output_data_summary.txt` |

The runs in `runs/`:

- `little/users-<n>.*`: closed load, 1 to 32 people, 20 s each (requests a second, average time).
- `knee/round-<1|2|3>/rate-<n>.*`: open load at 10 to 65 requests a second, a minute a step, the whole ramp three times (one round after another: a laptop pauses now and then, so each step is measured three times). `overload/rate-70.*`, `overload/rate-80.*`: past what one worker can answer, once each. `-requests.csv` has every request (when it started, its time in ms, its status); `-load.json` says how busy the worker was (the time it spent answering ÷ the run's length). `.txt` and `.json` are k6's own summary (k6's raw rows are turned into the `-requests.csv`, then deleted).
- `tail/rate-36.*`: a quiet day, 36 requests a second for two minutes, the same files.
- `deps/one.*`, `deps/three.*`, `deps/three-spares.*`: 400 pages a second for 150 s; pages that worked or failed.

Run (Docker with Compose v2; Python 3.10+ on the host; keep HLD01's folder beside this one, and build its image once with `docker compose build base`):

```
python run_experiments.py
python make_hld04_data.py
```

Try it by hand: one worker, then some load.

```
docker compose build base
docker compose up -d --wait db app
docker compose run --rm -e USERS=4 k6 run closed.js
docker compose run --rm -e RATE=50 k6 run open.js
```

With 4 people the time each is about 4 ÷ the requests a second (Little's law). Raise `RATE` toward what one worker can answer and watch p99 climb long before the average does. For availability:

```
docker compose up -d --wait front
docker compose run --rm -e DEPS=a,b,c -e SPARE=0 k6 run deps.js
docker compose run --rm -e DEPS=a,b,c -e SPARE=1 k6 run deps.js
```

Timings change from run to run and from machine to machine (this laptop's one CPU core ran the day view in 10 to 20 ms); quote the saved run.
