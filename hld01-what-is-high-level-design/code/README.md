# HLD01 · What Is High-Level Design? · code

LLD01's meeting-room booking service, zoomed out: the same code behind HTTP, run as one copy or three behind a load balancer, first with its bookings in each copy's memory and then in one shared Postgres database. Every number in the video comes from a run saved in `runs/`, made on one laptop (see `runs/environment.txt`), so they show the shape of the results, not production numbers.

| Folder / file | What it is |
|---|---|
| `compose.yaml` | The whole system: `db` (Postgres 16.8), `app-1`…`app-3` (the booking service), `lb` (nginx 1.31.8), plus `tools` and `k6` (2.3.0) for one-off runs. Every image is pinned by digest |
| `app/lld01/` | LLD01's version 1, byte for byte (`check_same_as_lld01.py` proves it): `booking.py` and its 11 tests |
| `app/server.py` | The HTTP layer: `GET /rooms/free`, `POST /bookings`, `GET /health`; every answer says which copy served it (`X-Served-By`). `STORE=memory` uses LLD01's `BookingService` unchanged; `STORE=postgres` uses `SharedBookingService` |
| `app/store_pg.py` | `SharedBookingService`: the same methods, with the data in Postgres |
| `app/test_shared.py` | 4 integration tests against the real database, including 30 simultaneous attempts on one slot |
| `app/cold_open.py` | Ana and Ben book room 4B for overlapping hours through the load balancer (`--trials 100` repeats it on 100 days) |
| `db/schema.sql` | The shared tables; the `EXCLUDE` rule makes the database refuse overlapping bookings of one room |
| `lb/nginx-1.conf`, `lb/nginx-3.conf` | The load balancer in front of one copy, or round robin over three |
| `load/` | k6 load tests: `peak.js` (the estimate's 35 views a second), `flat_out.js` (capacity), `outage.js` (a copy is killed mid-run) |
| `run_experiments.py` | Runs everything above against a fresh stack and saves the outputs in `runs/` (about 7 minutes) |
| `check_same_as_lld01.py` | Compares `app/lld01/` with LLD01's `v1/` → `output_same_as_lld01.txt` |
| `make_hld01_data.py` | Turns the saved runs into the video's data file (`remotion/src/episodes/hld01/hld01Data.ts`) and `output_data_summary.txt` (the numbers the narration says) |

Run (Docker with Compose v2; Python 3.10+ on the host for the two scripts):

```
python run_experiments.py              # or one group: env, tests, cold_open, capacity, outage
python check_same_as_lld01.py
python make_hld01_data.py
```

What `runs/` holds:

| Run | Files |
|---|---|
| Environment | `environment.txt`: Docker, CPU, every image's version, the Python packages |
| Tests | `tests/lld01_pytest.txt` (LLD01's 11 tests), `tests/shared_pytest.txt` (the 4 shared-database tests) |
| Cold open | `cold_open/<store>-<copies>.txt` (the two requests and who served them), `…-trials.txt` (100 pairs) |
| Capacity | `capacity/peak-1-copy`, `flat-out-1-copy`, `flat-out-3-copies`: k6's summary (`.txt`) and its JSON export (`.json`) |
| Outage | `outage/<copies>.txt/.json` (k6's summary), `-events.txt` (when app-1 was killed and started, Unix time), `-per-second.csv` (per second: requests that succeeded, of those how many took over 500 ms, and requests that failed), `.csv.gz` (every request, as k6 recorded it) |

Timings change from run to run and from machine to machine. The counts are steadier, but not fixed: how many of the 100 pairs land on different copies depends on how nginx's worker processes share the requests (91 of 100 here, with `worker_processes 4`), so quote the saved run, not a rerun.
