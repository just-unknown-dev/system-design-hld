# HLD05 · API Design: REST, gRPC & GraphQL · code

HLD01's meeting-room booking service, given a real API, three ways over the same Postgres: **REST** (resources, verbs, status codes, errors as problem details, `/v1` and `/v2`, offset and cursor pagination, idempotency keys, a rate limit's headers), **gRPC** (a `.proto` file, generated code, Protocol Buffers over HTTP/2) and **GraphQL** (one query, exactly the fields a screen needs). Then the change request, "Clients retry when the network drops": a small proxy drops connections, the client retries, and the database counts what really happened. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/api.py` | The REST API and `/graphql` (Python's `http.server`, threaded): the routes and status codes are listed at the top of the file |
| `app/idempotency.py` | Idempotency keys: claim the key, do the work and store its answer in one transaction; a retry gets the stored answer (`Idempotent-Replayed: true`); a retry while the first try runs gets `409` + `Retry-After`; the same key with another request gets `422` |
| `app/graphql_api.py` | The GraphQL schema (graphql-core) and its resolvers: `naive` (one SQL query per room) or `batched` (a tiny DataLoader: one query for all rooms) |
| `app/booking.proto`, `app/rpc_server.py` | The gRPC service: `ListBookings`, the same question as `GET /v1/rooms/{room}/bookings`; the Python code is generated from the `.proto` when the image is built |
| `app/db.py` | The connection pool and the SQL the three styles share |
| `app/netproxy.py` | A TCP proxy in the standard library: `MODE=flaky` drops a seeded share of connections, before the request reaches the server (`lose_request`) or after the server has answered (`lose_answer`); `MODE=count` counts the bytes on the wire |
| `app/typing_extensions.py` | A three-line stand-in for the `typing-extensions` package (see "Packages" below) |
| `app/Dockerfile`, `app/requirements.txt` | Builds on HLD01's image (`hld01-app`: Python 3.14.10, psycopg 3.3.8) and adds grpcio 1.86.1, grpcio-tools 1.86.1, protobuf 7.37.0 and graphql-core 3.3.2 |
| `db/api.sql` | HLD01's tables made ready for the API: a title and `created_at` for bookings (+ the feed's index), catering `orders`, `idempotency_keys`, `pg_stat_statements` |
| `db/seed.sql` | An office: 100 rooms and 5,493 bookings over four weeks from 14 December 2026, the same rows every time |
| `client/*.py` | The experiments (they run in a container from the same image): `show.py`, `retry.py`, `race.py`, `scroll.py`, `deep.py`, `wire.py`, `screen.py` |
| `compose.yaml` | Postgres, `api` (1 CPU), `rpc` (1 CPU), the flaky `proxy`, two byte counters (`meter-rest`, `meter-rpc`), and `client` |
| `run_experiments.py` | Runs everything on fresh stacks and saves `runs/` (about 15 minutes) |
| `make_hld05_data.py` | Builds the video's data file (`remotion/src/episodes/hld05/hld05Data.ts`) and `output_data_summary.txt` |

The runs in `runs/`:

- `shapes/exchanges.json`, `.txt`: one answer of each kind, verbatim (201 + `Location`, 200, 204, 400, 404, 405, 409, 422, 429 with `RateLimit` headers, problem details, `/v1` vs `/v2`, an idempotent replay and a reused key, a GraphQL query, a gRPC call).
- `retry/<orders|bookings>-<no-keys|keys>-seed<n>.json`: 1,000 actions through the flaky network (10 % of requests lost on the way in, 10 % of answers lost on the way back), each tried up to 6 times (5 retries); the network's draws come from the seed, so with and without keys it drops exactly the same connections. Then the database's count: orders per meeting (2 = charged twice) and which bookings exist (a `409` for a booking that exists = a false conflict). Three seeds, for the spread.
- `race/round-<n>.json`: 500 pairs of identical requests (same key, same body) sent at the same moment; orders made, and how many copies were told `409 request in progress`. Three rounds.
- `scroll/seed-<n>.json`: 25 pages of 20 read with `offset` and with `cursor` while the office books (0–4 new bookings between pages) and cancels (one time in four); rows shown twice and rows skipped. Three seeds; the database is put back between the two modes.
- `deep/pages.json`: a million bookings added, then pages 1 to 50,000 timed both ways: the median of 11 calls, five rounds interleaved; `EXPLAIN ANALYZE` of the deepest page.
- `wire/compare.json`: the same 20 bookings as JSON, gzipped JSON and protobuf: body sizes, bytes on the wire per call (1,000 calls, headers and frames included), time per call (1,000 calls, five rounds interleaved).
- `screen/rooms-screen.json`: one phone screen (10 rooms, each with its next 3 bookings' titles): REST's 1 + 10 requests vs one GraphQL query; bytes; SQL queries Postgres ran (`pg_stat_statements`) for REST, naive GraphQL and batched GraphQL.
- `environment.txt`: the machine and the versions.

Run (Docker with Compose v2; Python 3.10+ on the host; keep HLD01's folder beside this one):

```
python run_experiments.py
python make_hld05_data.py
```

Try it by hand (the API is published on `localhost:18050`):

```
docker compose --profile build build base     # HLD01's image, once
docker compose build api
docker compose up -d --wait api rpc
curl -i localhost:18050/v1/rooms/4B
curl -i -X POST localhost:18050/v1/rooms/4B/bookings -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: "8e03978e-40d5-43e8-bc93-6894a57f9324"' \
     -d '{"start": "2027-02-01T10:00", "end": "2027-02-01T11:00", "title": "Design review", "booked_by": "ana"}'
```

Send the same POST twice: the second answer is the first one again, with `Idempotent-Replayed: true`. Drop the key and the second one gets `409`: the room is taken (by your first booking). Then the flaky network and a retrying client:

```
docker compose up -d --wait proxy
docker compose run --rm client python retry.py --kind orders --keys no --seed 1 --n 200
docker compose run --rm client python retry.py --kind orders --keys yes --seed 1 --n 200
docker compose down -v
```

**Packages.** The image installs exactly four packages from PyPI (`pip install --no-deps`). grpcio 1.86.1 also lists `typing-extensions`, for three names (`Self`, `TypeIs`, `override`) that Python 3.14 already has in its own `typing` module, so `app/typing_extensions.py` stands in for it. On your own machine, `pip install grpcio` installs the real one and you can delete that file.

**The machine.** One laptop: Intel Core i7-13700HX, Docker Desktop 29.9 (a Linux VM with 24 CPUs and 16 GB), the API and the gRPC service limited to 1 CPU each. The counts (duplicates, false conflicts, rows shown twice, SQL queries, bytes) are exact for the seeds used; the timings change from run to run and from machine to machine, and they show the shape, not production scale. Both servers are Python: the REST vs gRPC timing compares these two servers on this laptop, not the protocols everywhere. Quote the saved run.
