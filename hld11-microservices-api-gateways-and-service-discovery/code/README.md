# HLD11 · Microservices, API Gateways & Service Discovery · code

The booking app from the earlier episodes, with three parts: **bookings** (rooms and bookings), **payments** (what a booking costs, and charging for it) and **notifications** (the messages people get). Built twice from the same code: as **one process** (a monolith: the parts are modules and call each other with plain function calls) and as **three services** behind an **API gateway** (nginx: an auth check on every request, a limit per person, routing by path). Then the questions the episode asks, measured: what a network hop costs compared with a function call; a page that needs all three parts, called one after another or at once; what the gateway turns away; what a deploy breaks (the change request: **"The payments team wants to deploy on its own schedule"**); how a slow service takes down the one that calls it, and what a timeout does about it; and how callers find services (Docker's DNS, and a registry with leases in etcd) when a copy crashes. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/bookings.py`, `app/payments.py`, `app/notifications.py` | The three parts, one module each, each with its own schema in Postgres. `bookings` needs a `payments` and a `notifications` object: the modules themselves in the monolith, HTTP clients as services |
| `app/monolith.py` | The monolith: the three modules wired together in one process |
| `app/service.py` | One part as a service (`SERVICE=bookings`, `payments` or `notifications`). Bookings gets HTTP clients (`PAYMENTS_TIMEOUT`: how long it waits for payments, unset = forever; `FALLBACK=pending`: if payments doesn't answer in time, hold the room with the payment pending). Payments registers itself in etcd when `REGISTRY` is set |
| `app/clients.py` | `PaymentsClient` and `NotificationsClient`: the same methods as the modules, over HTTP (one kept-alive connection per worker thread) |
| `app/web.py` | A tiny HTTP server with a fixed pool of worker threads (`WORKERS`, 8), like most app servers: when every worker is busy, new requests wait in line. Graceful stop on SIGTERM; `/health`, `/stats`, `/admin/crash`, `/admin/stop`; a lifecycle log (started, stopping, stopped, workers busy twice a second) for the experiments |
| `app/auth.py` | The gateway's auth check: `GET /check` answers 200 (with the user) or 401 for the request's signed token; `POST /login` hands out test tokens (no password: a stand-in) |
| `app/registry.py` | Service discovery with etcd's JSON API (standard library only): register with a lease, keep it alive, leave; list and watch the live copies |
| `app/run.sh` | One "machine" running one service: a deploy's SIGTERM reaches the service; if the service crashes, the machine stays up (its address refuses connections) |
| `db/init.sql` | One Postgres, three schemas, one role per owner (each can only reach its own schema; the monolith's role has all three), and the office: 20 rooms, 1,000 bookings by 200 people, each paid for and confirmed |
| `gateway/nginx.conf` | The API gateway: `auth_request` to the auth service, `limit_req` (10 a second per token, bursts of 20, then 429), routing by path; Docker's DNS to find the services again (`resolve`). `routes-services.conf` / `routes-monolith.conf`: where each path goes |
| `compose.yaml` | Postgres 16.8 (1 CPU), the auth service, the monolith, the three services (1 CPU and 8 workers each, on HLD01's image: Python 3.14 + psycopg), two gateways (nginx 1.31.8: `gateway` in front of the services, `gateway-mono` in front of the monolith), etcd 3.7.5 and three payments copies (profile `discovery`), k6 and a Python driver (profile `load`) |
| `load/traffic.js` | k6: steady traffic through a gateway, four kinds of request at their own rates (room lists 20 a second, bookings 4, receipts 4, messages 8); people give up after 3 s |
| `load/page.js` | k6: a booking's page (the booking, its payment, its messages) at 20 a second: the monolith, the services one after another, or all at once |
| `load/front_door.js` | k6: the auth check (100 requests each with no token, a forged one, an expired one, a valid one) and one person's burst (100 a second for 3 s) |
| `load/hops.py` | What one call costs: `payments.quote()` (plain arithmetic) as a function call, over HTTP to the payments container, through the gateway, and through the gateway's auth check; 2,000 calls each, 200 a second |
| `load/discovery.py` | Plays the bookings service: finds the payments copies in etcd (a watch keeps the list current), calls them round robin, and makes one crash or stop |
| `load/probe.py` | A small helper for trying things by hand: one gateway path every few milliseconds, one line per answer |
| `run_experiments.py` | Runs everything on a fresh stack and saves `runs/` (about 25 minutes; `--only <group>` for one part) |
| `make_hld11_data.py` | Builds the video's data file (`remotion/src/episodes/hld11/hld11Data.ts`) and `output_data_summary.txt` |

The runs in `runs/` (timed runs three times, interleaved, because a laptop pauses now and then; the video shows each one's fastest round by p99, and every round):

- `env/`: versions (`environment.txt`), the gateway's config as it ran, and `boundary.json`: payments' role asking for bookings' table (refused), for its own, and the monolith's role.
- `hops/round-<n>/<mode>.json`: every call's time in nanoseconds, `inproc`, `direct`, `gateway`, `gateway-auth`.
- `page/round-<n>/<mode>.*`: k6's summary (`.json`, `.txt`) and every request (`-requests.csv`) for `monolith`, `seq`, `par`.
- `door/auth.*`, `door/burst.*`: what each kind of token got, what the gateway let through, and `-counts.json`: what the bookings service itself counted (it can only count what reached it).
- `deploy/round-<n>/{monolith,payments}.*`: 40 s of steady traffic with a deploy (a new container: `docker compose up --force-recreate`) about 12 s in; every request, and `-counts.json` with the lifecycle log (when the old process stopped taking requests and the new one started), each service's counters, and the bookings made during the run (with or without a payment).
- `cascade/round-<n>/{no-timeout,timeout}.*`: 60 s of the same traffic; from 15 s to 45 s every charge takes 5 s (`POST /admin/slow`); bookings waits forever, then waits 0.5 s and falls back. Bookings is recreated with each setting first, and the run starts only once the gateway reaches it again (`through_gateway()`). The lifecycle log has the workers busy and requests waiting in bookings and payments, twice a second.
- `discovery/round-<n>/{crash-ttl10,crash-ttl2,stop-ttl10}.json`: three payments copies with a 10 s or 2 s lease, 60 calls a second, payments-2 crashes (kill -9) or stops gracefully 5 s in; every call and every registry change on one clock.

Run (Docker with Compose v2; Python 3.10+ on the host; keep HLD01's folder beside this one and build its image once: `docker compose build base01`):

```
python run_experiments.py
python make_hld11_data.py
```

Try it by hand:

```
docker compose up -d --wait
curl -s localhost:4710/api/login -d '{"user": "ana"}'                      # a token
curl -s localhost:4710/api/rooms -H "Authorization: Bearer <token>"        # through the gateway to bookings
curl -s localhost:4710/api/rooms                                           # no token: 401 from the gateway
curl -s "localhost:4710/api/bookings/5/page?fanout=par" -H "Authorization: Bearer <token>"
curl -s localhost:4711/api/bookings/5/page -H "Authorization: Bearer <token>"   # the same page from the monolith
```

A deploy under traffic, and a slow payments service:

```
docker compose run --rm -e BASE=http://gateway-mono k6 run traffic.js &   # the monolith...
docker compose up -d --force-recreate --no-deps monolith                  # ...deployed mid-run
docker compose run --rm k6 run traffic.js &                               # the services...
docker compose exec payments python -c "import urllib.request as u; u.urlopen(u.Request('http://localhost:8000/admin/slow', data=b'{\"seconds\": 5}', method='POST'))"
PAYMENTS_TIMEOUT=0.5 FALLBACK=pending docker compose up -d --force-recreate --no-deps bookings   # the fix
```

Service discovery:

```
LEASE_TTL=2 docker compose --profile discovery up -d --wait etcd payments-1 payments-2 payments-3
docker compose exec etcd etcdctl get --prefix /services/
docker compose run --rm driver python discovery.py --how crash --out /runs/try-crash.json
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/env/environment.txt`). The numbers show the shape, not production scale: a hop inside one machine's Docker network is faster than one across a data center, and timings change from run to run; quote the saved run. The slow payments service is made slow on purpose (`/admin/slow`), standing in for a slow payment provider. `docker compose --profile discovery down -v` when you're done.
