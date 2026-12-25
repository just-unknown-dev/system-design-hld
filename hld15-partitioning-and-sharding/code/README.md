# HLD15 · Partitioning & Sharding · code

The booking service, now sold to **1,000 companies**, with its bookings split across **four Postgres servers (shards)** by a **router in the app**. The companies are a few big and most small (a Zipf shape, s = 0.8), and 200,000 bookings are already made. We measure: how many bookings a second one server takes vs four shards; splitting by the booking's **date** (range partitioning: every new booking lands on the newest shard) vs by a **hash of the customer**; why the **shard key** decides what stays together (split by the booking's own ID, HLD01's no-double-booking rule breaks and every read asks all four shards: **scatter-gather**); the change request **"one customer is 40 % of all traffic"** (the hot shard) and two fixes, a **directory** that gives the big customer a shard of its own and **splitting the hot key** by room; and **resharding** from four shards to five with `hash % N` (how many rows would have to move). Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/router.py` | The router: `by_hash` (MD5 of `customer-<n>`, as a number, modulo the number of shards), `by_range` (three months of bookings per shard, by the booking's day), `by_booking` (a hash of the booking's own ID), `isolating_directory` (a lookup table: the big customer alone on its shard, the customers that shared it moved to the other three by their usual traffic), `by_room` (the big customer split by room). `Router(strategy)` answers where a booking is written, which shard(s) hold one room's day and which hold a company's week |
| `db/shard.sql` | The table on every shard (the same everywhere; nothing in it knows other shards exist): HLD01's no-overlap rule as an exclusion constraint per (customer, room), and two indexes (a company's week; a room's day) |
| `db/partitions.sql` | For comparison, Postgres's own partitioning inside one server: four hash partitions by customer, and `EXPLAIN` with and without the customer (partition pruning) |
| `compose.yaml` | Four Postgres 16.8 shards (one CPU each, pinned with `cpuset`, 768 MB, data in memory: `tmpfs`; autovacuum off for the measurements, see the note there), and the app container (HLD01's image: Python 3.14, psycopg 3.3.8; 12 CPUs of its own, so the load driver never runs out first) |
| `load/traffic.py` | Who uses the service: 1,000 customers in a Zipf shape (`base`), or with customer 1 grown to 40 % (`skew`); the 200,000 bookings already made (the same every time) |
| `load/seed.py` | Empties the shards and loads the 200,000 bookings, each on the shard the router picks |
| `load/driver.py` | The load: many users at once (8 processes, asyncio, 4 connections per shard each), every query through the router. Open load (`--rate`: requests arrive at random moments, a request's time counts from its arrival) or closed (`--users`). Half book a room, 40 % ask for one room's bookings on a day, 10 % for their company's week. Saves per shard: queries, latency, CPU (the shard's own cgroup counter, read through Postgres), how many entries each index read (Postgres's own counters, so a plan that changes mid-run shows), and the requests that asked several shards |
| `load/double.py` | Pairs of overlapping bookings of one room through the router: does a shard still refuse the second one? |
| `load/reshard.py` | A fifth shard under `hash % 5`: counts, on the real rows, which customers and bookings would have to move (nothing is moved) |
| `run_experiments.py` | Runs everything on a fresh stack and saves `runs/` (about 25 minutes; `--only <group>` for one part: env, ceiling, skew, scatter, double, reshard) |
| `make_hld15_data.py` | Builds the video's data file (`remotion/src/episodes/hld15/hld15Data.ts`) and `output_data_summary.txt` |

The runs in `runs/` (each timed run three times, interleaved, because a laptop pauses now and then; every run starts from the same 200,000 bookings, freshly loaded, and the same seeded requests):

- `env/environment.txt`: versions, the Docker VM's CPU topology, each container's cpuset and memory; `env/partitions.txt`: `db/partitions.sql` run on one server holding all 200,000 bookings (psql's own output).
- `seed/<strategy>-<traffic>.json`: how many bookings each shard got when they were loaded.
- `ceiling/round-<n>/{one,range,hash}.json`: why shard. Closed load, bookings only, 64 users for 15 s: one server, four shards by date, four shards by customer.
- `skew/round-<n>/{base-hash,skew-hash,skew-directory,skew-split}.json`: the usual mix at 9,500 requests a second (open load) for 30 s, after a 3-second warm-up that isn't counted: before the change request, after it (customer 1 at 40 %), and the two fixes.
- `scatter/round-<n>/{hash,booking}.json`: the usual mix at 4,000 requests a second for 30 s, sharded by customer vs by the booking's own ID (every read asks all four shards).
- `double/{hash,booking}-seed-<n>.json`: 100 pairs of overlapping bookings of one room per seed, three seeds.
- `reshard/{base,skew}.json`: four shards → five under `hash % N`, on the data before and after the change request.

Each driver run is a summary (per shard, per kind of request, per second); the requests themselves are summarised inside the container and not kept.

Run (Docker with Compose v2; Python 3.10+ on the host; keep the HLD01 folder beside this one, and build its image once: `docker compose build base01`):

```
python run_experiments.py
python make_hld15_data.py
```

Try it by hand: load the bookings split by customer, then by date, and watch where the new bookings go.

```
docker compose up -d --wait
docker compose exec app python seed.py --strategy hash
docker compose exec app python driver.py --name try/hash --strategy hash --users 64 --seconds 10 --mix book=1
docker compose exec app python seed.py --strategy range
docker compose exec app python driver.py --name try/range --strategy range --users 64 --seconds 10 --mix book=1
```

Then the hot customer, and a fix:

```
docker compose exec app python seed.py --strategy hash --traffic skew
docker compose exec app python driver.py --name try/skew --strategy hash --traffic skew --rate 3000 --seconds 20
docker compose exec app python seed.py --strategy split --traffic skew
docker compose exec app python driver.py --name try/split --strategy split --traffic skew --rate 3000 --seconds 20
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/env/environment.txt`). The numbers show the shape, not production scale: four "servers" here are four containers on one chip, each pinned to one CPU of the Docker VM. With all four busy, each booking took about 1.4 times the CPU time it took on one busy server (we measured that, not why), and the split by customer isn't even, so four shards took about 2.4 times one server's bookings, not four. A busy shard's p99 jumps from round to round (a second or two of 50–150 ms now and then when it runs near its limit), which is why every round is kept and the latency panels show the fastest. Timings change from machine to machine; quote the saved run. `docker compose down -v` when you're done.
