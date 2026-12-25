# HLD16 · Consistent Hashing · code

Which cache node holds a key? With **`hash % N`**, almost every key changes node when N changes; with a **consistent-hash ring**, only the keys a new node takes (or a dead node leaves) move, and **virtual nodes** spread them evenly. First a million keys, counted exactly with the routing code itself (`app/ring.py`): how many move when a fifth node joins or one of four dies, from which node to which, and how evenly a ring spreads the keys with 1 to 1,000 virtual nodes per node, over 100 different rings; weights (a bigger node gets more points); and replicas (each key on the next 3 distinct nodes). Then the real system and the change request **"add a fifth cache node at peak"**: HLD04's **day view** cached on **four Redis nodes** in front of **Postgres**, with the app routing every answer itself, at a steady 100 requests a second; a fifth node joins mid-run, or a node is killed, with `hash % N` and with the ring: hit rate, Postgres queries and latency, second by second. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/ring.py` | The routing, both ways: `ModN` (`hash % N`) and `Ring` (a consistent-hash ring: each node hashed onto it at `vnodes` points; a key goes to the first point clockwise; `nodes_for` walks on to the next distinct nodes for replicas). MD5 for the hash, as ketama and Dynamo use |
| `app/service.py` | The booking service's day view (HLD04's query: which of 100 rooms are free in each hour of a day) for 240 days × groups of 1 to 10 people = 2,400 answers, cached on the Redis nodes it routes to itself (`ROUTING=mod` or `ring`, `VNODES`, `REPLICAS`). `POST /nodes` changes the tier's members (an operator adds a node); a watcher pings every node every 0.25 s and drops one that doesn't answer (it died), as client libraries do. Nodes are reached by address, looked up once at start. `/log` has every request: when, which node, hit, miss or error |
| `db/stats.sql` | `pg_stat_statements`, the database's own count of every query it runs |
| `compose.yaml` | Postgres 16.8 (1 CPU; HLD01's schema and HLD04's busy office, `db/seed.sql`, from their folders), five Redis 8.12.2 nodes (half a CPU each, nothing saved to disk; `cache-5` starts empty and joins when told), our service (2 CPUs, on HLD03's image: Python 3.14, psycopg, redis-py), k6, and a Python 3.14 container for the key counts |
| `load/reads.js` | k6: 100 day views a second arriving at random moments, every one of the 2,400 answers equally likely, in the same pseudo-random order every run |
| `load/keys.py` | A million keys (`booking:1` …) through `ring.py`: keys moved on add and remove (with the from → to matrix), the spread per node for 1 … 1,000 virtual nodes on 100 rings each, weights, replicas, and how long one lookup takes |
| `run_experiments.py` | Runs everything on fresh stacks and saves `runs/` (about 45 minutes; `--only <group>` for one part: `env`, `keys`, `capacity`, `add`, `remove`, `replicas`) |
| `make_hld16_data.py` | Builds the video's data file (`remotion/src/episodes/hld16/hld16Data.ts`) and `output_data_summary.txt` |

The runs in `runs/`:

- `keys/keys.json`: the key counts (exact: the hash is deterministic, so one run). `keys.txt` is its log.
- `capacity/warm.json`: Postgres flat out: a fresh stack computes all 2,400 answers, ten at a time, nothing cached.
- `add/round-<n>/{mod,ring}-summary.json`: the change request, three rounds, interleaved. Every answer cached on four nodes (a warmer stores them where the routing puts them), then 100 requests a second for 110 s; after 20 s, `cache-5` joins (`POST /nodes`). Each summary has the windows before and after the change, every second from 18 s before to 87 s after (requests, hits, misses, Postgres queries, median, p99 and slowest request from k6, the database container's CPU from its own cgroup counter), each node's `DBSIZE` before and after, and Postgres's own query count. `.txt` / `.json` are k6's own summary; k6's per-request file and the service's per-request log are summarised into the summary and not kept (several MB a run).
- `remove/round-<n>/{mod,ring}-summary.json`: the same, but after 20 s `cache-3` is killed (`docker compose kill`); the service notices within a quarter of a second and routes around it.
- `remove/round-<n>/ring-r3-summary.json`: every answer on 3 of 5 nodes (`REPLICAS=3`), and `cache-3` is killed: reads go to the next copy.

Run (Docker with Compose v2; Python 3.10+ on the host; keep the HLD01, HLD03 and HLD04 folders beside this one, and build the images once: `docker compose build base01`, then `docker compose build base03`):

```
python run_experiments.py
python make_hld16_data.py
```

Try it by hand: count the keys, then add a node at peak with `hash % N`, and again with the ring.

```
docker compose run --rm driver python keys.py --out /runs/try
ROUTING=mod docker compose up -d --wait db cache-1 cache-2 cache-3 cache-4 cache-5 app
docker compose exec app python -c "import urllib.request as u; print(u.urlopen(u.Request('http://localhost:8000/warm', data=b'{}', method='POST')).read())"
docker compose run --rm -d -e RATE=100 -e DURATION=60s k6 run reads.js
docker compose exec app python -c "import urllib.request as u; print(u.urlopen(u.Request('http://localhost:8000/nodes', data=b'{\"nodes\": [\"cache-1\",\"cache-2\",\"cache-3\",\"cache-4\",\"cache-5\"]}', method='POST')).read())"
docker compose exec app python -c "import urllib.request as u; print(u.urlopen('http://localhost:8000/stats').read())"
```

Then `ROUTING=ring docker compose up -d --wait --force-recreate app`, `FLUSHALL` the nodes (`docker compose exec cache-1 redis-cli FLUSHALL`, and so on), warm again, and repeat. To kill a node instead: `docker compose kill cache-3`.

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/environment.txt`). The numbers show the shape, not production scale: timings change from run to run and machine to machine; quote the saved run. The key counts are exact for these key names and node names: other names give other rings (that's why the spread is measured on 100 of them). `docker compose down -v` when you're done.
