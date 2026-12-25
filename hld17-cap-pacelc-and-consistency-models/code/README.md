# HLD17 · CAP, PACELC & Consistency Models · code

Two "data centers" on one laptop, and a real network partition between them. **dc1** has two nodes, **dc2** has one, and one Docker network, `wan`, is the link between them. `docker network disconnect hld17_wan <node>` cuts the dc2 node off: its own clients can still reach it, but it can't reach dc1. Then we watch what each side can still do, on two systems that made opposite choices:

1. **etcd** (3.7.5, three members), a CP system: the cut-off member can't write; reads that must be up to date (linearizable) fail there, reads that may be stale (serializable) still answer, from its own copy. We time it all: how long a write waits before it fails, how stale the answers get, how long the majority side needs to elect a new leader when the leader is the one cut off, and how fast the member catches up after the cut heals.
2. **Our own small key-value store** (`kvstore/`, Python, standard library only): every key on all N = 3 nodes, and every request picks how many replicas must answer: **W** for a write, **R** for a read. Messages between the two data centers wait an added 25 ms each way (a delay we set in `node.py`, like a long-distance link). We measure the four settings W/R = 1/1, 2/2, 3/1 and 1/3: latency and stale reads with no partition (PACELC's "else"), and what each side can still do while dc2 is cut off (CAP's "P"). It grows into HLD20's key-value store case study.
3. **The change request, "Keep accepting bookings when one data center is cut off"**: people in both data centers book the same 120 room slots while dc2 is cut off for 14 s, three ways: our store at W = 1, R = 1 (both sides keep booking: AP), our store at W = 2, R = 2 (a majority quorum), and etcd with "book it only if nobody has" transactions (CP). Then every slot is read back from all replicas: a slot with two versions that never saw each other is a room booked twice.

| File | What it is |
|---|---|
| `kvstore/versions.py` | Version vectors ("clocks"): `compare` (after / before / concurrent), `merge`, `newest` (drops what's been superseded, keeps concurrent siblings) |
| `kvstore/store.py` | One replica's data in memory: every key's newest version, or its siblings after a conflict |
| `kvstore/node.py` | A node: a replica (`/replica/<key>`) and a coordinator (`/kv/<key>?w=W` and `?r=R`): it sends every request to all N replicas at once and answers after W (or R) of them, as Dynamo does. `WAN_DELAY_MS`, `REPLICA_TIMEOUT_MS` |
| `kvstore/client.py` | A small client for the store (one kept-open connection) |
| `load/etcdapi.py` | A small client for etcd's JSON gateway: put, get (linearizable or serializable), "create if absent" transactions, status, moving the leader |
| `load/etcd_cut.py` | etcd during a partition: dc1 writes through etcd1 every 50 ms, dc2 writes (4 writers) and reads (both kinds) through etcd3, a fresh write on each side every 100 ms that gives up after 1 s (to see when each side can write again), every member's status every 50 ms, while etcd3 is cut off and healed. `--mode leader` makes etcd3 the leader first |
| `load/quorum.py` | Our store at one W / R: 20 keys written 100 times a second from dc1 (with `--dc2-writes`, half of them from dc2), 100 reads a second from each data center; a read is stale if a newer write of its key had been acknowledged before it began |
| `load/bookings.py` | The change request: 120 room slots, each wanted by one person in each data center a moment apart; then every slot read back from all replicas |
| `compose.yaml` | etcd1 + etcd2 and kv-a + kv-b in dc1, etcd3 and kv-c in dc2, the `wan` link (fixed addresses, so a healed node comes back as itself), and the driver (Python 3.14) on both data centers' networks |
| `run_experiments.py` | Runs everything and saves `runs/` (about 30 minutes; run it in two parts if you like: `--only env|etcd|else|cut|bookings`). It does the cutting and healing; the times come from Docker's own event log |
| `make_hld17_data.py` | Builds the video's data file (`remotion/src/episodes/hld17/hld17Data.ts`) and `output_data_summary.txt` |

What each run does (all saved under `runs/`; we gzipped the big per-request files afterwards to keep the folder small, and `make_hld17_data.py` reads a run either way):

| Part | Runs | What it measures |
|---|---|---|
| `etcd` | 3 × follower cut (35 s each: etcd3 cut off at 8 s, healed at 23 s) and 5 × leader cut (22 s: cut at 5 s, healed at 14 s), mixed in one order | dc1's write latency before and during the cut; every write and linearizable read through etcd3 (4 writers, 2 readers, a 15 s client timeout) and its error text; a fresh write on each side every 100 ms (1 s timeout); serializable reads through etcd3 and how far behind they are; every member's own view of the leader every 50 ms (time to a new leader, when the old one stepped down); how soon etcd3 is useful after the heal |
| `else` | 3 rounds × the four settings W/R = 1/1, 2/2, 3/1, 1/3, 20 s each, a different setting first each round, the store restarted empty before each | write and read latency in each data center, stale reads (a read that began after a newer write of its key was acknowledged, and returned an older one) |
| `cut` | 2 rounds × the four settings, 25 s each, kv-c cut off for 12 s (from about 6 s to 18 s), both data centers writing | what each side can still do: requests answered or refused, stale reads; counted over requests begun from the cut to 1.2 s before the heal (later ones can get through once the link is back) |
| `bookings` | 3 rounds × three modes (our store at 1/1, at 2/2, and etcd), 120 slots each, dc2 cut off for 14 s (from about 8 s) | bookings made, found taken or refused on each side, before / during / after the cut; then every slot read back from all replicas: two concurrent versions = a room booked twice |

Rules: a timed number is the fastest round by p99 (a pause on a laptop only ever adds delay), with every round kept; counts are pooled over all rounds, with each round's count kept (`every`). The cut and heal times are Docker's own event timestamps (`docker events`, followed live during each run), on the same clock as the drivers (both in Docker's VM). Our store's numbers include the 25 ms we add each way between the data centers; etcd's members get no added delay. Seeds are fixed (`--seed 17`).

Run (Docker with Compose v2; Python 3.10+ on the host):

```
python run_experiments.py                     # or in two parts:
python run_experiments.py --only env --only etcd --only else
python run_experiments.py --only cut --only bookings
python make_hld17_data.py
docker compose down -v
```

Try it by hand. Start both clusters, then cut etcd3 off and try to write through it:

```
docker compose up -d --wait
docker compose exec etcd3 etcdctl put room-101 dc2                 # works
docker network disconnect hld17_wan hld17-etcd3-1
docker compose exec etcd3 etcdctl put room-101 dc2                 # waits, then fails
docker compose exec etcd3 etcdctl get room-101 --consistency=s     # answers, from etcd3's own copy
docker compose exec etcd1 etcdctl put room-101 dc1                 # the majority side still works
docker network connect --ip 10.170.17.23 hld17_wan hld17-etcd3-1
```

And our store: write with W = 1, read from the other data center with R = 1 and R = 2:

```
docker compose run --rm driver python -c "from client import KV; print(KV('kv-a').put('room-101', 'dc1', {}, 1))"
docker compose run --rm driver python -c "from client import KV; print(KV('kv-c').get('room-101', 1)); print(KV('kv-c').get('room-101', 2))"
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/environment.txt`). The numbers show the shape, not production scale: timings change from run to run and machine to machine; quote the saved run. The added 25 ms between data centers is ours, in code; etcd's members get no added delay (they sit on one laptop). `docker compose down -v` when you're done.
