# HLD14 · Replication · code

The booking service with its data on **one Postgres primary and two streaming replicas** (hot standbys). The replicas copy the primary with `pg_basebackup`, then receive its write-ahead log (WAL) as it's written and replay it, answering reads meanwhile. `replica1` sits next to the primary; `replica2`'s changes travel through `link`, a small proxy that holds every packet 25 ms each way (a replica in another region).

First the change request, **"Reads are 95 % of traffic: add read replicas"**: the same 95 / 5 traffic, flat out, with reads on the primary, then spread over one and two replicas. Then what copies cost: **replication lag** per write (idle, under a write load, and with a replica that can't keep up), the **stale read** right after a save and three ways to get **read-your-writes**, **monotonic reads** across two replicas, what **synchronous replication** adds to every commit (and what happens to writes when the synchronous replica freezes), and a **failover**: the primary killed, a replica promoted, how long writes were down, and which acknowledged writes were lost. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `db/primary-init.sh` | The primary's first start: a `replicator` role that may only replicate, its line in `pg_hba.conf`, an index for "my bookings", and the lag probe's table. Replication itself needs no settings in Postgres 16 (`wal_level = replica` and 10 WAL senders are the defaults) |
| `db/replica.sh` | A replica's entrypoint: `pg_basebackup -R -C -S <name>` on its first start (a full copy, a replication slot, and the settings to follow the primary), then Postgres as a hot standby |
| `link/link.py` | A slow network link: passes TCP on to the primary, holding every chunk `DELAY_MS` before passing it on, in order, both ways (nothing lost, nothing reordered: only distance) |
| `app/router.py` | Where each query goes: every write to the primary; reads by `READS`: `primary`, `replicas` (round robin), `sticky` (read-your-writes by time: the primary for `STICKY_MS` after your write), `lsn` (read-your-writes by log position: a replica once it has replayed your write, else the primary), `pinned` (monotonic reads: one person, one replica) |
| `app/service.py` | The service (HLD01's HTTP handler): `POST /bookings` (on the primary; answers the write's LSN and sets a `wrote=<lsn>~<ms>` cookie), `GET /my-bookings?person=` (read where `READS` says), `GET /day` (HLD04's day view), `GET /stats`. `WRITE_COMMIT=remote_apply` makes each write wait until the synchronous replica has applied it |
| `compose.yaml` | Postgres 16.8 ×3 (1 CPU each; data on Docker volumes, so a commit's flush is a real disk flush), `link`, our service (2 CPUs, on HLD03's image: Python 3.14 + psycopg), k6 and a Python driver |
| `load/mix.js` | k6: 95 % day views, 5 % new bookings, `VUS` people flat out (each asks again as soon as it gets an answer) |
| `load/lag.py` | Replication lag per write: a probe row written on the primary every 20 ms, a watcher on the replica looking for it every millisecond; lag = first seen on the replica − "done" on the primary (one clock). Optional write load (`--writers`), and `pg_stat_replication` sampled every 100 ms |
| `load/stale.py` | Save, then look: each try is a new person who books, then lists their bookings straight away (and with `--reads N`, N times, `--gap-ms` apart), sending back the write's cookie as a browser would. Counts first reads that miss the new booking, and tries that saw it and then didn't |
| `load/commits.py` | Commit latency: one connection, one booking per transaction, `synchronous_commit` as asked, every commit timed. `--threads`: writers flat out, every commit's end time kept (for the freeze) |
| `load/failover.py` | Writers flat out on the primary, each acknowledged booking remembered (and which primary acknowledged it); when the primary dies, a watchdog (a TCP connect to the primary's address every 100 ms; 3 failed in a row) promotes `--promote` (replica1 or replica2) with `pg_promote()` and the writers move to it; then every booking the old primary acknowledged is looked for on the new one |
| `load/common.py` | Connections, booking slots that never clash, the background write load (4 writers, 100 bookings per transaction) |
| `run_experiments.py` | Runs everything on fresh stacks and saves `runs/` (about 26 minutes on the laptop; `--only <group>` for one part) |
| `make_hld14_data.py` | Builds the video's data file (`remotion/src/episodes/hld14/hld14Data.ts`) and `output_data_summary.txt` |

The runs in `runs/` (timed runs three times, interleaved, because a laptop pauses now and then):

- `replicas/round-<n>/{0,1,2}.*`: 24 people flat out for 20 s, 95 % day views and 5 % bookings; reads on the primary (0), on replica1 (1), round robin over both replicas (2); writes always on the primary. `.txt` / `.json` are k6's own summary, `-requests.csv` every request (k6's raw rows are turned into it, then deleted), `-counts.json` the reads each server answered and each container's CPU seconds.
- `lag/round-<n>/{idle,busy,slow}.*`: 20 s of probes (one every 20 ms) watched on replica1: no other writes; 4 writers making bookings (100 per transaction) as fast as the primary takes them; the same with replica1 limited to a quarter of a CPU (`docker update --cpus 0.25`; the watcher looks every 10 ms there, so its own looking doesn't eat the replica's quarter CPU). Every probe's "done" and "first seen" times, and `pg_stat_replication` every 100 ms.
- `stale/round-<n>/{near,far,sticky,lsn,remote-apply}.*`: 1,000 people (4 at a time) book and read straight away while the write load runs: reads from replica1 (`near`), from replica2 (`far`, 25 ms away), then three fixes on replica2: the primary for 1 s after your write (`sticky`); wait for replica2 to replay your write's LSN, up to 1 s (`lsn`); writes that wait for replica2 to apply them (`remote-apply`, `synchronous_commit = remote_apply`). Every try's write, read, where it was read and what the replica had replayed; `-counts.json` the service's own counts (and every LSN wait).
- `monotonic/round-<n>/{replicas,pinned}.*`: 1,000 people book and read 5 times, 10 ms apart, from both replicas (replica2 is 25 ms away), round robin vs pinned (one person, one replica).
- `sync/round-<n>/{async,sync-near,apply-near,sync-far}.*`: 1,000 bookings one after another, each its own transaction: asynchronous replication; synchronous with replica1 (`on`: replica1 has flushed it; `remote_apply`: replica1 has applied it); synchronous with replica2, 25 ms away.
- `stall/{first,any}.*`: 4 writers flat out for 12 s while replica1 is frozen (`docker pause`) from 4 s to 8 s; the primary waits for `replica1`, then for `ANY 1 (replica1, replica2)`. Every commit's time; `-host.json` when the pause and the unpause happened.
- `failover/{async-near,async-far,sync-far}-<n>.*`: 8 writers flat out, SIGKILL 3 s in (`docker compose kill -s SIGKILL`): `async-near`, the primary killed and replica1 promoted; `async-far`, the primary and `link` killed together (the whole site goes dark) and replica2 promoted; `sync-far`, the same with replica2 synchronous. 5 rounds each, every round on a fresh stack. When bookings were lost, the old primary is started again on its own disk: `-old-primary.json` says how many of them it still has.

Run (Docker with Compose v2; Python 3.10+ on the host; keep the HLD01, HLD03 and HLD04 folders beside this one, and build the images once: `docker compose build base01`, then `docker compose build base03`):

```
python run_experiments.py
python make_hld14_data.py
```

Try it by hand: a primary, two replicas, and where they are.

```
docker compose up -d --wait primary replica1 replica2 link app
docker compose exec primary psql -U postgres -d booking -c "SELECT application_name, state, sync_state, replay_lag FROM pg_stat_replication"
docker compose run --rm driver python lag.py --name try/lag --seconds 10 --writers 4
```

Then read replicas, and a stale read:

```
READS=replicas REPLICAS=replica1,replica2 docker compose up -d --wait app
docker compose run --rm -e VUS=24 -e DURATION=20s k6 run mix.js
READS=replicas REPLICAS=replica2 docker compose up -d --wait app
docker compose run --rm driver python stale.py --name try/stale --tries 1000 --writers 4
READS=lsn REPLICAS=replica2 docker compose up -d --wait app
docker compose run --rm driver python stale.py --name try/lsn --tries 1000 --writers 4
```

And a failover (in a second terminal, kill the primary while the writers run: `docker compose kill primary`):

```
docker compose run --rm driver python failover.py --name try/failover
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/environment.txt`). The numbers show the shape, not production scale: lag, commit times and failover times change from run to run and machine to machine; quote the saved run. All three servers share one laptop's disk, CPU and virtual network, so "far away" is `link`'s 25 ms, not a real region, and two replicas don't get two whole machines' worth of CPU. Each server's 1-CPU limit is a CPU quota (so much CPU time per tenth of a second): under the write load the primary most likely uses it up early in each tenth and then waits, which would explain the pauses of up to about 80 ms seen there (slow bookings, the lag's tail; not measured directly). `docker compose down -v` when you're done.
