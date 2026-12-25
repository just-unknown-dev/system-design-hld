# HLD18 · Distributed Transactions: 2PC, Sagas & the Outbox · code

The change request **"Booking a room now also takes a deposit"**, where the deposit belongs to another service with its own database. One database transaction can't cover both, so this folder tries every way of keeping them in step, and **kills the processes at random moments** (`SIGKILL`: no warning, no cleanup, like a power cut) to count what each way leaves half done:

- **Two-phase commit** with Postgres's own `PREPARE TRANSACTION` across both databases: off by default, then what it costs (timed), and its **blocking problem**: the coordinator dies right after both databases said yes, and another booking of that room waits, through a database restart, until someone resolves it by hand.
- **A saga** run by the bookings service (orchestrated): book, take the deposit, and if the card is declined, cancel the booking (the compensation). Without compensation, with it in memory, and with a saga log and recovery.
- **The dual write**: save the booking, then publish `booking.created` to Kafka (and the other way round), killed hundreds of times: events lost, and events for bookings that were never saved.
- **The transactional outbox**: the booking and its event in one transaction, a relay that publishes them; the same kills: none lost, some sent twice. Then two consumers of those events, a naive one and an **idempotent** one, killed too: deposits taken twice, or not.
- **The choreographed saga**: no orchestrator; the services react to each other's events (outboxes and idempotent consumers on both sides), all five processes killed at random, until it settles.

Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/common.py` | Shared: the databases' and Kafka's addresses, which room and hour booking request *n* asks for, the deposit, and the deposits service's rule for declining a card (about 1 in 10, fixed by a seed) |
| `app/deposits_api.py` | The deposits service (a stand-in for the payments team's): `POST /deposits`, idempotent by key (episode five's idempotency key), its own Postgres |
| `app/twopc.py` | Two-phase commit: `two_phase_commit` (PREPARE in both, the decision logged, COMMIT PREPARED in both), the timed comparison with one database and with two separate commits, and the blocking demo |
| `app/saga.py` | The orchestrated saga three ways: `without_compensation`, `with_compensation`, and `saga_start` / `saga_finish` / `recover` with a saga log |
| `app/writer.py` | The bookings write path: `save_then_publish`, `publish_then_save` (dual writes), `save_with_outbox` |
| `app/relay.py` | The outbox relay: `SELECT … FOR UPDATE SKIP LOCKED`, publish, wait for Kafka's yes, mark sent |
| `app/consumer.py` | Consumers: `take_deposit_naive`, `take_deposit_idempotent` (remembers each event it handled, in the same transaction as the deposit), `settle_booking` (confirm or cancel) |
| `app/chaos.py` | The lab: starts a process, waits until it's ready, lets it work for a random 0–0.5 s, kills it with `SIGKILL`, starts it again… then counts: bookings vs events in Kafka, deposits per booking, half-done bookings |
| `db/bookings.sql`, `db/deposits.sql` | The two databases: HLD01's rooms and overlap rule, plus `outbox`, `sagas`, `coordinator_log`; deposits with `processed_events` and their own `outbox` |
| `compose.yaml` | Postgres 16.8 ×2 (1 CPU each, on disk), Kafka 4.4.0 (one broker, KRaft, 512 MB heap, 2 CPUs), the deposits service, the lab (4 CPUs) |
| `run_experiments.py` | Runs everything on fresh stacks and saves `runs/` (about 20 minutes; `--only <group>` for one part) |
| `make_hld18_data.py` | Builds the video's data file (`remotion/src/episodes/hld18/hld18Data.ts`) and `output_data_summary.txt` |

The runs in `runs/` (every chaos run three times, with different seeded kill moments):

- `twopc/disabled.json`: `PREPARE TRANSACTION` on Postgres as it ships (`max_prepared_transactions = 0`): its error, verbatim.
- `twopc/bench.json`: 500 bookings with their deposits, each way, in 3 interleaved rounds: one database and one transaction (before the change request), two databases with two separate commits (not atomic), and two-phase commit; every booking's time in ms.
- `twopc/block.json`, `block-host.json`: the coordinator killed right after both databases prepared booking 9000 (room 4B, 10:00–11:00). Another booking of 4B, 10:30–11:30, waits; Postgres A is restarted 20 s later (`block-host.json`) and the prepared transaction is still there, so a second try waits again; at 60 s it's resolved by hand (`ROLLBACK PREPARED`: the coordinator's log has no decision). Also: booking another room and reading 4B meanwhile (neither waits), `pg_prepared_xacts`, the locks, `lock_timeout`.
- `saga/<mode>-<seed>.json`: 1,000 booking requests, the orchestrator killed at random until it has asked them all, then started once more, unharmed (the saga's recovery runs then): `none`, `compensate`, `saga`. Every booking's end state against the deposits taken.
- `dual/<mode>-<seed>.json`: the writer killed 100 times: `db-first` (save, then publish) and `kafka-first` (publish, then save); bookings in Postgres vs events in Kafka.
- `outbox/seed-<seed>.json`: the outbox writer and the relay killed 100 times each, at the same time; then the relay drains, unharmed; bookings vs events (lost, duplicated). Then a naive and an idempotent deposits consumer of that topic, killed 100 times each: deposits per booking, and why there were two (the same offset handled twice, or two copies in the topic; a booking can have both, so `make_hld18_data.py` splits them so they add up).
- `choreo/seed-<seed>.json`: the choreographed saga, its five processes (writer, bookings relay, deposits consumer, deposits relay, bookings consumer) killed 60 times each at the same time, then left to settle; every booking's end state.

Run (Docker with Compose v2; Python 3.10+ on the host; keep HLD01's folder beside this one, and build the images once: `docker compose build base01`, then `docker compose build deposits`):

```
python run_experiments.py
python make_hld18_data.py
```

Try it by hand (in Git Bash on Windows, start each `docker compose run` line with `MSYS_NO_PATHCONV=1`, or Git Bash turns `/runs/...` into a Windows path):

```
docker compose up -d --wait
docker compose run --rm lab python chaos.py dual --mode db-first --seed 7 --kills 30 --out /runs/try/dual.json
docker compose run --rm lab python chaos.py outbox --seed 7 --kills 20 --out /runs/try/outbox.json
docker compose run --rm lab python chaos.py saga --mode saga --seed 7 --requests 300 --out /runs/try/saga.json
docker compose exec bookings-db psql -U postgres -d bookings -c "SELECT status, count(*) FROM bookings GROUP BY 1"
```

And two-phase commit's blocking problem, step by step, in two terminals:

```
docker compose run --rm lab python twopc.py coordinator --n 9000 --die-after-prepare
docker compose exec bookings-db psql -U postgres -d bookings -c "SELECT gid, prepared FROM pg_prepared_xacts"
docker compose exec bookings-db psql -U postgres -d bookings -c "INSERT INTO bookings VALUES (9001, '4B', '[2027-01-04 10:30, 2027-01-04 11:30)', 'me', 'confirmed')"
    (this waits; in the other terminal:)
docker compose exec bookings-db psql -U postgres -d bookings -c "ROLLBACK PREPARED 'booking-9000'"
docker compose exec deposits-db psql -U postgres -d deposits -c "ROLLBACK PREPARED 'booking-9000'"
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/environment.txt`). The numbers show the shape, not production scale: how often a random kill lands in the gap between two steps depends on how long each step takes, so the counts change with the machine and the run; quote the saved run. The kills are seeded, but a computer's timing isn't, so a rerun gives different counts with the same shape (the outbox and the idempotent consumer stay at zero lost and zero doubled). `docker compose down -v` when you're done.
