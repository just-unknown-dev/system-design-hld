# HLD10 · Message Queues & Event Streams · code

The booking service from HLD01, with the change request **"send a confirmation email for every booking"**, and a mail service that is slow and sometimes fails (a stand-in we wrote, `mail/mail.py`). First the email is sent inside the booking request; then the booking service only publishes a "booking created" event to **Apache Kafka 4.4** (one broker in KRaft mode), and **email workers** in a consumer group send the emails. Then everything a queue or a log brings with it: what happens to bookings when the mail service is down, a morning burst absorbed by Kafka while the workers catch up (consumer lag sampled every 250 ms), adding workers to the group (and the fourth that gets no partition), ordering with and without a key, workers killed mid-batch (at-most-once vs at-least-once vs idempotent emails), a poison message and a dead-letter topic, a new consumer group replaying the whole log (vs a plain queue, a Redis list), and what retention does to a consumer that falls too far behind. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/service.py` | The booking service: `POST /bookings` saves a booking in Postgres (HLD01's table: overlapping bookings refused), then `EMAIL=none` answers, `EMAIL=sync` sends the email inside the request (and rolls the booking back if it can't), `EMAIL=kafka` publishes the event to Kafka (keyed by room, `acks=all`, waits for the broker's ack) and answers |
| `app/worker.py` | The email worker: one consumer in a consumer group. Reads up to 50 events at a time, sends them 10 at once, commits after (`COMMIT=after`, at-least-once) or before (`COMMIT=before`, at-most-once); `KEYS=1` sends each email with an `Idempotency-Key`; `DLQ=1` parks an email the mail service keeps refusing in the dead-letter topic after 3 tries; a 503 or a dead connection is retried with a growing wait |
| `app/Dockerfile` | HLD03's image (Python 3.14, psycopg, redis-py) + `confluent-kafka==2.16.2` (librdkafka 2.16.0 inside) |
| `mail/mail.py` | The stand-in mail service: each send takes a random time (lognormal, median 200 ms, spread 0.7: about 1 in 100 over a second), 1 in 50 fails with 503, an address without `@` gets 400; `Idempotency-Key` repeats are answered, not sent again; `POST /outage {"seconds": N}` makes every send fail at once with 503 for N seconds (the outage test); its log of everything it did is on a volume |
| `db/rooms.sql` | 100 rooms for the morning burst, on HLD01's schema |
| `compose.yaml` | Kafka 4.4.0 (KRaft, one node, 512 MB heap, 2 CPUs), Postgres 16.8 (1 CPU), the mail service (1 CPU), the booking service (2 CPUs), email workers (half a CPU each), Redis (only for the plain-queue comparison), k6 and a Python driver |
| `load/book.js` | k6: bookings at `RATE` a second for `DURATION` (at random moments, or exactly on the beat with `SPREAD=0`); booking i takes room i % 100 for hour i / 100, so none overlap |
| `load/lag.py` | Samples a group's lag every 250 ms: each partition's end offset minus the group's committed offset (Kafka's own definition, the `LAG` column of `kafka-consumer-groups.sh`), and the group's members |
| `load/produce.py` | Writes booking events straight into a topic (for the crash tests, the poison message and the replay) |
| `load/ordering.py` | 50 rooms × 10 events each, written room by room in order, keyed by room or not (no key: each event goes to a random partition; librdkafka's sticky batching is turned off so that it really is per event); 3 consumers in a group handle them one at a time (or 10 at a time); counts each room's pairs of events handled in the wrong order |
| `load/queue_vs_log.py` | After the workers have read everything: a new consumer group reads the topic from offset 0; the same events through a Redis list (`LPUSH` / `BRPOP`) leave nothing for a second reader |
| `load/retention.py` | A producer at 40 events a second for a minute, one consumer that handles 20 a second (it fetches only a few events ahead, so it can't hoard them), on a topic that keeps events 20 s: how many were deleted before anyone read them, and where the consumer had to jump forward |
| `run_experiments.py` | Runs everything on a fresh stack and saves `runs/` (about 40 minutes in all; `--only <group>` for one part, e.g. `--only burst scaleout`: we ran it in two parts of about 15 and 25 minutes) |
| `make_hld10_data.py` | Builds the video's data file (`remotion/src/episodes/hld10/hld10Data.ts`) and `output_data_summary.txt` |

The runs in `runs/` (timed runs three times, interleaved, because a laptop pauses now and then; counts once, or three times when they're random):

- `latency/round-<n>/{none,sync,kafka}.*`: 25 bookings a second at random moments for 30 s: no email, the email inside the request, the email through Kafka (3 workers). `.txt` / `.json` are k6's own summary, `-requests.csv` every request, `-inbox.csv` the mail service's log (what, booking, sender, asked at, done at), `-lag.csv` the group's lag, `-workers.jsonl` the workers' log (every batch).
- `outage/{sync,kafka}.*`: 25 bookings a second for 60 s; 20 s in, the mail service is told to fail every send with 503 for 20 s (`-events.json`: when, by its own clock). We first stopped its container instead, but then the booking service waited on Docker's name lookups, not on the mail service, so that run wasn't used (see `sources.md`).
- `burst/round-<n>/workers-<w>.*`: the morning burst, 2,000 bookings in 5 s (400 a second, on the beat) through the booking service, drained by 1, 2, 3 or 4 workers from the start (the topic has 3 partitions).
- `scaleout/scaleout.*`: one burst with one worker; another joins every 12 s (plus its start) until there are four; the workers' logs show each rebalance (which partitions each worker gave back and got). `-members.txt` / `-describe.txt` are `kafka-consumer-groups.sh`'s own answers with four workers in the group, `-joined.json` when each joined.
- `ordering/{keyed,unkeyed,keyed-threads}-<seed>.json`: the ordering test, three seeds.
- `delivery/round-<n>/{before,after,keys}.*`: 600 bookings, one worker killed with SIGKILL in the middle of a batch 8 times (at a random moment 0.2–1.2 s after the batch started; started again at once): commit before sending, commit after, commit after + idempotency keys. The worker is stopped only after its last batch is done. `-kills.json` when each kill and restart happened.
- `dlq/{no-dlq,dlq}.*`: 600 bookings, one with a broken address, 3 workers; without a dead-letter topic (stopped after 30 s) and with one (`-dlq-topic.txt`: the parked event, read back with `kafka-console-consumer.sh`).
- `replay/`: 2,000 bookings read by the email workers, then by a new group (`analytics`) from offset 0, and the same events through a Redis list.
- `retention/`: the slow consumer on a topic with `retention.ms=20000`.
- `environment.txt`, `kafka-broker-config.txt`: versions and the broker's own settings (`kafka-configs.sh`).

Run (Docker with Compose v2; Python 3.10+ on the host; keep the HLD01 and HLD03 folders beside this one, and build the images once: `docker compose build base01`, `docker compose build base03`, then `docker compose build app`):

```
python run_experiments.py
python make_hld10_data.py
```

Try it by hand: the email inside the request, then through Kafka.

```
EMAIL=sync docker compose up -d --wait db kafka mail app
docker compose run --rm -e RATE=25 -e DURATION=20s k6 run book.js
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic bookings --partitions 3
EMAIL=kafka docker compose up -d --wait app
docker compose --profile workers up -d --scale worker=3 worker
docker compose run --rm -e RATE=25 -e DURATION=20s k6 run book.js
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group emails
```

Then a burst, and watch the lag (in another terminal), and add a worker while it drains:

```
docker compose run --rm driver python lag.py --topic bookings --group emails --out /runs/try-lag.csv --seconds 60
docker compose run --rm -e RATE=400 -e DURATION=5s -e SPREAD=0 k6 run book.js
docker compose --profile workers up -d --no-recreate --scale worker=4 worker
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group emails --members
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, `runs/environment.txt`). The numbers show the shape, not production scale: one Kafka broker on two CPUs, workers on half a CPU each, and a mail service whose slowness is our own setting. Timings change from run to run and machine to machine; quote the saved run. `docker compose --profile workers --profile load --profile queue down -v` when you're done.
