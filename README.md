# System Design: High-Level Design · the code

The runnable systems, load tests and saved runs behind **System Design: High-Level Design**, a series on the Just Known YouTube channel: the whole system seen from above (load balancers, databases, caches, queues, replication, sharding, failure), each episode built from real software in Docker and measured on one laptop.

The playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE

Every number in the videos comes from a real run of this code: each episode's runs are saved in its `code/runs/` folder.

## The episodes

### Act I · Thinking at scale

| Episode | Code |
|---|---|
| HLD01 · What Is High-Level Design? | [`hld01-what-is-high-level-design/`](hld01-what-is-high-level-design/) |
| HLD02 · Requirements & Back-of-the-Envelope Estimation | [`hld02-requirements-and-back-of-the-envelope-estimation/`](hld02-requirements-and-back-of-the-envelope-estimation/) |
| HLD03 · Scaling 101: Vertical, Horizontal & Stateless | [`hld03-scaling-101-vertical-horizontal-and-stateless/`](hld03-scaling-101-vertical-horizontal-and-stateless/) |
| HLD04 · Latency, Throughput & Availability | [`hld04-latency-throughput-and-availability/`](hld04-latency-throughput-and-availability/) |
| HLD05 · API Design: REST, gRPC & GraphQL | [`hld05-api-design-rest-grpc-and-graphql/`](hld05-api-design-rest-grpc-and-graphql/) |
| HLD06 · Case Study: Design a URL Shortener | [`hld06-case-study-design-a-url-shortener/`](hld06-case-study-design-a-url-shortener/) |

### Act II · Building blocks

| Episode | Code |
|---|---|
| HLD07 · Load Balancers & Reverse Proxies | [`hld07-load-balancers-and-reverse-proxies/`](hld07-load-balancers-and-reverse-proxies/) |
| HLD08 · Caching | [`hld08-caching/`](hld08-caching/) |
| HLD09 · CDNs & Object Storage | [`hld09-cdns-and-object-storage/`](hld09-cdns-and-object-storage/) |
| HLD10 · Message Queues & Event Streams | [`hld10-message-queues-and-event-streams/`](hld10-message-queues-and-event-streams/) |
| HLD11 · Microservices, API Gateways & Service Discovery | [`hld11-microservices-api-gateways-and-service-discovery/`](hld11-microservices-api-gateways-and-service-discovery/) |
| HLD12 · Case Study: Design a Rate Limiter | [`hld12-case-study-design-a-rate-limiter/`](hld12-case-study-design-a-rate-limiter/) |

### Act III · Data at scale

| Episode | Code |
|---|---|
| HLD13 · Choosing a Database: SQL, NoSQL & Storage Engines | [`hld13-choosing-a-database-sql-nosql-and-storage-engines/`](hld13-choosing-a-database-sql-nosql-and-storage-engines/) |
| HLD14 · Replication | [`hld14-replication/`](hld14-replication/) |
| HLD15 · Partitioning & Sharding | [`hld15-partitioning-and-sharding/`](hld15-partitioning-and-sharding/) |
| HLD16 · Consistent Hashing | [`hld16-consistent-hashing/`](hld16-consistent-hashing/) |
| HLD17 · CAP, PACELC & Consistency Models | [`hld17-cap-pacelc-and-consistency-models/`](hld17-cap-pacelc-and-consistency-models/) |
| HLD18 · Distributed Transactions: 2PC, Sagas & the Outbox | [`hld18-distributed-transactions-2pc-sagas-and-the-outbox/`](hld18-distributed-transactions-2pc-sagas-and-the-outbox/) |
| HLD19 · Search: Inverted Indexes at Scale | [`hld19-search-inverted-indexes-at-scale/`](hld19-search-inverted-indexes-at-scale/) |

The series is mapped at 38 episodes; each one's folder is added here when the episode comes out. Each episode folder holds a `code/` folder; its `README.md` lists every file and the commands to run them.

## Running it

- **Docker** with Compose v2 (Docker Desktop on Windows and macOS). Each episode's `code/compose.yaml` pins every image by digest (Postgres 16.8, nginx 1.31.8, Redis 8.12.2, Python 3.14 slim, Grafana k6 2.3.0; HLD09 adds SeaweedFS 4.58, an S3-compatible object store; HLD10 and HLD18 add Apache Kafka 4.4.0, HLD11 and HLD17 etcd 3.7.5, HLD13 MongoDB 8.3.18, HLD19 OpenSearch 3.10.1), so the first run downloads them. The booking service's image installs its own packages from `app/requirements.txt` (HLD03 adds redis-py, the Redis client; HLD05 adds grpcio, grpcio-tools, protobuf and graphql-core; HLD09 adds boto3, the AWS SDK for Python, with its dependencies pinned; HLD10 and HLD18 add confluent-kafka 2.16.2, the Kafka client; HLD13 adds pymongo 4.20.3, the MongoDB driver).
- **Python 3.10 or newer** on the host for `run_experiments.py` and the checkers (standard library only, no packages).
- HLD02's stack includes HLD01's (`include:` in its `compose.yaml`), so keep the episode folders side by side, as they are here.
- HLD03's service image builds on HLD01's: `run_experiments.py` builds both, and its `code/README.md` shows the two build commands for trying it by hand.
- HLD04 runs HLD01's service image (`hld01-app`) with one worker: build it once with `docker compose build base` in HLD04's `code/` folder (its `code/README.md` shows the commands).
- HLD05's service image builds on HLD01's too (`docker compose --profile build build base` in HLD05's `code/` folder, then `docker compose build api`); its `code/README.md` shows the commands.
- HLD06 and HLD08 run on HLD03's service image (`hld03-app`: HLD01's plus redis-py), with Redis as the cache (and in HLD06 the click queue too): build it once with `docker compose build base01`, then `docker compose build base03`, in the episode's `code/` folder (its `code/README.md` shows the commands). HLD08's database also loads HLD01's schema and HLD04's busy office from their folders, so keep HLD01's, HLD03's and HLD04's folders beside it.
- HLD07 has no image to build: its copies run on the plain Python 3.14 slim image behind nginx, and its `certs` service makes the load balancer's self-signed certificate with `openssl` on the first start.
- HLD09's photos app image builds on HLD01's and adds boto3 (`app/Dockerfile`): `docker compose build base`, then `docker compose build app`, in HLD09's `code/` folder. Its databases load HLD01's schema and HLD04's bookings from their folders, so keep HLD01's and HLD04's folders beside it.
- HLD10, HLD12, HLD13, HLD14, HLD16 and HLD19 build on HLD03's service image (`hld03-app`): `docker compose build base01`, then `docker compose build base03`, in the episode's `code/` folder (HLD10 then `docker compose build app`, which adds confluent-kafka). Keep HLD01's and HLD03's folders beside them; HLD14 and HLD16 also load HLD04's busy office, so keep HLD04's folder there too.
- HLD11 and HLD15 build on HLD01's image (`docker compose build base01`); HLD18 too, then `docker compose build deposits` (its deposits service adds confluent-kafka). Keep HLD01's folder beside them.
- HLD17 has no image to build: its own small key-value store (`code/kvstore/`) runs on the plain Python 3.14 slim image beside a three-node etcd cluster.
- Each episode's `code/README.md` shows its exact commands.

## Notes

- The saved runs are the originals, from one laptop (`runs/environment.txt` in each episode, `runs/env/environment.txt` in HLD07, lists the machine, Docker and every version). They show the shape of the results, not production numbers; timings change on every machine and every run.
- `make_hldNN_data.py` in each episode turned the saved runs into the video's data file. It isn't needed to run the examples and won't run outside the video project.
- HLD01 serves the booking code of LLD01, *System Design: Low-Level Design*'s first episode, byte for byte (`app/lld01/`). `check_same_as_lld01.py` compared the two inside the video project's folders; its result is saved in `output_same_as_lld01.txt`. The LLD series' code is in [just-unknown-dev/system-design-lld](https://github.com/just-unknown-dev/system-design-lld).
