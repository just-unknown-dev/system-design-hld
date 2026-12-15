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

The series is mapped at 38 episodes; each one's folder is added here when the episode comes out. Each episode folder holds a `code/` folder; its `README.md` lists every file and the commands to run them.

## Running it

- **Docker** with Compose v2 (Docker Desktop on Windows and macOS). Each episode's `code/compose.yaml` pins every image by digest (Postgres 16.8, nginx 1.31.8, Redis 8.12.2, Python 3.14 slim, Grafana k6 2.3.0), so the first run downloads them. The booking service's image installs its own packages from `app/requirements.txt` (HLD03 adds redis-py, the Redis client).
- **Python 3.10 or newer** on the host for `run_experiments.py` and the checkers (standard library only, no packages).
- HLD02's stack includes HLD01's (`include:` in its `compose.yaml`), so keep the episode folders side by side, as they are here.
- HLD03's service image builds on HLD01's: `run_experiments.py` builds both, and its `code/README.md` shows the two build commands for trying it by hand.
- HLD04 runs HLD01's service image (`hld01-app`) with one worker: build it once with `docker compose build base` in HLD04's `code/` folder (its `code/README.md` shows the commands).

## Notes

- The saved runs are the originals, from one laptop (`runs/environment.txt` in each episode lists the machine, Docker and every version). They show the shape of the results, not production numbers; timings change on every machine and every run.
- `make_hldNN_data.py` in each episode turned the saved runs into the video's data file. It isn't needed to run the examples and won't run outside the video project.
- HLD01 serves the booking code of LLD01, *System Design: Low-Level Design*'s first episode, byte for byte (`app/lld01/`). `check_same_as_lld01.py` compared the two inside the video project's folders; its result is saved in `output_same_as_lld01.txt`. The LLD series' code is in [just-unknown-dev/system-design-lld](https://github.com/just-unknown-dev/system-design-lld).
