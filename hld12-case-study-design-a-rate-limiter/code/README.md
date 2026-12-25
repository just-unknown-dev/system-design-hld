# HLD12 · Case Study: Design a Rate Limiter · code

A rate limiter, built and measured: a small Python API (three copies) behind nginx, sharing its counts in Redis. It follows the interview flow of the video: the five classic algorithms (fixed window, sliding log, sliding window counter, token bucket, leaky bucket), each as a Lua script that Redis runs in one atomic step and as an in-memory twin; one recorded trace of real traffic replayed through all five; the fixed window's boundary flaw measured live; what each keeps in memory per client; three copies with their own counts, a shared count with a race, and the atomic script; what a check costs; `429` with `Retry-After`, and a polite client next to a hammering one; Redis killed (fail open, fail closed, fall back); and the change request, different limits for free and paid plans, from config. Every number in the video comes from `runs/`.

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, a Linux VM with 24 CPUs; `runs/environment.txt`). The numbers show the shape, not production scale.

| File | What it is |
|---|---|
| `app/lua/*.lua` | The five algorithms as Redis Lua scripts. Each takes the key's state (one hash or sorted set), the limit, the window and the time (empty = Redis's own clock), and returns allowed, remaining, retry-after, reset and, for the leaky bucket, how long the request waits in the bucket |
| `app/limiters.py` | The same five in Python (in memory, one lock per copy), `RedisLimiter` (runs a script; redis-py sends `EVALSHA`, and the script again if Redis lost it) and `RacyRedisLimiter` (the sliding window counter's same steps as separate commands: read, decide in Python, write back) |
| `app/service.py` | The API: `GET /api/...` with `X-Api-Key` → `200`, or `429 Too Many Requests` with `Retry-After`; every answer carries the IETF draft's `RateLimit-Policy` and `RateLimit` fields. `LIMITER=redis\|racy\|local\|none`, `FAIL=open\|closed\|local` (what to do while Redis can't answer; a broken Redis is skipped at once and checked twice a second), `PLANS=plans.json\|plans_v2.json` |
| `app/plans.json` | The rules: a key's plan → algorithm, limit, window. One plan for everyone (`standard`: sliding window counter, 100 a minute), plus one demo plan per algorithm |
| `app/plans_v2.json` | The change request: `free` (100 a minute, the default) and `pro` (1,000 a minute). Only the config changed |
| `app/trace_plan.py` | The traffic we record (seeded): one client for 180 s, one request a second at random moments, and a burst of 150 in 1.5 s at 70 s |
| `app/client.py` | The clients (asyncio, keep-alive, standard library): `trace` (a plan sent on time), `edge` (a minute's quota on each side of a minute boundary, per algorithm), `burst` (1,000 at once), `steady` (a fixed rate over many keys), `failure` (a normal and an abusive client), `manners` (polite vs hammering), `show` (answers as `curl -i` prints them) |
| `app/replay.py` | The recorded trace through all five Lua scripts at the recorded times, and through their Python twins (they must agree) |
| `app/memory.py` | Bytes per client in Redis for each algorithm at its limit (`MEMORY USAGE`, and `used_memory` before and after 2,000 keys) |
| `app/test_limiters.py` | Each algorithm's promise and flaw, tested with a fake clock, in memory and in Redis |
| `app/test_plans.py` | The change request, tested against the running service |
| `gateway/nginx.conf` | nginx 1.31.8: round robin to the copies (`/api/`), or its own `limit_req` first (`/gw/`: a leaky bucket, 100 a minute, 99 waiting), logging each request's arrival |
| `compose.yaml` | Redis 8.12.2 (in memory only), three copies of the API (1 CPU each), nginx (published on `localhost:4720`), a tools container and `redis-benchmark`. Reuses HLD03's image (`hld03-app`) |
| `run_experiments.py` | Runs everything on fresh stacks and saves `runs/` (about 25 minutes; `--only <part>` for one part) |
| `make_hld12_data.py` | Builds the video's data file (`remotion/src/episodes/hld12/hld12Data.ts`) and `output_data_summary.txt` |

The runs in `runs/`:

- `unit/pytest.txt`: the algorithms' tests.
- `trace/plan.json`: the plan. `trace/client.json`: what the client sent and got. `trace/nginx-trace.log`: nginx's own line per request (`$msec $request_time $status $limit_req_status key seq`). `trace/recorded.json`: each request's arrival (`$msec − $request_time`, from the plan's start) and nginx's decision. `trace/replay.json`: every algorithm's decision for every request (Lua in Redis; `luaVsPythonDiffer` = 0 when the twins agree). `trace/copies.json`: how many requests reached the copies.
- `edge/edge.json`: three minute boundaries in a row; for each algorithm, 100 requests in the last 500 ms before the boundary and 100 in the first 500 ms after it; each answer, and the moment Redis checked it (`checkedMs`, from the boundary).
- `memory/memory.json`: bytes per key, per algorithm (and the sliding log at 1,000 a minute).
- `bench/round-<r>/<algorithm>.csv`: `redis-benchmark`'s own summary: checks a second, 50 connections, 200,000 checks on 100,000 random keys, three rounds.
- `distributed/round-<r>/{local,racy,redis}.json`: one key, 1,000 requests from 60 connections through the three copies (after a 200-request warm-up); which copy answered what, and who decided (`sources`: `redis` = the check reached Redis). `distributed/racecount.json`: one more racy burst, and the count Redis was left holding (the lost updates).
- `latency/round-<r>/{none,local,redis}.json`: 300 requests a second for 20 s over 1,000 keys: the times lined up, and each check's own time inside the copy (`X-Check-Us`).
- `failure/{open,closed,local}.json`: Redis killed at 10 s and started at 25 s (the events in the clients' clock), every request of a normal client (1 a second) and an abusive one (30 a second).
- `manners/manners.json` and `manners/curl.txt`: the polite and the hammering client; the 1st, 100th and 101st answers.
- `change/pytest.txt`, `change/{free-customer,acme-pro}.json`, `change/curl.txt`: the change request's tests, 1,500 requests each from a free and a pro key, real answers.

## Run it

Docker with Compose v2, Python 3.10+ on the host. Keep HLD01's and HLD03's folders beside this one, and build their images once:

```
docker compose build base01
docker compose build base03
python run_experiments.py
python make_hld12_data.py
```

`python run_experiments.py --quick` runs the pipeline with tiny runs (a smoke test; delete its `runs/` after).

Try it by hand:

```
docker compose up -d --wait gateway
for i in $(seq 1 101); do curl -s -o /dev/null -w "%{http_code} " -H "X-Api-Key: me" localhost:4720/api/hello; done
curl -i -H "X-Api-Key: me" localhost:4720/api/hello          # 429, Retry-After, RateLimit
docker compose run --rm tools pytest -v test_limiters.py
LIMITER=local docker compose up -d --wait --force-recreate app1 app2 app3 gateway   # three copies, three counts
docker compose run --rm tools python client.py burst /runs/try.json --key you       # 1,000 requests at once
```

Notes: every live part warms the copies up first (a few hundred requests on other keys), so their Redis connections are open before the measured requests: cold copies under a sudden burst timed out on Redis and failed open. The copies give Redis 250 ms per call. The copies check the time with Redis's own clock, so every copy agrees on when a window starts. The fixed and sliding windows are aligned to the clock's minutes. Timings change from run to run and from machine to machine; quote the saved run. The counts mostly don't: the replay is exact; the live boundary test and the race were run three times and their spread is in the data.
