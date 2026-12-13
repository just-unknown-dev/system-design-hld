# HLD03 · Scaling 101: Vertical, Horizontal & Stateless · code

HLD01's booking service, with logins, scaled two ways: **up** (one copy given more CPUs) and **out** (more copies behind the load balancer). Then the catch with scaling out: logins kept in each copy's memory, round robin, sticky sessions, and logins moved to Redis so every copy is stateless. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/sessions.py` | Where a login is kept: `MemorySessions` (a dict in this copy's memory) or `RedisSessions` (Redis, shared by every copy; each login expires after an hour) |
| `app/web.py` | HLD01's service as it is (`import server`), plus `POST /login` (sets the `sid` cookie) and `GET /me` (401 "please log in" when this copy doesn't know the cookie) |
| `app/Dockerfile`, `app/requirements.txt` | Builds on HLD01's image (`hld01-app`) and adds the Redis client (redis-py 8.2.0) |
| `compose.yaml` | Postgres (HLD01's schema), Redis, up to four copies (`app-1` … `app-4`), nginx, k6. `SESSIONS`, `LB` and `APP_CPUS` pick the setup |
| `lb/rr-1.conf` … `lb/rr-4.conf` | nginx, round robin over 1 to 4 copies |
| `lb/sticky-3.conf`, `lb/sticky-4.conf` | nginx, sticky sessions: `sticky cookie srv_id` pins each user to the copy that served them first |
| `load/flat_out.js` | k6: 64 users reading free rooms as fast as the setup answers, 30 s (the capacity) |
| `load/users.js` | k6: 60 people who log in once, then open a page that needs the login every 200 ms; a 401 counts as "logged out" and they log in again |
| `load/session_cost.js` | k6: 300 logged-in page views a second, to compare logins in memory with logins in Redis |
| `run_experiments.py` | Runs everything on a fresh stack each time and saves `runs/` (about 25 minutes) |
| `make_hld03_data.py` | Builds the video's data file (`remotion/src/episodes/hld03/hld03Data.ts`) and `output_data_summary.txt` |

The runs in `runs/`:

- `scale/up-<n>-cpu.*`: one copy with 1, 2, 4 and 8 CPUs, flat out.
- `scale/out-<n>-copies.*`: 1 to 4 copies with 1 CPU each, flat out.
- `sessions/<name>-summary.json` and `-per-second.csv`: each session run's pages (ok, logged out, failed), users logged out at least once, and which copy answered, per second. `-events.txt` says when a copy was added, killed or restarted. `<name>.txt` and `.json` are k6's own summary of the run (its raw rows are counted, then deleted).
- `cost/memory.*`, `cost/redis.*`: page times with logins in memory and in Redis.

Run (Docker with Compose v2; Python 3.10+ on the host; keep HLD01's folder beside this one):

```
python run_experiments.py
python make_hld03_data.py
```

Try it by hand: two copies, logins in memory, round robin. Build the images (ours builds on HLD01's), log in, then ask "who am I?" a few times:

```
docker compose build base
docker compose build app-1
SESSIONS=memory LB=rr-2 docker compose up -d db redis app-1 app-2 lb
curl -s -c cookies.txt -X POST localhost:18083/login -d '{"user": "ana"}'
curl -s -b cookies.txt -i localhost:18083/me
```

Some answers come from the copy that has your login (200), the others from the copy that doesn't (401). Start it again with `SESSIONS=redis`, and every copy knows you.

Timings change from run to run and from machine to machine; quote the saved run.
