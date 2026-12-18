# HLD07 · Load Balancers & Reverse Proxies · code

nginx in front of three copies of a small Python service, pushed and broken on purpose: how nginx picks a copy (round robin, least connections, two random choices, weights, hashing), what happens when one copy is slower, twice as fast, crashes, disappears or freezes, what layer 4 and layer 7 balancing really balance, and what TLS termination costs. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/app.py` | The service: `GET /page` does about 10–11 ms of CPU work (timed alone inside a copy: `runs/env/environment.txt`; under load on this laptop it took 9–30 ms, median 15: see `work` in the summaries) and answers `{"copy": "app-2"}` (and the header `X-Served-By`); `POST /bookings` does the same work and books the id it was sent (one line in `/tmp/bookings.log`); `GET /health`; `GET /stats` (requests answered, seconds spent working). One process, one thread: one request at a time, the rest wait their turn; any number of keep-alive connections |
| `app/machine.sh` | Runs `app.py` on a "machine" that outlives it, so a crash of the program (`kill -9`) leaves the machine's address up: new connections are refused at once, as on a real server |
| `lb/nginx.conf` | The load balancer (nginx 1.31.8, open source): `:80` HTTP (layer 7), `:443` the same over TLS (nginx holds the certificate; the copies only see plain HTTP), `:81` TCP (layer 4: whole connections) |
| `lb/upstreams/*.conf` | How nginx picks a copy, one file per method: `round-robin`, `least-conn`, `random-two`, `weighted`, `hash-<n>`, `consistent-<n>`; and for failures, `failover` (short timeouts, retries on), `failover-no-retry`, `failover-retry-post` |
| `lb/active-health-check.conf` | An *active* health check (`health_check`), which is NGINX Plus only: open-source nginx rejects it (`runs/env/active-health-check-test.txt`) |
| `compose.yaml` | The copies `app-1`…`app-4` (1 CPU each; `APP<n>_WORK` makes one slower or faster), `certs` (makes the self-signed certificate with `openssl`), `lb`, and k6 |
| `load/traffic.js` | k6: `RATE` requests a second at random moments (open load), optionally some bookings (`POST_PCT`), new connections (`NEW_CONN=1`) or another target (`TARGET`); one log line per request (which copy, how long, what status) |
| `load/flat_out.js` | k6: `USERS` people asking again the moment they're answered: the most the copies can answer |
| `load/users.js` | k6: 1,000 users, one request each with `?user=u0001`…: which copy each user lands on |
| `load/clients.js` | k6: three clients on one connection each (40, 20 and 10 requests a second): layer 4 vs layer 7 |
| `run_experiments.py` | Runs everything on fresh stacks and saves `runs/` (about 30 minutes); `--only <part>` reruns one part |
| `make_hld07_data.py` | Builds the video's data file (`remotion/src/episodes/hld07/hld07Data.ts`) and `output_data_summary.txt` |

The runs in `runs/` (each k6 run keeps k6's own summary, `.txt` and `.json`; every request's line comes back over k6's stderr and is boiled down into `-summary.json`, with totals, each copy's share and times, and `-seconds.csv`, second by second; nothing per request is written during a run). Summaries of open-load runs also have `work`: each copy's own count (`GET /stats`) of the requests it answered, the milliseconds one took, and how busy it was:

- `env/`: versions, the time of one request's work, `nginx -t` on every config, the active-health-check test, the certificate.
- `layers/round-<n>/<mode>`: a request straight to a copy, through nginx at layer 4, at layer 7, over TLS on a reused connection and over TLS with a new connection each time (50 a second, the copies doing no work, so only the path is timed).
- `slow/round-<n>/<method>`: app-3 on a slower machine (four times the work per request), 60 requests a second: `round-robin`, `least-conn`, `random-two`, and `equal-round-robin` (three equal copies, the same load).
- `weights/round-<n>/<method>`: the change request, app-1 on a machine twice as fast (half the work): `round-robin`, `weighted` (`weight=2`), `least-conn`, flat out (`-flat-out`) and at 120 requests a second.
- `hash/users.csv`: which copy each of 1,000 users landed on with 3, 4 and 2 copies, plain hashing and consistent hashing.
- `l4l7/round-<n>/<l4|l7>`: three clients (40, 20 and 10 requests a second), one connection each: which copy answered each client's requests.
- `fail/round-<n>/<run>` and `fail/gone`: 40 requests a second, 1 in 5 a booking; at 8 s app-2 fails. `crash-no-retry` and `crash` (its program is killed with `kill -9`, the machine stays up; nginx retries off, then on), `frozen` (`docker pause`: the machine freezes for 15 s, then wakes up), `frozen-retry-post` (the same, with nginx told to retry bookings too), three rounds each; and once, `gone` (`docker kill`: the whole machine disappears). Each summary also has what nginx's own log says (which copies each request tried, verbatim lines of the first failures) and every copy's bookings: bookings the user was told failed but a copy made anyway, and bookings made twice.

Before each k6 run the script waits while another project's load generator is running on the same Docker, and every summary records the other Compose projects that were up (`otherStacks`). Timed parts run three rounds, interleaved, because a laptop pauses now and then; the video shows each method by its fastest round (a pause only adds delay) and draws every round. Counts (requests per copy, users moved, errors, bookings) are exact; the failure counts depend on which requests were in flight at that moment, so each failure runs three times and the video shows the middle round with all three beside it.

Run (Docker with Compose v2; Python 3.10+ on the host, standard library only):

```
python run_experiments.py
python make_hld07_data.py
```

Try it by hand:

```
docker compose up -d --wait lb
curl -s localhost:18070/page            # again and again: app-1, app-2, app-3, app-1...
docker compose cp lb:/certs/lb.crt .    # the load balancer's self-signed certificate
curl -s --cacert lb.crt https://localhost:18071/page   # over TLS: the copy says the user came in over https
curl -s localhost:18072/page            # layer 4 (TCP): nginx adds no headers, so the copy can't be told
docker compose exec lb sh -c "cp /etc/nginx/lb/upstreams/least-conn.conf /etc/nginx/upstream.conf && nginx -s reload"
docker compose run --rm -e RATE=150 k6 run traffic.js
docker compose pause app-2              # freeze a copy mid-load (unpause to wake it)
docker compose down -v
```

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, a Linux VM with 24 CPUs; `runs/env/environment.txt`), with every container limited to its own CPUs. The numbers show the shape, not production scale: real load balancers handle far more, and real copies do real work. Quote the saved run.
