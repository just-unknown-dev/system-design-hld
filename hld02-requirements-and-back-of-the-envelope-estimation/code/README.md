# HLD02 · Requirements & Back-of-the-Envelope Estimation · code

The booking system's estimate as a worksheet, then the numbers checked against the real thing: what a booking really costs in Postgres, how big the real answers are, and the latency ladder measured on one laptop. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `estimate.py` | The worksheet: assumptions (marked `assume`) and arithmetic, exact and "envelope" (a day ≈ 100,000 s). `--json` for the data file |
| `compose.yaml` | Includes HLD01's stack as it is (same pinned images) and adds `echo` (a TCP echo server) and `bench` (runs `bench/`), plus a `disk` volume for the SSD rungs |
| `bench/storage.py` | 100,000 bookings in HLD01's schema, then Postgres's own sizes for the table and each index |
| `bench/responses.py` | The real answers through the load balancer, counted in bytes on the wire |
| `bench/ladder.py` | The latency ladder from Python: lock, compress, memory, container round trip, Postgres, HTTP, SSD (`O_DIRECT`), fsync |
| `bench/echo_server.py` | The far end of the container round trip |
| `check_estimate.py` | The estimate against the measurements |
| `run_experiments.py` | Runs all of the above on a fresh stack and saves `runs/` (about 2 minutes) |
| `make_hld02_data.py` | Builds the video's data file (`remotion/src/episodes/hld02/hld02Data.ts`) and `output_data_summary.txt`, with Dean's and Norvig's tables quoted verbatim |

Run (Docker with Compose v2, HLD01's images; Python 3.10+ on the host):

```
python run_experiments.py
python make_hld02_data.py
```

Timings change from run to run and from machine to machine, and the bottom rungs include Python's own cost; quote the saved run.
