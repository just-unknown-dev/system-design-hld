# HLD04 · Latency, Throughput & Availability

Episode 4 of *System Design: High-Level Design*. HLD01's booking service with one worker and a new page, the day view, pushed until it bends: latency as percentiles (why p99, not the average), throughput and Little's law, how busy a server can get before the wait explodes (the knee), what an SLO like "p99 under 200 ms" leaves you, and availability: the nines, error budgets, and a page with three dependencies that each fail 1 request in 100, in a row and with spares. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
