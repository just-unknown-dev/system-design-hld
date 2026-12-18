# HLD08 · Caching

Episode 8 of *System Design: High-Level Design*. HLD04's day view and the paid rooms' prices, with Redis in front of Postgres. First the plain win: the same load on Postgres alone and through a cache-aside cache. Then what goes wrong: a hot key that expires and sends a burst of identical queries to the database (a cache stampede, counted) and its fixes (a lock so one request rebuilds, serving the old answer meanwhile, early refresh, TTL jitter, a local copy of a hot key), and what Redis keeps when it runs out of memory (LRU vs LFU). Then the change request, "Prices must update within one second": how stale the prices really are with a long TTL, a 1-second TTL, delete-on-write, write-through and a lease, and the race that puts an old price back after a delete, counted under stress. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
