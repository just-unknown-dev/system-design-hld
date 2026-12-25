# HLD15 · Partitioning & Sharding

Episode 15 of *System Design: High-Level Design*. The booking service, now sold to 1,000 companies (a few big, most small), splits its 200,000 bookings across four Postgres servers (shards), with a router in the app that picks each booking's shard. First, why shard: how many bookings a second one server takes vs four shards split by the booking's date (range: every new booking lands on the newest shard) vs by a hash of the customer (the writes spread). Then why the shard key decides what stays together: split by the booking's own ID, HLD01's no-double-booking rule breaks and every read asks all four shards (scatter-gather). Then the change request, "One customer is 40% of all traffic", which makes one shard hot, done two ways: a directory that gives the big customer a shard of its own, and splitting the hot key by room. Last, resharding from four shards to five with `hash % N`: how many customers and bookings would have to move. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
