# HLD05 · API Design: REST, gRPC & GraphQL

Episode 5 of *System Design: High-Level Design*. HLD01's meeting-room booking service given a real API three ways over the same Postgres: REST (resources, verbs, status codes, problem details, versions, offset vs cursor pagination, a rate limit's headers), gRPC (a `.proto` file and Protocol Buffers over HTTP/2) and GraphQL (one query for exactly the fields a screen needs). Then the change request, "Clients retry when the network drops": a flaky network, retries with and without idempotency keys, and the database's own count of who was charged twice. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
