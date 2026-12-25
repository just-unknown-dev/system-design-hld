# HLD11 · Microservices, API Gateways & Service Discovery

Episode 11 of *System Design: High-Level Design*. The change request, "The payments team wants to deploy on its own schedule", on the booking app with three parts (bookings, payments, notifications), built two ways from the same Python code: one process (a monolith, the parts calling each other with plain function calls) and three services behind an API gateway (nginx with an auth check, a limit per person and routing by path), each service with its own schema and login in one Postgres. Then it measures what changes: what one network hop costs next to a function call, a page that needs all three parts (one call after another, or all at once), what the gateway turns away, what a deploy under traffic breaks in each wiring, how a slow payments service takes down the bookings service that calls it (and what a timeout and a fallback do about it), and how callers find services (Docker's DNS, and a registry with leases in etcd) when a copy crashes or stops. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
