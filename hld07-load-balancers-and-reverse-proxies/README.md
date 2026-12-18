# HLD07 · Load Balancers & Reverse Proxies

Episode 7 of *System Design: High-Level Design*, the first of Act II's building blocks. nginx in front of three copies of a small Python service, pushed and broken on purpose: how nginx picks a copy (round robin, least connections, two random choices, weights, plain and consistent hashing), what happens when one copy is slower, crashes, freezes or disappears (nginx's retries off and on, and the bookings that went through anyway or twice), what layer 4 and layer 7 balancing really balance, and what TLS termination costs on a new connection vs an open one. Then the change request, one copy on a faster machine: round robin, weights and least connections, flat out. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
