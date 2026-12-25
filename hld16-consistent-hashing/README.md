# HLD16 · Consistent Hashing

Episode 16 of *System Design: High-Level Design*. The change request, "Add a fifth cache node at peak", done two ways. The booking service keeps HLD04's day view (2,400 different answers) on four Redis nodes in front of Postgres, and the app picks each answer's node itself. The naive way picks it with `hash % N`: when N changes, almost every key gets a new node, so a full cache acts empty and every miss lands on the database. The usual way puts the nodes and keys on a consistent-hash ring with virtual nodes, so only the keys the new node takes move. First a million keys, counted exactly with the service's own routing code: how many move when a fifth node joins or one of four dies, from which node to which, and how evenly the ring spreads them with 1 to 1,000 points per node, over 100 different rings; then weights, copies on the next distinct nodes, and how long a lookup takes. Then the real system at 100 requests a second: a fifth node joins mid-run, or a node is killed, with `hash % N` and with the ring, and the hit rate, the queries to Postgres and the latency second by second. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
