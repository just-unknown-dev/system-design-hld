# HLD17 · CAP, PACELC & Consistency Models

Episode 17 of *System Design: High-Level Design*. Two "data centers" on one laptop (dc1 with two nodes, dc2 with one), joined by one Docker network, and a real partition between them: `docker network disconnect` cuts dc2 off. On etcd (three members), the cut-off member refuses writes and up-to-date reads, while its serializable reads still answer from its own copy, stale; we time the failed writes, a new leader when the leader is the one cut off, and the catch-up after the heal. On our own small quorum store in Python (every key on all three replicas, each request picks W and R, 25 ms added each way between the data centers), we measure four W/R settings with no partition (latency vs stale reads: PACELC's "else") and during the cut (which side still answers: CAP). Then the change request, "Keep accepting bookings when one data center is cut off", done both ways: our store at W 1 · R 1 keeps both sides booking and books rooms twice (found with version vectors), while W 2 · R 2 and etcd make the cut-off side refuse and book no room twice. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
