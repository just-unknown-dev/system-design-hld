# HLD03 · Scaling 101: Vertical, Horizontal & Stateless

Episode 3 of *System Design: High-Level Design*. HLD01's booking service, now with logins, scaled two ways: up (one copy given more CPUs) and out (more copies behind nginx). Then why adding a second copy logged everyone out, what sticky sessions fix and what they don't, and the real fix: logins in Redis, so every copy is stateless. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
