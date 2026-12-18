# HLD06 · Case Study: Design a URL Shortener

Episode 6 of *System Design: High-Level Design*, the case study that closes Act I. A URL shortener designed the way an interview expects and built for real: a Python service with Postgres for the links and Redis in front of it, as a cache and as a queue for click counts. The estimate as a worksheet; three ways to make a short code (a counter, a hash with a collision check, a pool of pre-generated keys), each measured, and the birthday problem counted; 301 vs 302 as real answers and in a browser; a million links clicked with a few links getting most of the clicks, Postgres alone vs Redis in front; counting every click inside the redirect vs through a queue; the click writer and the cache killed mid-run. Then the change request, "Custom aliases, and links that expire", tested. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
