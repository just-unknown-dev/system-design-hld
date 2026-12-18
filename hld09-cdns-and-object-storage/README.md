# HLD09 · CDNs & Object Storage

Episode 9 of *System Design: High-Level Design*. The change request, "Users can upload profile photos", done two ways. The naive way keeps each photo's bytes in the database and sends them through the app: how much the database grows, how long a backup takes, how fast the photos are served. The usual way keeps the photo in an S3-style object store (SeaweedFS) and only its name in the database, lets the phone upload straight to the store with a presigned URL (and shows what the signature refuses), keeps a big upload's finished parts with multipart, and serves photos from CDN edges (nginx with `proxy_cache`) in front of a simulated far-away origin: cold vs warm, a crowd with and without the cache lock, cache keys, a TTL and a changed photo, pull vs push. Every number in the video comes from `runs/`.

The code, its runs and every saved output are in [`code/`](code/): start with [`code/README.md`](code/README.md).

The series playlist: https://www.youtube.com/playlist?list=PLDSLKgR7MmOE
