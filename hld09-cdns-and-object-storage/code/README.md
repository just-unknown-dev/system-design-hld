# HLD09 · CDNs & Object Storage · code

The change request: **"Users can upload profile photos."** The booking service gets them two ways. The naive way keeps each photo's bytes in the database and sends them through the app. The usual way keeps the photo in an **object store** (S3-style: buckets, keys, objects), keeps only its name in the database, lets the phone upload straight to the store with a **presigned URL**, and serves photos from a **CDN edge** (nginx with `proxy_cache`) in front of a far-away origin. Every number in the video comes from `runs/`.

| File | What it is |
|---|---|
| `app/photos.py` | The photos app: `GET /users/<id>/photo?from=db` (the bytes from Postgres, through the app), `GET /users/<id>/photo` (a 302 redirect to the CDN edge), `POST …/upload-url` (checks the size, type and SHA-256, then signs an upload URL), `POST …/uploaded` (checks the object, saves its name), `PUT /users/<id>/photo` (a proxied upload, for comparison), `GET /stats` (bytes in, out and to the store; CPU time) |
| `app/store.py` | The object store as the app sees it (boto3, the AWS SDK for Python): `sign_upload()` signs a PUT URL for exactly one key, type and size, for 5 minutes |
| `app/pngs.py` | The test photos: valid PNG files made from a seed (a head-and-shoulders shape on a coloured background, with grain), about 100 to 350 KB, the same bytes every time. No downloads |
| `app/load_photos.py` | Gives users 1..N a photo: in the database (`bytea`), in the object store (its name in the database), or both |
| `app/upload_check.py` | The same 50 photos uploaded through the app and with presigned URLs (bytes and CPU from `/stats`); then the signed URL used as signed, and changed in one way each time |
| `app/multipart_resume.py` | A 64 MB file cut off at 44 MB, as one PUT and as 8 parts of 8 MB; the phone's side writes to a plain socket, so the cut is a real closed connection |
| `app/edge_check.py` | One photo under a fixed name with a 10-second TTL, asked for at the edge step by step: miss, hit, revalidation (304), replaced under the same name, `?v=2`, a cache key without the query string, a new name |
| `far/far.py` | The distance to the origin, simulated: every request waits **80 ms**, then goes on to the store. Counts every trip (origin hits) by edge and status |
| `edge/nginx.conf` | nginx as a CDN edge: `proxy_cache`, the cache key, `proxy_cache_lock`, `proxy_cache_revalidate`, `X-Cache-Status`; also `/noquery/` (a key without the query string) and `/nolock/` (no cache lock) |
| `store/s3.json` | Who may use the object store: only the app's key (a local test key) may write; `load_photos.py` sets a bucket policy that lets anyone read a photo |
| `db/init.sh`, `db/users-*.sql` | Two copies of the booking database (HLD01's schema, HLD04's 10,058 bookings): `blobs` with a `photo bytea` column, `keys` with a `photo_key text` column |
| `load/serve.js` | k6: 8 people asking the app for photos, each asking again the moment they're answered (`MODE=db` or `url`) |
| `load/edge.js` | k6: `MODE=pass` (one person, every photo once) or `MODE=crowd` (20 people, 10,000 requests, popular photos asked for far more often: photo k in proportion to 1/k) |
| `compose.yaml` | Postgres 16.8, SeaweedFS 4.58 (the S3-compatible object store), the app (1 CPU), `far`, `edge-a` and `edge-b` (nginx 1.31.8, 1 CPU each), the tools and k6. Reuses HLD01's image (`hld01-app`) |
| `run_experiments.py` | Runs everything on a fresh stack and saves `runs/` (about 15 minutes) |
| `make_hld09_data.py` | Builds the video's data file (`remotion/src/episodes/hld09/hld09Data.ts`) and `output_data_summary.txt` |

The runs in `runs/`:

- `blobs/`: 1,000 users with a photo. `sizes.json` (each database before and after: `pg_database_size`, the users table), `dumps.json` (`pg_dump` of each database: plain SQL, the custom format (compressed by default), and the custom format with compression off (`-Z0`, to show where the time goes); 3 rounds, interleaved: seconds and bytes), `serve-<db|url>-round-<n>.*` (k6, 8 people, 20 s, 3 rounds, interleaved).
- `uploads/uploads.json`: 50 photos uploaded through the app and with presigned URLs, 3 rounds each; the signature's rules (status, S3 error code and message).
- `multipart/multipart.json`: the cut-off uploads: what the store kept, what was sent again.
- `edge/`: `cold-round-<n>.*` / `warm-round-<n>.*` (k6: a fresh edge, every photo once, then again; `trips-round-<n>.json`: the origin trips of each), `crowd-lock-<on|off>-round-<n>.*` (k6 + `-origin.json`: origin trips for 10,000 requests), `change.json` (`edge_check.py`), `prewarm-b-round-<n>.*`, `users-<a|b>-round-<n>.*`, `two-edges-round-<n>.json` (edge-b filled before anyone asks; then one person at each edge).

Timed runs are repeated three times, interleaved, because a laptop pauses now and then. The video shows every round and takes each case's **fastest round by p99** (a pause only ever adds delay; Python's `timeit` docs give the same advice for repeated timings). Counts (bytes, origin trips, status codes) are exact.

Run (Docker with Compose v2; Python 3.10+ on the host; keep HLD01's and HLD04's folders beside this one, and build the images once):

```
docker compose build base
docker compose build app
python run_experiments.py
python make_hld09_data.py
```

Try it by hand:

```
docker compose up -d --wait db store app far edge-a edge-b
docker compose run --rm tools python load_photos.py 100 blobs keys
docker compose run --rm tools python peek.py http://app:8000/users/7/photo http://app:8000/users/7/photo
docker compose down -v
```

The app redirects to the edge; the first time the edge says `MISS` (it went to the far-away origin, about 80 ms), the second time `HIT` (about a millisecond). `http://far:8080/__trips` lists every trip the edges made to the origin.

Measured on one laptop (Intel Core i7-13700HX, Docker Desktop 29.9, a Linux VM; `runs/environment.txt`). The 80 ms to the origin is simulated, and the edges, the store and the users all sit on one machine: the numbers show the shape, not production scale. Timings change from run to run and from machine to machine; quote the saved run.
