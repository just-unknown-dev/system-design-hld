"""HLD09: gives users 1..N a profile photo, in the places asked for:
    blobs   the photo's bytes in the database (users.photo, bytea)
    keys    the photo in the object store, its name in the database (users.photo_key)
    python load_photos.py 1000 blobs keys
Prints a JSON summary: how many photos, their sizes, and the first keys (for the edge tests)."""
import hashlib
import json
import os
import sys
import time

import psycopg

import pngs
import store


def wait_for_store() -> None:
    """SeaweedFS takes a few seconds after start before it accepts writes; then the bucket and who may read it."""
    for _ in range(60):
        try:
            if store.BUCKET not in [b["Name"] for b in store.s3.list_buckets()["Buckets"]]:
                store.s3.create_bucket(Bucket=store.BUCKET)
            store.put("ready.txt", b"ok", "text/plain")
            break
        except Exception:
            time.sleep(1)
    else:
        raise SystemExit("the object store never became ready")
    # Anyone may read a photo (GET); only the app (with the key) may write. The edge fetches with plain GETs.
    store.s3.put_bucket_policy(Bucket=store.BUCKET, Policy=json.dumps({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": "*", "Action": ["s3:GetObject"],
                       "Resource": [f"arn:aws:s3:::{store.BUCKET}/*"]}]}))


def key_for(user: int, data: bytes) -> str:
    return f"avatars/{user}/{hashlib.sha256(data).hexdigest()[:16]}.png"


if __name__ == "__main__":
    n, where = int(sys.argv[1]), set(sys.argv[2:])
    if "keys" in where:
        wait_for_store()
    blobs = psycopg.connect(os.environ["BLOBS_URL"], autocommit=True) if "blobs" in where else None
    keys = psycopg.connect(os.environ["KEYS_URL"], autocommit=True) if "keys" in where else None
    sizes, first_keys = [], []
    for user in range(1, n + 1):
        data = pngs.photo(user)
        sizes.append(len(data))
        key = key_for(user, data)
        if blobs:
            blobs.execute("INSERT INTO users (id, name, photo) VALUES (%s, %s, %s)", (user, f"user-{user}", data))
        if keys:
            store.put(key, data, "image/png")
            keys.execute("INSERT INTO users (id, name, photo_key) VALUES (%s, %s, %s)", (user, f"user-{user}", key))
        if len(first_keys) < 100:
            first_keys.append(key)
    print(json.dumps({"photos": n, "totalBytes": sum(sizes), "minBytes": min(sizes), "avgBytes": round(sum(sizes) / n),
                      "maxBytes": max(sizes), "where": sorted(where), "keys": first_keys}))
