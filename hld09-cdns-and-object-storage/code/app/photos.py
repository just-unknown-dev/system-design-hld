"""HLD09: profile photos for the booking service, the naive way and the usual way.

GET  /users/<id>/photo?from=db     the naive way: the app reads the photo's bytes from Postgres and sends them
GET  /users/<id>/photo             the usual way: the app looks up the photo's name and redirects to the CDN edge
POST /users/<id>/photo/upload-url  a presigned upload URL: the phone sends the photo straight to the object store
POST /users/<id>/photo/uploaded    the phone is done: the app checks the object and saves its name
PUT  /users/<id>/photo             for comparison: the photo's bytes sent through the app (a proxied upload)
GET  /stats                        how many bytes the app took in, sent out and passed to the store; its CPU time
"""
import hashlib
import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg

import store

BLOBS_URL = os.environ["BLOBS_URL"]          # the database with photos in a bytea column
KEYS_URL = os.environ["KEYS_URL"]            # the database with photo names only
CDN = os.environ.get("CDN_URL", "http://edge-a")   # where photos are served from (the CDN edge)

local = threading.local()                    # one connection to each database per thread
counts = {"bytesIn": 0, "bytesOut": 0, "bytesToStore": 0}
counts_lock = threading.Lock()


def db(url: str) -> psycopg.Connection:
    conns = local.__dict__.setdefault("conns", {})
    if url not in conns:
        conns[url] = psycopg.connect(url, autocommit=True)
    return conns[url]


def count(**n: int) -> None:
    with counts_lock:
        for k, v in n.items():
            counts[k] += v


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"     # keep connections open
    disable_nagle_algorithm = True

    def log_message(self, *args) -> None:
        pass

    def send(self, status: int, body: bytes, content_type: str, headers: dict | None = None, counted: bool = True) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)
        if counted:
            count(bytesOut=len(body))

    def reply(self, status: int, body: dict, headers: dict | None = None) -> None:
        self.send(status, json.dumps(body).encode(), "application/json", headers)

    def body(self) -> bytes:
        data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        count(bytesIn=len(data))
        return data

    def do_GET(self) -> None:
        if self.path == "/health":
            return self.reply(200, {"ok": True})
        if self.path == "/stats":   # not counted itself, so before/after readings measure only the photos
            with counts_lock:
                body = json.dumps({**counts, "cpuSeconds": time.process_time()}).encode()
            return self.send(200, body, "application/json", counted=False)
        m = re.fullmatch(r"/users/(\d+)/photo(\?from=db)?", self.path)
        if not m:
            return self.reply(404, {"error": "not found"})
        user = int(m[1])
        if m[2]:
            # The naive way: the bytes come out of the database and through the app.
            # (binary=True: the bytes arrive as they are, not as hex text, the faster way to read a bytea)
            row = db(BLOBS_URL).cursor(binary=True).execute("SELECT photo FROM users WHERE id = %s", (user,)).fetchone()
            if not row or row[0] is None:
                return self.reply(404, {"error": "no photo"})
            return self.send(200, bytes(row[0]), "image/png")
        # The usual way: the app only looks up the name; the photo itself comes from the CDN.
        row = db(KEYS_URL).execute("SELECT photo_key FROM users WHERE id = %s", (user,)).fetchone()
        if not row or row[0] is None:
            return self.reply(404, {"error": "no photo"})
        self.send(302, b"", "text/plain", {"Location": f"{CDN}/{store.BUCKET}/{row[0]}"})

    def do_POST(self) -> None:
        m = re.fullmatch(r"/users/(\d+)/photo/(upload-url|uploaded)", self.path)
        if not m:
            return self.reply(404, {"error": "not found"})
        user, step, req = int(m[1]), m[2], json.loads(self.body() or b"{}")
        if step == "upload-url":
            # 1. The phone says what it will send: its size, type and SHA-256. The app checks them and signs.
            size, kind, digest = int(req["size"]), req["type"], req["sha256"]
            if kind not in store.TYPES or not 0 < size <= store.MAX_BYTES or not re.fullmatch(r"[0-9a-f]{64}", digest):
                return self.reply(413 if size > store.MAX_BYTES else 400, {"error": "not a photo we accept"})
            key = f"avatars/{user}/{digest[:16]}.{kind.split('/')[1]}"   # a new photo gets a new name
            return self.reply(200, {"url": store.sign_upload(key, size, kind), "key": key,
                                    "headers": {"Content-Type": kind, "Cache-Control": store.PHOTO_CACHE},
                                    "expiresIn": store.UPLOAD_SECONDS})
        # 2. The phone has uploaded it: check that it's really there, then remember its name.
        key = req["key"]
        if not key.startswith(f"avatars/{user}/"):
            return self.reply(403, {"error": "not your photo"})
        if store.head(key) is None:
            return self.reply(409, {"error": "not uploaded"})
        db(KEYS_URL).execute("UPDATE users SET photo_key = %s WHERE id = %s", (key, user))
        self.reply(200, {"photo": f"{CDN}/{store.BUCKET}/{key}"})

    def do_PUT(self) -> None:
        # For comparison: a proxied upload. Every byte of the photo comes into the app, then goes out to the store.
        m = re.fullmatch(r"/users/(\d+)/photo", self.path)
        if not m:
            return self.reply(404, {"error": "not found"})
        user, data = int(m[1]), self.body()
        kind = self.headers.get("Content-Type", "")
        if kind not in store.TYPES or len(data) > store.MAX_BYTES:
            return self.reply(400, {"error": "not a photo we accept"})
        key = f"avatars/{user}/{hashlib.sha256(data).hexdigest()[:16]}.{kind.split('/')[1]}"
        store.put(key, data, kind)
        count(bytesToStore=len(data))
        db(KEYS_URL).execute("UPDATE users SET photo_key = %s WHERE id = %s", (key, user))
        self.reply(200, {"photo": f"{CDN}/{store.BUCKET}/{key}"})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    server.daemon_threads = True
    print("photos: listening on 8000", flush=True)
    server.serve_forever()
