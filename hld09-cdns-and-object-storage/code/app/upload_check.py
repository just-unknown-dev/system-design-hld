"""HLD09: uploading profile photos, two ways, and what a presigned URL lets through.

1. The same 50 photos uploaded through the app (proxied: PUT /users/<id>/photo) and straight to the object store
   (presigned: ask the app for a URL, PUT the photo to the store, tell the app it's done). For each way: the bytes
   the app took in, sent out and passed on to the store, and the CPU time it spent, read from the app's /stats.
2. The signature's rules: the same upload as signed, then changed in one way each time.
Prints JSON.   python upload_check.py [rounds]
"""
import hashlib
import json
import re
import sys
import time
import urllib.error
import urllib.request

import pngs
import store

APP = "http://app:8000"
USERS = range(1, 51)
TOO_BIG = 6_000_000              # a photo over the app's 5 MB limit


def call(method: str, url: str, body: bytes | None = None, headers: dict | None = None) -> tuple[int, bytes]:
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def app_json(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    status, data = call(method, APP + path, json.dumps(body).encode() if body is not None else None,
                        {"Content-Type": "application/json"} if body is not None else {})
    return status, json.loads(data or b"{}")


def stats() -> dict:
    return app_json("GET", "/stats")[1]


def proxied(user: int, photo: bytes) -> None:
    status, _ = call("PUT", f"{APP}/users/{user}/photo", photo, {"Content-Type": "image/png"})
    assert status == 200, status


def presigned(user: int, photo: bytes) -> None:
    status, up = app_json("POST", f"/users/{user}/photo/upload-url",
                          {"size": len(photo), "type": "image/png", "sha256": hashlib.sha256(photo).hexdigest()})
    assert status == 200, (status, up)
    status, _ = call("PUT", up["url"], photo, up["headers"])           # straight to the object store
    assert status == 200, status
    status, done = app_json("POST", f"/users/{user}/photo/uploaded", {"key": up["key"]})
    assert status == 200, (status, done)


def s3_error(body: bytes) -> dict:
    code = re.search(rb"<Code>(.*?)</Code>", body)
    msg = re.search(rb"<Message>(.*?)</Message>", body)
    return {"code": code[1].decode() if code else None, "message": msg[1].decode() if msg else None}


def rules() -> list[dict]:
    """One photo, its signed upload URL, and the same upload changed in one way each time."""
    user, photo = 7, pngs.photo(7, 3)
    digest = hashlib.sha256(photo).hexdigest()
    out = []

    def record(case: str, status: int, body: bytes, who: str = "store") -> None:
        out.append({"case": case, "status": status, "who": who, **(s3_error(body) if who == "store" else
                                                                      {"code": None, "message": json.loads(body).get("error")})})

    _, up = app_json("POST", f"/users/{user}/photo/upload-url", {"size": len(photo), "type": "image/png", "sha256": digest})
    record("as signed", *call("PUT", up["url"], photo, up["headers"]))
    other = up["url"].replace(f"/avatars/{user}/", f"/avatars/{user + 1}/")
    record("another user's name in the URL", *call("PUT", other, photo, up["headers"]))
    record("a bigger file", *call("PUT", up["url"], photo + b"\0" * 1000, up["headers"]))
    record("a different type", *call("PUT", up["url"], photo, {**up["headers"], "Content-Type": "text/html"}))
    record("no signature", *call("PUT", up["url"].split("?")[0], photo, up["headers"]))
    short = store.sign_upload(up["key"], len(photo), "image/png", seconds=2)   # the app's own signing, for 2 s
    time.sleep(3)
    record("expired (signed for 2 s, used after 3 s)", *call("PUT", short, photo, up["headers"]))
    status, body = call("POST", f"{APP}/users/{user}/photo/upload-url",
                        json.dumps({"size": TOO_BIG, "type": "image/png", "sha256": digest}).encode(),
                        {"Content-Type": "application/json"})
    record("a 6 MB photo (the app won't sign it)", status, body, who="app")
    return out


if __name__ == "__main__":
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    photos = {u: pngs.photo(u, 2) for u in USERS}
    total = sum(len(p) for p in photos.values())
    runs = []
    for r in range(1, rounds + 1):
        for name, upload in (("proxied", proxied), ("presigned", presigned)):
            before, t0 = stats(), time.perf_counter()
            for user in USERS:
                upload(user, photos[user])
            wall, after = time.perf_counter() - t0, stats()
            runs.append({"round": r, "way": name, "photos": len(photos), "photoBytes": total,
                         **{k: after[k] - before[k] for k in ("bytesIn", "bytesOut", "bytesToStore")},
                         "cpuSeconds": round(after["cpuSeconds"] - before["cpuSeconds"], 4),
                         "wallSeconds": round(wall, 4)})
    print(json.dumps({"runs": runs, "rules": rules(), "uploadSeconds": store.UPLOAD_SECONDS,
                      "maxBytes": store.MAX_BYTES, "tooBigBytes": TOO_BIG}, indent=1))
