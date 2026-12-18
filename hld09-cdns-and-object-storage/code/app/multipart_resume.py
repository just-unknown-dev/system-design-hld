"""HLD09: a big upload cut off part-way, then finished.

A 64 MB file (a short video, say) goes up two ways, and both times the connection is cut at the same byte
(44 MB in, inside part 6):
  one PUT:   the store keeps nothing (a half-sent object doesn't exist), so the upload starts again from zero
  multipart: 8 parts of 8 MB, each its own PUT; the store keeps every part that arrived whole, so after the cut
             the phone asks which parts the store has and sends only the missing ones
The app's side (start, sign each part, list the parts, complete) is boto3; the phone's side sends bytes over a
plain socket, so the cut is a real connection closed mid-body. Prints JSON.
"""
import hashlib
import http.client
import json
import random
import urllib.parse

import store

MB = 1_000_000                    # S3 counts part limits in MiB (5 MiB = 5,242,880 bytes); 8 MB parts are above it
SIZE, PART, CUT_AT = 64 * MB, 8 * MB, 44 * MB
KEY_PUT, KEY_MP = "uploads/7/video-put.bin", "uploads/7/video-parts.bin"


def send(url: str, body: bytes, cut_after: int | None = None) -> tuple[int | None, int]:
    """The phone: PUT `body` to a presigned URL. With `cut_after`, the connection is closed after that many bytes
    of the body (the signal dropped). Returns (status or None if cut, body bytes sent)."""
    u = urllib.parse.urlsplit(url)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=60)
    conn.putrequest("PUT", f"{u.path}?{u.query}", skip_accept_encoding=True)
    conn.putheader("Content-Length", str(len(body)))
    conn.endheaders()
    sent, chunk = 0, 256 * 1024
    while sent < len(body):
        n = min(chunk, len(body) - sent, (cut_after - sent) if cut_after is not None else len(body))
        if n <= 0:
            conn.sock.close()      # cut: the rest of the body never arrives
            return None, sent
        conn.send(body[sent:sent + n])
        sent += n
    status = conn.getresponse().status
    conn.close()
    return status, sent


def exists(key: str) -> bool:
    return store.head(key) is not None


if __name__ == "__main__":
    data = random.Random(9).randbytes(SIZE)       # the file: the same bytes every run
    digest = hashlib.sha256(data).hexdigest()
    parts = [data[i:i + PART] for i in range(0, SIZE, PART)]
    out = {"sizeBytes": SIZE, "partBytes": PART, "parts": len(parts), "cutAtBytes": CUT_AT}

    # 1. One PUT, cut at 44 MB.
    url = store.s3.generate_presigned_url("put_object", Params={"Bucket": store.BUCKET, "Key": KEY_PUT}, ExpiresIn=600)
    status, first = send(url, data, cut_after=CUT_AT)
    kept = exists(KEY_PUT)
    status2, second = send(url, data)                 # start again: the whole file
    got = store.s3.get_object(Bucket=store.BUCKET, Key=KEY_PUT)["Body"].read()
    out["onePut"] = {"firstTry": {"status": status, "bytesSent": first}, "keptAfterCut": kept,
                     "secondTry": {"status": status2, "bytesSent": second}, "bytesSentInAll": first + second,
                     "complete": hashlib.sha256(got).hexdigest() == digest}

    # 2. Multipart: the app starts the upload; the phone sends part after part until the cut.
    upload_id = store.s3.create_multipart_upload(Bucket=store.BUCKET, Key=KEY_MP, ContentType="application/octet-stream")["UploadId"]

    def part_url(n: int) -> str:   # the app signs one URL per part
        return store.s3.generate_presigned_url("upload_part", ExpiresIn=600, Params={
            "Bucket": store.BUCKET, "Key": KEY_MP, "UploadId": upload_id, "PartNumber": n})

    before_cut, sent = [], 0
    for n, body in enumerate(parts, start=1):
        status, k = send(part_url(n), body, cut_after=CUT_AT - sent)
        sent += k
        if status is None:
            break
        before_cut.append({"part": n, "status": status})

    # Later, on a new connection: which parts does the store have? (ListParts: number, size, ETag = the part's MD5)
    listed = store.s3.list_parts(Bucket=store.BUCKET, Key=KEY_MP, UploadId=upload_id).get("Parts", [])
    have = {p["PartNumber"]: p for p in listed
            if p["Size"] == len(parts[p["PartNumber"] - 1])
            and p["ETag"].strip('"') == hashlib.md5(parts[p["PartNumber"] - 1]).hexdigest()}
    missing = [n for n in range(1, len(parts) + 1) if n not in have]
    resent = 0
    for n in missing:
        status, k = send(part_url(n), parts[n - 1])
        assert status == 200, status
        resent += k
    final = store.s3.list_parts(Bucket=store.BUCKET, Key=KEY_MP, UploadId=upload_id)["Parts"]
    done = store.s3.complete_multipart_upload(Bucket=store.BUCKET, Key=KEY_MP, UploadId=upload_id, MultipartUpload={
        "Parts": [{"PartNumber": p["PartNumber"], "ETag": p["ETag"]} for p in final]})
    got = store.s3.get_object(Bucket=store.BUCKET, Key=KEY_MP)["Body"].read()
    out["multipart"] = {
        "partsBeforeCut": before_cut, "bytesSentBeforeCut": sent,
        "listedAfterCut": [{"part": p["PartNumber"], "size": p["Size"], "etag": p["ETag"].strip('"')} for p in listed],
        "kept": sorted(have), "missing": missing, "bytesSentAfterCut": resent, "bytesSentInAll": sent + resent,
        "etag": done["ETag"].strip('"'), "complete": hashlib.sha256(got).hexdigest() == digest, "sizeBytes": len(got)}
    print(json.dumps(out, indent=1))
