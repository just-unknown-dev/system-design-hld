"""HLD09: the object store (SeaweedFS, through its S3 API) as the booking app sees it. boto3 is the AWS SDK for
Python; it speaks S3 to any S3-compatible store, so this code would run against Amazon S3 unchanged."""
import os

import boto3
from botocore.config import Config

BUCKET = os.environ.get("BUCKET", "photos")
s3 = boto3.client(
    "s3",
    endpoint_url=os.environ.get("S3_URL", "http://store:8333"),
    aws_access_key_id=os.environ.get("S3_KEY", "hld09-app"),
    aws_secret_access_key=os.environ.get("S3_SECRET", "hld09-local-only-secret"),   # a local test key, nothing else
    region_name="us-east-1",
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}, retries={"max_attempts": 1}),
)

UPLOAD_SECONDS = 300            # an upload URL works for 5 minutes
MAX_BYTES = 5_000_000           # profile photos up to 5 MB
TYPES = {"image/png", "image/jpeg"}
PHOTO_CACHE = "public, max-age=31536000"   # a year: a photo's name changes whenever the photo does


def sign_upload(key: str, size: int, content_type: str, seconds: int = UPLOAD_SECONDS) -> str:
    """A presigned PUT URL: anyone holding it may upload exactly this file (this key, this type, this size) until it
    expires. Signing is local maths with the secret key (HMAC-SHA256): no call to the store."""
    return s3.generate_presigned_url(
        "put_object",
        Params={"Bucket": BUCKET, "Key": key, "ContentType": content_type, "ContentLength": size,
                "CacheControl": PHOTO_CACHE},
        ExpiresIn=seconds,
    )


def put(key: str, body: bytes, content_type: str, cache_control: str = PHOTO_CACHE) -> None:
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType=content_type, CacheControl=cache_control)


def head(key: str) -> dict | None:
    try:
        return s3.head_object(Bucket=BUCKET, Key=key)
    except s3.exceptions.ClientError:
        return None
