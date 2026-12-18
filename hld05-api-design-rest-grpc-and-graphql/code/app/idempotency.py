"""Idempotency keys: run an action at most once, however many times the client retries it.

The client makes one key per action (a random UUID) and sends it, unchanged, with every try of that action:
    Idempotency-Key: 9c1f…
The first request with a key claims it (a row in idempotency_keys: the key is unique, so only one request can).
It does the work and stores its answer in the same transaction. A retry with the same key gets that stored answer
back, marked `Idempotent-Replayed: true`, and nothing runs twice. (The header comes from the IETF httpapi draft
"The Idempotency-Key HTTP Header Field"; Stripe's API has worked this way for years.)
    same key, first try still running  -> 409 Conflict + Retry-After: 1 (the client waits and tries again)
    same key, a different request      -> 422 Unprocessable Content (a client bug: one key, one action)
"""
import hashlib
from collections.abc import Callable
from typing import NamedTuple

from psycopg.types.json import Jsonb

from db import Pool


class Answer(NamedTuple):
    status: int
    headers: dict[str, str]
    body: bytes


def fingerprint(method: str, path: str, body: bytes) -> str:
    """What the request asked for. One key must always mean the same request."""
    return hashlib.sha256(f"{method} {path}\n".encode() + body).hexdigest()


CLAIM = """
INSERT INTO idempotency_keys (key, fingerprint) VALUES (%s, %s)
ON CONFLICT (key) DO UPDATE SET claimed_at = clock_timestamp()
    -- a claim abandoned for 30 s (its server died before answering) may be taken over by a retry
    WHERE idempotency_keys.state = 'started' AND idempotency_keys.fingerprint = EXCLUDED.fingerprint
      AND idempotency_keys.claimed_at < clock_timestamp() - interval '30 seconds'
RETURNING key
"""


def once(pool: Pool, key: str, fp: str, work: Callable, problem: Callable) -> Answer:
    """Run work(db) -> Answer at most once for this key; every later try gets the stored Answer."""
    # 1. Claim the key, in its own short transaction, so a second try can see that the first one is running.
    with pool.conn() as db:
        if db.execute(CLAIM, (key, fp)).fetchone() is None:  # someone already has this key
            fp_was, state, status, headers, body = db.execute(
                "SELECT fingerprint, state, status, headers, body FROM idempotency_keys WHERE key = %s", (key,)).fetchone()
            if fp_was != fp:
                return problem(422, "idempotency-key-reused", "Idempotency key reused",
                               "This Idempotency-Key was already used for a different request.")
            if state == "started":
                return problem(409, "request-in-progress", "Request in progress",
                               "A request with this Idempotency-Key is still running. Try again shortly.",
                               {"Retry-After": "1"})
            return Answer(status, {**headers, "Idempotent-Replayed": "true"}, body.encode())
    # 2. Do the work and store its answer in one transaction: both happen, or neither does.
    try:
        with pool.conn() as db, db.transaction():
            answer = work(db)
            db.execute("UPDATE idempotency_keys SET state = 'done', status = %s, headers = %s, body = %s WHERE key = %s",
                       (answer.status, Jsonb(answer.headers), answer.body.decode(), key))
        return answer
    except BaseException:
        with pool.conn() as db:  # the work failed: free the key, so a retry can run it
            db.execute("DELETE FROM idempotency_keys WHERE key = %s AND state = 'started'", (key,))
        raise

