"""HLD06: the change request, "custom aliases, and links that expire", tested against the running service
(CACHE=redis), its database and its cache.
    docker compose run --rm tools pytest -v test_change_request.py
"""
import os
import secrets
import time
from datetime import UTC, datetime, timedelta

import psycopg
import redis

from show_responses import call

DB = os.environ["DATABASE_URL"]
R = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)


def fresh_alias() -> str:
    return f"sale-{secrets.token_hex(3)}"  # a new alias every run, so the tests can run again on the same data


def soon(seconds: float) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat()


def test_generated_code_redirects():
    status, _, body = call("POST", "/links", {"url": "https://example.com/spring"})
    assert status == 201 and len(body["code"]) == 7
    status, headers, _ = call("GET", f"/{body['code']}")
    assert status == 302 and headers["Location"] == "https://example.com/spring"


def test_alias_redirects():
    alias = fresh_alias()
    status, _, body = call("POST", "/links", {"url": "https://example.com/summer", "alias": alias})
    assert status == 201 and body["code"] == alias
    status, headers, _ = call("GET", f"/{alias}")
    assert status == 302 and headers["Location"] == "https://example.com/summer"


def test_taken_alias_is_409():
    alias = fresh_alias()
    assert call("POST", "/links", {"url": "https://example.com/1", "alias": alias})[0] == 201
    status, _, body = call("POST", "/links", {"url": "https://example.com/2", "alias": alias})
    assert status == 409 and "taken" in body["error"]
    assert call("GET", f"/{alias}")[1]["Location"] == "https://example.com/1"  # the first owner keeps it


def test_reserved_words_are_400():
    for word in ("admin", "links", "health", "Admin"):
        status, _, body = call("POST", "/links", {"url": "https://example.com/", "alias": word})
        assert status == 400 and "reserved" in body["error"]


def test_invalid_aliases_are_400():
    for bad in ("ab", "has space", "x" * 31, "../etc", "naïve", "a/b"):
        assert call("POST", "/links", {"url": "https://example.com/", "alias": bad})[0] == 400


def test_alias_leaves_the_key_pool():
    with psycopg.connect(DB, autocommit=True) as c:
        key = c.execute("SELECT key FROM key_pool LIMIT 1").fetchone()[0]  # a key nobody has yet
        assert call("POST", "/links", {"url": "https://example.com/mine", "alias": key})[0] == 201
        assert c.execute("SELECT count(*) FROM key_pool WHERE key = %s", (key,)).fetchone()[0] == 0


def test_unknown_code_is_404():
    assert call("GET", "/nothing-here")[0] == 404


def test_expiry_in_the_past_is_400():
    assert call("POST", "/links", {"url": "https://example.com/", "expires_at": soon(-60)})[0] == 400


def test_expired_link_is_410_even_after_it_was_cached():
    status, _, body = call("POST", "/links", {"url": "https://example.com/flash", "expires_at": soon(1.5)})
    code = body["code"]
    assert status == 201
    assert call("GET", f"/{code}")[0] == 302               # now it's in the cache…
    assert 0 < R.pttl(f"link:{code}") <= 1500              # …for no longer than the link lives
    time.sleep(1.7)
    assert call("GET", f"/{code}")[0] == 410               # gone, not a stale redirect from the cache


def test_cleanup_deletes_expired_links():
    status, _, body = call("POST", "/links", {"url": "https://example.com/old", "expires_at": soon(0.5)})
    time.sleep(0.7)
    assert call("GET", f"/{body['code']}")[0] == 410
    from cleanup import main as cleanup
    cleanup(0)                                             # no grace period, for the test
    assert call("GET", f"/{body['code']}")[0] == 404
