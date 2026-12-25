"""HLD12, the change request: different limits for free and paid plans. Tested against the running service
(through the gateway), with plans_v2.json: free 100 a minute, pro 1,000 a minute, no code changed.

    PLANS=plans_v2.json docker compose up -d --wait gateway
    docker compose run --rm tools pytest -v test_plans.py
"""
import json
import os
import urllib.error
import urllib.request
import uuid

import pytest
import redis

API = os.environ.get("API", "http://gateway")
PLANS = json.load(open("plans_v2.json"))


@pytest.fixture(autouse=True, scope="session")
def fresh_counts():
    """The pro keys are fixed in the config: start them from zero."""
    r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://redis:6379/0"))
    for key in r.scan_iter("rl:*-pro"):
        r.delete(key)


def get(api_key: str | None) -> tuple[int, dict]:
    req = urllib.request.Request(f"{API}/api/hello", headers={"X-Api-Key": api_key} if api_key else {})
    try:
        with urllib.request.urlopen(req) as res:
            return res.status, dict(res.headers)
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers)


def allowed_of(api_key: str, n: int) -> int:
    return sum(get(api_key)[0] == 200 for _ in range(n))


def test_a_free_key_gets_100_a_minute():
    assert allowed_of(f"user-{uuid.uuid4()}", 150) == 100


def test_a_pro_key_gets_1000_a_minute():
    assert allowed_of("acme-pro", 1100) == 1000


def test_unknown_keys_are_on_the_free_plan():
    status, headers = get(f"user-{uuid.uuid4()}")
    assert status == 200 and headers["RateLimit-Policy"] == '"free";q=100;w=60'


def test_the_policy_header_comes_from_the_config():
    status, headers = get("zeta-pro")
    rule = PLANS["plans"][PLANS["keys"]["zeta-pro"]]
    assert headers["RateLimit-Policy"] == f'"pro";q={rule["limit"]};w={rule["window_s"]}'


def test_a_429_says_when_to_come_back():
    key = f"user-{uuid.uuid4()}"
    allowed_of(key, 100)
    status, headers = get(key)
    assert status == 429 and 1 <= int(headers["Retry-After"]) <= 61
    assert headers["RateLimit"].startswith('"free";a=0;')


def test_every_key_has_its_own_count():
    a, b = f"user-{uuid.uuid4()}", f"user-{uuid.uuid4()}"
    assert allowed_of(a, 120) == 100
    assert get(b)[0] == 200


def test_no_key_no_entry():
    assert get(None)[0] == 401
