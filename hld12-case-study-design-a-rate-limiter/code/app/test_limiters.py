"""HLD12: each algorithm's promise and its known flaw, tested with a fake clock (every check is given its time),
in memory and as the Lua script in Redis. 100 requests a minute throughout.

    docker compose run --rm tools pytest -v test_limiters.py
"""
import os
import random
import uuid

import pytest
import redis

from limiters import ALGORITHMS, IN_MEMORY, RedisLimiter

L, W = 100, 60_000
T = 6_000_000   # a clock reading on a minute boundary (100 minutes), in ms
r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://redis:6379/0"))


def limiter(where: str, algo: str):
    return RedisLimiter(r, algo) if where == "redis" else IN_MEMORY[algo]()


def send(lim, times: list[float]) -> list[bool]:
    key = f"test:{uuid.uuid4()}"
    return [lim.check(key, L, W, t, member=str(i)).allowed for i, t in enumerate(times)]


def edge() -> list[float]:
    """100 requests in the last half second before a minute boundary, 100 in the first half second after it."""
    return [T - 500 + i * 5 for i in range(100)] + [T + i * 5 for i in range(100)]


both = pytest.mark.parametrize("where", ["memory", "redis"])


@both
def test_fixed_window_lets_200_through_across_a_boundary(where):
    assert sum(send(limiter(where, "fixed_window"), edge())) == 200


@both
@pytest.mark.parametrize("algo", ["sliding_log", "sliding_window_counter"])
def test_sliding_windows_hold_the_edge_to_100(where, algo):
    assert sum(send(limiter(where, algo), edge())) == 100


@both
def test_sliding_log_never_lets_more_than_100_into_any_minute(where):
    rng = random.Random(1)
    times = sorted(T + rng.uniform(0, 300_000) for _ in range(2000))
    allowed = [t for t, ok in zip(times, send(limiter(where, "sliding_log"), times)) if ok]
    assert max(sum(1 for u in allowed if t - W < u <= t) for t in allowed) == 100


@both
def test_token_bucket_takes_a_burst_then_refills_one_every_600_ms(where):
    lim, key = limiter(where, "token_bucket"), f"test:{uuid.uuid4()}"
    assert sum(lim.check(key, L, W, T).allowed for _ in range(150)) == 100   # a full bucket: 100 at once
    assert not lim.check(key, L, W, T + 599).allowed                          # no token yet
    assert lim.check(key, L, W, T + 600).allowed                              # one token, 0.6 s later


@both
def test_leaky_bucket_accepts_like_the_token_bucket_but_makes_them_wait(where):
    rng = random.Random(2)
    times = sorted(T + rng.uniform(0, 120_000) for _ in range(400))
    assert send(limiter(where, "leaky_bucket"), times) == send(limiter(where, "token_bucket"), times)
    lim, key = limiter(where, "leaky_bucket"), f"test:{uuid.uuid4()}"
    waits = [lim.check(key, L, W, T).delay_ms for _ in range(100)]
    assert waits[0] == 0 and waits[-1] == 59_400                              # the 100th leaves 99 x 0.6 s later


@pytest.mark.parametrize("algo", ALGORITHMS)
def test_lua_and_python_agree(algo):
    rng = random.Random(3)
    times = sorted(T + rng.uniform(0, 180_000) for _ in range(600)) + [T + 180_000 + i for i in range(150)]
    assert send(limiter("redis", algo), times) == send(limiter("memory", algo), times)
