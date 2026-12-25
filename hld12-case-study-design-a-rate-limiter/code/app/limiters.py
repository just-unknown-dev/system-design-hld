"""HLD12: five rate-limiting algorithms behind one interface.

Each algorithm exists twice, with the same arithmetic in the same order:
  * in memory (a Python class): one process's own count, as each app copy would keep it;
  * in Redis (a Lua script in lua/): one shared count, checked and updated in one atomic step.
`RedisLimiter` runs a script; `RacyRedisLimiter` does the sliding window counter's same steps as separate
commands (read, decide in Python, write back), which is what goes wrong when copies race.

Every check takes `now_ms`: None means "now" (Redis's own clock in Redis, time.time() in memory); a number
replays a recorded request at its recorded time.
"""
import math
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

import redis

LUA = Path(__file__).resolve().parent / "lua"
ALGORITHMS = ("fixed_window", "sliding_log", "sliding_window_counter", "token_bucket", "leaky_bucket")


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: int        # requests left before the next 429
    retry_after_ms: int   # when rejected: how long until one more would be allowed
    reset_ms: int         # until the window (or the bucket) is back to full
    delay_ms: int = 0     # leaky bucket: how long this request waits in the bucket before it's served
    now_ms: float = 0.0   # the clock the decision used


class Limiter(Protocol):
    """The strategy: one way to decide."""

    def check(self, key: str, limit: int, window_ms: int, now_ms: float | None = None, member: str = "") -> Decision: ...


# ── in memory: one process's own counts ──────────────────────────────────────────────────────────

class MemoryLimiter:
    """Base for the in-memory versions: a dict of per-key state, guarded by one lock (requests run in threads)."""

    def __init__(self) -> None:
        self.state: dict[str, dict] = {}
        self.lock = threading.Lock()

    def check(self, key: str, limit: int, window_ms: int, now_ms: float | None = None, member: str = "") -> Decision:
        now = time.time() * 1000 if now_ms is None else now_ms
        with self.lock:
            return self.decide(self.state.setdefault(key, {}), limit, window_ms, now, member)

    def decide(self, s: dict, limit: int, window: int, now: float, member: str) -> Decision:
        raise NotImplementedError


class FixedWindow(MemoryLimiter):
    def decide(self, s, limit, window, now, member):
        win = math.floor(now / window)
        count = s["count"] if s.get("win") == win else 0
        reset = math.ceil((win + 1) * window - now)
        if count + 1 > limit:
            return Decision(False, 0, reset, reset, 0, now)
        s.update(win=win, count=count + 1)
        return Decision(True, limit - count - 1, 0, reset, 0, now)


class SlidingLog(MemoryLimiter):
    def decide(self, s, limit, window, now, member):
        log = s.setdefault("log", [])
        while log and log[0] <= now - window:   # forget requests older than the window
            log.pop(0)
        count = len(log)
        if count + 1 > limit:
            wait = math.ceil(log[count - limit] + window - now)
            return Decision(False, 0, wait, wait, 0, now)
        log.append(now)
        return Decision(True, limit - count - 1, 0, window, 0, now)


class SlidingWindowCounter(MemoryLimiter):
    def decide(self, s, limit, window, now, member):
        win = math.floor(now / window)
        last, curr, prev = s.get("win"), s.get("curr", 0), s.get("prev", 0)
        if last != win:
            prev = curr if last == win - 1 else 0
            curr = 0
        into = (now - win * window) / window
        estimate = prev * (1 - into) + curr
        reset = math.ceil((win + 1) * window - now)
        if estimate + 1 > limit:
            if curr + 1 <= limit:
                wait = (1 - (limit - 1 - curr) / prev) * window - (now - win * window)
            else:
                wait = reset + max(0, 1 - (limit - 1) / curr) * window
            return Decision(False, 0, math.ceil(wait), reset, 0, now)
        s.update(win=win, curr=curr + 1, prev=prev)
        return Decision(True, math.floor(limit - estimate - 1), 0, reset, 0, now)


class TokenBucket(MemoryLimiter):
    def decide(self, s, size, window, now, member):
        rate = size / window
        tokens, ts = s.get("tokens"), s.get("ts")
        if tokens is None:
            tokens, ts = size, now
        tokens = min(size, tokens + max(0, now - ts) * rate)
        if tokens < 1:
            return Decision(False, 0, math.ceil((1 - tokens) / rate), math.ceil((size - tokens) / rate), 0, now)
        tokens -= 1
        s.update(tokens=tokens, ts=now)
        return Decision(True, math.floor(tokens), 0, math.ceil((size - tokens) / rate), 0, now)


class LeakyBucket(MemoryLimiter):
    def decide(self, s, size, window, now, member):
        rate = size / window
        level, ts = s.get("level", 0), s.get("ts", now)
        level = max(0, level - max(0, now - ts) * rate)
        if level + 1 > size:
            return Decision(False, 0, math.ceil((level + 1 - size) / rate), math.ceil(level / rate), 0, now)
        level += 1
        s.update(level=level, ts=now)
        return Decision(True, math.floor(size - level), 0, math.ceil(level / rate), math.ceil((level - 1) / rate), now)


IN_MEMORY = {"fixed_window": FixedWindow, "sliding_log": SlidingLog, "sliding_window_counter": SlidingWindowCounter,
             "token_bucket": TokenBucket, "leaky_bucket": LeakyBucket}


# ── in Redis: one shared count ───────────────────────────────────────────────────────────────────

class RedisLimiter:
    """One Lua script per algorithm. Redis runs a script start to finish with nothing in between, so the
    read, the decision and the write are one step. redis-py sends EVALSHA, and the script again if Redis lost it."""

    def __init__(self, r: redis.Redis, algorithm: str) -> None:
        self.script = r.register_script((LUA / f"{algorithm}.lua").read_text())

    def check(self, key: str, limit: int, window_ms: int, now_ms: float | None = None, member: str = "") -> Decision:
        a, rem, retry, reset, delay, now = self.script(keys=[key], args=[limit, window_ms, "" if now_ms is None else now_ms, member])
        return Decision(a == 1, rem, retry, reset, delay, now)


class RacyRedisLimiter:
    """The sliding window counter's same steps, but as separate commands: read the state, decide here, write it
    back. Between the read and the write, other requests read the same old counts."""

    def __init__(self, r: redis.Redis) -> None:
        self.r = r

    def check(self, key: str, limit: int, window_ms: int, now_ms: float | None = None, member: str = "") -> Decision:
        now = time.time() * 1000 if now_ms is None else now_ms
        s: dict = {}
        last, curr, prev = self.r.hmget(key, "win", "curr", "prev")            # 1. read
        if last is not None:
            s = {"win": int(float(last)), "curr": int(curr), "prev": int(prev)}
        d = SlidingWindowCounter().decide(s, limit, window_ms, now, member)    # 2. decide
        if d.allowed:
            self.r.hset(key, mapping=s)                                          # 3. write back
            self.r.pexpire(key, 2 * window_ms)
        return d
