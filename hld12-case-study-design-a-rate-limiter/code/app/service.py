"""HLD12: an API with a rate limiter in front of every request.

    GET /api/<anything>   header X-Api-Key: <key>   -> 200 {"ok": true}, or 429 Too Many Requests + Retry-After
    GET /stats                                       -> this copy's own counts
    GET /health

The key's plan (plans.json) says which algorithm and limit apply. Every answer carries the IETF draft's
RateLimit-Policy and RateLimit fields (quota q per window w; a = what's left); a 429 also carries Retry-After.

LIMITER=redis   one shared count in Redis, checked by a Lua script (atomic)          [the design]
        racy    one shared count in Redis, but read, decide and write as separate commands   [the race]
        local   each copy keeps its own count in memory                                [three copies, three counts]
        none    no limit
FAIL=open|closed|local   what to do while Redis can't answer: let requests through, turn them away (503),
                         or fall back to this copy's own in-memory count
"""
import json
import math
import os
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from limiters import IN_MEMORY, Decision, RacyRedisLimiter, RedisLimiter

LIMITER = os.environ.get("LIMITER", "redis")
FAIL = os.environ.get("FAIL", "open")
PLANS = json.load(open(os.environ.get("PLANS", "plans.json")))
NAME = socket.gethostname()

r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://redis:6379/0"), socket_timeout=0.25,
                         socket_connect_timeout=0.25, retry=Retry(NoBackoff(), 0))   # a broken Redis fails fast
in_redis = {name: RedisLimiter(r, name) for name in IN_MEMORY}
racy = RacyRedisLimiter(r)
in_memory = {name: cls() for name, cls in IN_MEMORY.items()}
redis_up = threading.Event()
redis_up.set()


def rule_for(api_key: str) -> tuple[str, dict]:
    """The key's plan and its rule: {algorithm, limit, window_s}. Keys listed in the config get their plan;
    keys that start with a listed key plus "-" too (demo-token_bucket-r2); every other key, the default plan."""
    plan = PLANS["keys"].get(api_key) or PLANS["keys"].get(api_key.rsplit("-", 1)[0], PLANS["default_plan"])
    return plan, PLANS["plans"][plan]


def check(api_key: str, rule: dict) -> tuple[Decision | None, str]:
    """Ask the limiter. Returns the decision (None = no limit applied) and where it came from."""
    algo, limit, window = rule["algorithm"], rule["limit"], rule["window_s"] * 1000
    key = f"rl:{algo}:{api_key}"
    if LIMITER == "none":
        return None, "none"
    if LIMITER == "local":
        return in_memory[algo].check(key, limit, window), "local"
    if redis_up.is_set():
        try:
            if LIMITER == "racy":
                return racy.check(key, limit, window), "redis"
            return in_redis[algo].check(key, limit, window, member=f"{time.time_ns()}-{threading.get_ident()}"), "redis"
        except redis.RedisError:
            redis_up.clear()   # stop asking a broken Redis; the watcher turns it back on when it answers
    if FAIL == "local":
        return in_memory[algo].check(key, limit, window), "fallback-local"
    return None, f"fallback-{FAIL}"


def watch_redis() -> None:
    """While Redis is marked down, ping it twice a second; mark it up again when it answers."""
    while True:
        if not redis_up.is_set():
            try:
                r.ping()
                redis_up.set()
            except redis.RedisError:
                pass
        time.sleep(0.5)


class Stats:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.counts: dict[str, int] = {}

    def add(self, *names: str) -> None:
        with self.lock:
            for n in names:
                self.counts[n] = self.counts.get(n, 0) + 1


stats = Stats()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"   # keep connections open
    disable_nagle_algorithm = True

    def answer(self, status: int, body: dict, headers: dict | None = None) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        for k, v in {**(headers or {}), "Content-Type": "application/json", "X-Copy": NAME}.items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        if self.path == "/health":
            return self.answer(200, {"ok": True, "copy": NAME})
        if self.path == "/stats":
            return self.answer(200, {"copy": NAME, "limiter": LIMITER, "fail": FAIL, **stats.counts})
        if not self.path.startswith("/api/"):
            return self.answer(404, {"error": "not found"})
        api_key = self.headers.get("X-Api-Key")
        if not api_key:
            return self.answer(401, {"error": "send your API key in X-Api-Key"})
        plan, rule = rule_for(api_key)
        t0 = time.perf_counter_ns()
        decision, source = check(api_key, rule)
        check_us = (time.perf_counter_ns() - t0) // 1000
        stats.add("requests", f"source:{source}")
        headers = {"X-Check-Us": str(check_us), "X-Limit-Source": source}
        if decision is None:
            if source == "fallback-closed":   # fail closed: the limiter can't say yes, so the answer is no
                stats.add("unavailable")
                return self.answer(503, {"error": "rate limiter unavailable"}, {**headers, "Retry-After": "1"})
            stats.add("allowed")
            return self.answer(200, {"ok": True}, headers)
        window_s = rule["window_s"]
        headers |= {"RateLimit-Policy": f'"{plan}";q={rule["limit"]};w={window_s}',
                    "RateLimit": f'"{plan}";a={decision.remaining};w={math.ceil(decision.reset_ms / 1000)}',
                    "X-Now-Ms": f"{decision.now_ms:.3f}"}
        if not decision.allowed:
            stats.add("rejected")
            retry_s = max(1, math.ceil(decision.retry_after_ms / 1000))
            return self.answer(429, {"error": "too many requests", "plan": plan, "retry_after_s": retry_s},
                               {**headers, "Retry-After": str(retry_s)})
        if decision.delay_ms:   # leaky bucket: wait in the bucket for our turn
            time.sleep(decision.delay_ms / 1000)
        stats.add("allowed")
        self.answer(200, {"ok": True}, headers)

    def log_message(self, fmt: str, *args) -> None:
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 1024
    daemon_threads = True


if __name__ == "__main__":
    threading.Thread(target=watch_redis, daemon=True).start()
    print(f"{NAME}: API on :8000, limiter={LIMITER}, fail={FAIL}, plans={sorted(PLANS['plans'])}", flush=True)
    Server(("", 8000), Handler).serve_forever()
