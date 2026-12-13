"""HLD03: where a login is kept. Both stores have the same two methods,
so the web server doesn't care which one it gets.
"""
import secrets
import threading


class MemorySessions:
    """In this copy's memory. Fast, but only this copy knows the login,
    and it's gone when this copy restarts."""

    def __init__(self) -> None:
        self._users: dict[str, str] = {}
        self._lock = threading.Lock()

    def create(self, user: str) -> str:
        sid = secrets.token_urlsafe(16)
        with self._lock:
            self._users[sid] = user
        return sid

    def user(self, sid: str) -> str | None:
        with self._lock:
            return self._users.get(sid)


class RedisSessions:
    """In Redis, shared by every copy. Any copy knows the login,
    and a restart forgets nothing. Each login expires after an hour."""

    def __init__(self, url: str, ttl: int = 3600) -> None:
        import redis
        self._redis = redis.Redis.from_url(url, decode_responses=True)
        self._ttl = ttl

    def create(self, user: str) -> str:
        sid = secrets.token_urlsafe(16)
        self._redis.set(f"session:{sid}", user, ex=self._ttl)
        return sid

    def user(self, sid: str) -> str | None:
        return self._redis.get(f"session:{sid}")
