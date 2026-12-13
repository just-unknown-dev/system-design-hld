"""HLD03: HLD01's booking service, plus logins.

Where a login lives decides whether the service can scale:
SESSIONS=memory -> in this copy's memory: only this copy knows you
SESSIONS=redis  -> in Redis, shared: every copy knows you
"""
import json
import os
from http.cookies import SimpleCookie

import server  # HLD01's service as it is: /health, /rooms/free, /bookings
from sessions import MemorySessions, RedisSessions

if os.environ.get("SESSIONS") == "redis":
    sessions = RedisSessions(os.environ["REDIS_URL"])
else:
    sessions = MemorySessions()


class Handler(server.Handler):
    def do_POST(self) -> None:
        if self.path != "/login":
            return super().do_POST()
        size = int(self.headers.get("Content-Length", "0"))
        user = json.loads(self.rfile.read(size))["user"]
        sid = sessions.create(user)
        self.reply(200, {"user": user}, cookie=f"sid={sid}; Path=/; HttpOnly")

    def do_GET(self) -> None:
        if self.path != "/me":
            return super().do_GET()
        cookie = SimpleCookie(self.headers.get("Cookie", ""))
        user = sessions.user(cookie["sid"].value) if "sid" in cookie else None
        if user is None:
            return self.reply(401, {"error": "please log in"})
        self.reply(200, {"user": user})

    def reply(self, status: int, body: dict, cookie: str | None = None) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Served-By", server.NAME)
        if cookie:
            self.send_header("Set-Cookie", cookie)
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    print(f"{server.NAME}: booking service on :8000, sessions={os.environ.get('SESSIONS', 'memory')}", flush=True)
    server.Server(("", 8000), Handler).serve_forever()
