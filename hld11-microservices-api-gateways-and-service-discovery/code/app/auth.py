"""HLD11: the gateway's auth check. nginx asks it about every request (auth_request) before routing it anywhere.

A token is "user.expires.signature": an HMAC of the user and the expiry time, with a secret only this service knows
(the idea behind signed tokens such as JWTs; episode 24 covers authentication properly).
GET  /check   200 with X-User: <user> if the Authorization: Bearer <token> is valid; 401 if it's missing, forged
              or expired
POST /login   {"user": "...", "ttl": seconds} -> a token. No password: a stand-in for the experiments only
"""
import hashlib
import hmac
import os
import time

import web

SECRET = os.environ["AUTH_SECRET"].encode()


def signature(user: str, expires: str) -> str:
    return hmac.new(SECRET, f"{user}.{expires}".encode(), hashlib.sha256).hexdigest()[:32]


def token_for(user: str, ttl: int) -> str:
    expires = str(int(time.time()) + ttl)
    return f"{user}.{expires}.{signature(user, expires)}"


def check(token: str) -> str | None:
    """The user, if the token is genuine and not expired; otherwise None."""
    parts = token.rsplit(".", 2)
    if len(parts) != 3:
        return None
    user, expires, sig = parts
    if not expires.isdigit():
        return None
    if not hmac.compare_digest(sig, signature(user, expires)) or int(expires) < time.time():
        return None
    return user


app = web.App("auth")


@app.route("GET", r"/check")
def _check(req):
    header = req.headers.get("authorization", "")
    user = check(header[7:]) if header.startswith("Bearer ") else None
    if user is None:
        return 401, {"error": "missing, forged or expired token"}
    return 200, {"user": user}, {"X-User": user}


@app.route("POST", r"/login")
def _login(req):
    b = req.json()
    return 200, {"token": token_for(b["user"], int(b.get("ttl", 3600)))}


web.run(app)
