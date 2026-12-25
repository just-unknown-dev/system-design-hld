"""HTTP clients for the payments and notifications services, with the same methods as the modules.

To the bookings code a call looks exactly the same as in the monolith; underneath, it's a request over the network,
which can be slow, fail, or never answer.
timeout   seconds to wait for a connection, and then for each part of the answer. None = wait forever, which is
          Python's own default (and many HTTP clients').
One kept-alive connection per worker thread; if a kept-alive connection turns out to be closed by the other side
before it answered, the call is tried once more on a fresh connection (what pooled clients do).
"""
import http.client
import json
import threading
from urllib.parse import urlencode, urlsplit


class Unavailable(Exception):
    """The other service didn't answer in time, refused the connection, or answered with a 5xx."""


class Client:
    def __init__(self, base_url: str, timeout: float | None = None, headers: dict | None = None):
        url = urlsplit(base_url)
        self.host, self.port, self.prefix = url.hostname, url.port or 80, url.path.rstrip("/")
        self.timeout, self.headers = timeout, headers or {}
        self.local = threading.local()
        self.lock = threading.Lock()
        self.in_flight = 0          # calls waiting for this service right now (for the experiments' samples)

    def call(self, method: str, path: str, body=None, query: dict | None = None, headers: dict | None = None):
        with self.lock:
            self.in_flight += 1
        try:
            return self.exchange(method, path, body, query, headers)
        finally:
            with self.lock:
                self.in_flight -= 1

    def exchange(self, method: str, path: str, body, query: dict | None, headers: dict | None):
        target = self.prefix + path + ("?" + urlencode(query) if query else "")
        data = json.dumps(body).encode() if body is not None else None
        hdrs = {**self.headers, **(headers or {}), **({"Content-Type": "application/json"} if data else {})}
        for attempt in (1, 2):
            conn = getattr(self.local, "conn", None)
            reused = conn is not None
            if conn is None:
                conn = self.local.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
            try:
                conn.request(method, target, body=data, headers=hdrs)
                r = conn.getresponse()
                out = json.loads(r.read() or b"null")
            except (OSError, http.client.HTTPException) as e:   # refused, reset, timed out, closed...
                conn.close()
                self.local.conn = None
                if attempt == 1 and reused and not isinstance(e, TimeoutError):
                    continue          # a kept-alive connection the other side had closed: once more, fresh
                raise Unavailable(f"{type(e).__name__}: {e}") from None
            if r.status >= 500:
                raise Unavailable(f"{r.status}: {out}")
            return r.status, out


class PaymentsClient(Client):
    def quote(self, price_cents: int, hours: int, headers: dict | None = None) -> dict:
        return self.call("GET", "/payments/quote", query={"price": price_cents, "hours": hours}, headers=headers)[1]

    def charge(self, booking_id: int, amount: int, key: str) -> dict:
        return self.call("POST", "/payments/charges", {"booking": booking_id, "amount": amount, "key": key})[1]

    def receipt(self, booking_id: int) -> dict | None:
        status, out = self.call("GET", f"/payments/{booking_id}")
        return out if status == 200 else None


class NotificationsClient(Client):
    def send(self, user: str, booking_id: int, text: str) -> dict:
        return self.call("POST", "/notifications", {"user": user, "booking": booking_id, "text": text})[1]

    def for_booking(self, booking_id: int) -> list[dict]:
        return self.call("GET", "/notifications", query={"booking": booking_id})[1]
