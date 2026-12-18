"""Small helpers shared by the experiments: HTTP calls with the standard library, saving results, the database."""
import http.client
import json
import math
import os
import statistics
import time
from pathlib import Path

import psycopg

RUNS = Path("/runs")
API = ("api", 8000)


class NoAnswer(Exception):
    """The connection dropped (or timed out) before an answer arrived. Was the request lost, or the answer?
    The client can't tell."""


def call(method: str, path: str, body: dict | bytes | None = None, headers: dict | None = None,
         host: tuple = API, timeout: float = 10.0) -> tuple[int, dict, bytes]:
    """One request on a new connection (Connection: close). Returns (status, headers, body); raises NoAnswer."""
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    hdrs = {"Connection": "close", **({"Content-Type": "application/json"} if data is not None else {}), **(headers or {})}
    conn = http.client.HTTPConnection(*host, timeout=timeout)
    try:
        conn.request(method, path, body=data, headers=hdrs)
        r = conn.getresponse()
        return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()
    except (http.client.HTTPException, ConnectionError, TimeoutError, OSError) as e:
        raise NoAnswer(type(e).__name__) from None
    finally:
        conn.close()


def save(name: str, data) -> None:
    path = RUNS / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
    print(f"saved runs/{name}", flush=True)


def db() -> psycopg.Connection:
    """A direct connection to Postgres, for counting what really happened (not through the API)."""
    return psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)


def proxy(path: str, host: str = "proxy") -> dict:
    """The proxy's control port: /stats or /reset?seed=N."""
    status, _, body = call("GET", path, host=(host, 9000))
    return json.loads(body)


def summary_ms(times_ns: list[int]) -> dict:
    ms = sorted(t / 1e6 for t in times_ns)
    n = len(ms)
    return {"calls": n, "medMs": round(statistics.median(ms), 3), "meanMs": round(sum(ms) / n, 3),
            "p99Ms": round(ms[math.ceil(0.99 * n) - 1], 3), "minMs": round(ms[0], 3), "maxMs": round(ms[-1], 3)}


def now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")
