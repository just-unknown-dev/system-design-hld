"""A client for our key-value store: talks to one node (its coordinator) over one kept-open HTTP connection.
One KV per thread. Every call returns (status, answer, ms): 200 = done, 503 = not enough replicas, 0 = no answer."""
import http.client
import json
import time
import urllib.parse


class KV:
    def __init__(self, host: str, port: int = 8000, timeout_s: float = 5.0) -> None:
        self.host, self.port, self.timeout_s = host, port, timeout_s
        self.conn: http.client.HTTPConnection | None = None

    def _call(self, method: str, path: str, body: dict | None = None) -> tuple[int, dict, float]:
        data = json.dumps(body).encode() if body is not None else None
        t0 = time.perf_counter()
        try:
            if self.conn is None:
                self.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_s)
            self.conn.request(method, path, body=data, headers={"Content-Type": "application/json"} if data else {})
            resp = self.conn.getresponse()
            answer = json.loads(resp.read())
            return resp.status, answer, (time.perf_counter() - t0) * 1000
        except Exception as e:                            # no answer at all (the node is unreachable)
            if self.conn:
                self.conn.close()
            self.conn = None
            return 0, {"error": type(e).__name__}, (time.perf_counter() - t0) * 1000

    def get(self, key: str, r: int) -> tuple[int, dict, float]:
        """Read with R: the newest version(s) and a context to write with."""
        return self._call("GET", f"/kv/{urllib.parse.quote(key, safe='')}?r={r}")

    def put(self, key: str, value, context: dict | None, w: int) -> tuple[int, dict, float]:
        """Write with W. Pass the context of the version you read (or {}), so the store knows what you'd seen."""
        return self._call("PUT", f"/kv/{urllib.parse.quote(key, safe='')}?w={w}", {"value": value, "context": context or {}})

    def dump(self) -> dict:
        """This node's own replica: every key and its versions."""
        return self._call("GET", "/replica-dump")[1]
