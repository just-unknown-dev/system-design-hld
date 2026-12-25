"""A tiny client for etcd's JSON gateway (the same API as etcdctl, over HTTP: POST /v3/kv/put, /v3/kv/range, ...).
One Etcd per thread (one kept-open connection). Keys and values travel base64-encoded, as the gateway wants.
Every call returns (ok, answer, ms); ok is False when etcd answered with an error or didn't answer in time."""
import base64
import http.client
import json
import time


def b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


def unb64(s: str) -> str:
    return base64.b64decode(s).decode()


class Etcd:
    def __init__(self, host: str, timeout_s: float = 15.0) -> None:
        self.host, self.timeout_s = host, timeout_s
        self.conn: http.client.HTTPConnection | None = None

    def call(self, path: str, body: dict, timeout_s: float | None = None) -> tuple[bool, dict, float]:
        t0 = time.perf_counter()
        try:
            if self.conn is None:
                self.conn = http.client.HTTPConnection(self.host, 2379, timeout=timeout_s or self.timeout_s)
            elif timeout_s:
                self.conn.timeout = timeout_s
                if self.conn.sock:
                    self.conn.sock.settimeout(timeout_s)
            self.conn.request("POST", path, body=json.dumps(body), headers={"Content-Type": "application/json"})
            resp = self.conn.getresponse()
            answer = json.loads(resp.read() or b"{}")
            ok = resp.status == 200 and "error" not in answer and "code" not in answer
            return ok, answer, (time.perf_counter() - t0) * 1000
        except Exception as e:                            # no answer in time, or the connection broke
            if self.conn:
                self.conn.close()
            self.conn = None
            return False, {"error": f"{type(e).__name__}: client gave up" if isinstance(e, TimeoutError)
                           else type(e).__name__}, (time.perf_counter() - t0) * 1000

    def put(self, key: str, value: str, **kw) -> tuple[bool, dict, float]:
        return self.call("/v3/kv/put", {"key": b64(key), "value": b64(value)}, **kw)

    def get(self, key: str, serializable: bool = False, **kw) -> tuple[bool, str | None, float, dict]:
        """A linearizable read (the default: it checks with the leader) or a serializable one (this member answers
        from its own copy). Returns (ok, value or None, ms, answer)."""
        ok, answer, ms = self.call("/v3/kv/range", {"key": b64(key), "serializable": serializable}, **kw)
        kvs = answer.get("kvs") or []
        return ok, (unb64(kvs[0]["value"]) if kvs else None), ms, answer

    def create_if_absent(self, key: str, value: str, **kw) -> tuple[bool, bool | None, float, dict]:
        """A transaction: put the key only if it doesn't exist yet (its create_revision is 0).
        Returns (ok, created?, ms, answer)."""
        ok, answer, ms = self.call("/v3/kv/txn", {
            "compare": [{"key": b64(key), "target": "CREATE", "result": "EQUAL", "create_revision": "0"}],
            "success": [{"request_put": {"key": b64(key), "value": b64(value)}}],
            "failure": [{"request_range": {"key": b64(key)}}]}, **kw)
        return ok, (bool(answer.get("succeeded")) if ok else None), ms, answer

    def status(self, **kw) -> tuple[bool, dict, float]:
        """This member's own view: its id, the leader it knows (0 = none), the raft term and index."""
        return self.call("/v3/maintenance/status", {}, **kw)

    def move_leader(self, target_id: str, **kw) -> tuple[bool, dict, float]:
        """Ask the leader (call this on the leader) to hand leadership to another member."""
        return self.call("/v3/maintenance/transfer-leadership", {"targetID": target_id}, **kw)
