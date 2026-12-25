"""Talking to OpenSearch over HTTP with the standard library only (no client package): JSON in, JSON out."""
import http.client
import json
import os

HOST = os.environ.get("OPENSEARCH", "opensearch:9200")
# A long _reindex can answer with one Warning header per internal batch; http.client refuses a response with more than
# 100 headers (our first full run failed on it), so allow more. The distinct warnings are kept in OpenSearch.warnings.
http.client._MAXHEADERS = 100_000


class OpenSearch:
    """One keep-alive HTTP connection (a search box's server would keep one open too)."""

    def __init__(self, host: str = HOST):
        self.host = host
        self.conn = http.client.HTTPConnection(host, timeout=300)
        self.warnings = {}                             # unusual header (e.g. Warning) -> how many times

    def call(self, method: str, path: str, body=None, ndjson: bool = False):
        if body is None:
            data, ctype = None, "application/json"
        elif ndjson:
            data, ctype = ("\n".join(json.dumps(x) for x in body) + "\n").encode(), "application/x-ndjson"
        else:
            data, ctype = json.dumps(body).encode(), "application/json"
        for attempt in (1, 2):
            try:
                self.conn.request(method, path, body=data, headers={"Content-Type": ctype})
                r = self.conn.getresponse()
                raw = r.read()
                for k, v in r.headers.items():         # anything beyond the usual headers (e.g. Warning), counted
                    if k.lower() not in ("content-type", "content-length", "content-encoding", "x-opensearch-version"):
                        w = f"{k}: {v[:300]}"
                        self.warnings[w] = self.warnings.get(w, 0) + 1
                break
            except (http.client.HTTPException, ConnectionError):
                self.conn.close()
                self.conn = http.client.HTTPConnection(self.host, timeout=300)
                if attempt == 2:
                    raise
        text = raw.decode()
        if r.status >= 400:
            raise RuntimeError(f"{method} {path} -> {r.status}: {text[:500]}")
        return json.loads(text) if text.lstrip().startswith(("{", "[")) else text

    def search(self, index: str, body: dict) -> dict:
        return self.call("POST", f"/{index}/_search", body)


def doc(id: int, room: str, starts_at, title: str, notes: str) -> dict:
    """One booking as OpenSearch stores it: the title and notes searched together as one `text` field."""
    return {"id": id, "room": room, "starts_at": str(starts_at).replace(" ", "T"), "title": title, "notes": notes,
            "text": f"{title}\n{notes}"}
