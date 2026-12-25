"""A node of our small replicated key-value store: a replica (it keeps a copy of the data) and a coordinator (it takes
a client's request and asks the replicas). Python standard library only. HLD20 grows it into a full Dynamo-style store
(a hash ring, hinted handoff, read repair, gossip, Merkle trees); here every key lives on all N = 3 nodes.

How a request is coordinated (the way Dynamo does it, DeCandia et al., SOSP 2007, section 4.5):
    write  PUT /kv/<key>?w=W   body {"value": ..., "context": <the clock the client last read>}
           the coordinator makes the new version's clock (the context plus one more tick of its own counter), sends
           it to all N replicas at once, and answers as soon as W of them have stored it. The others still get it,
           later. If W can't be reached, the answer is 503, and the write is NOT undone on the replicas that took it.
    read   GET /kv/<key>?r=R
           the coordinator asks all N replicas at once and answers with the newest version(s) among the first R
           answers (several "siblings" if they're concurrent), plus their merged clock as the context for a next write.
If R + W > N, every read's R replicas include at least one of every acknowledged write's W replicas.

Replica (internal) API: GET /replica/<key>, PUT /replica/<key> (body: a version), GET /replica-dump. Also /health
and /stats. Settings (environment):
    NODE                this node's name, e.g. a
    PEERS               the N replicas: name=host:port@datacenter, comma-separated (this node listens on its own port)
    WAN_DELAY_MS        an added one-way delay on every message between two different data centers (default 0)
    REPLICA_TIMEOUT_MS  how long a coordinator waits for one replica before counting it as failed (default 1000)
"""
import http.client
import itertools
import json
import os
import threading
import time
import urllib.parse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from store import Store
from versions import Clock, Version, merge, newest

NODE = os.environ.get("NODE", "a")
PEERS: dict[str, tuple[str, int, str]] = {}               # name -> (host, port, data center)
for item in os.environ.get("PEERS", "a=127.0.0.1:8000@dc1").split(","):
    name, rest = item.split("=")
    address, dc = rest.split("@")
    host, port = address.split(":")
    PEERS[name] = (host, int(port), dc)
N = len(PEERS)
MY_DC = PEERS[NODE][2]
WAN_DELAY_S = float(os.environ.get("WAN_DELAY_MS", "0")) / 1000
REPLICA_TIMEOUT_S = float(os.environ.get("REPLICA_TIMEOUT_MS", "1000")) / 1000

store = Store()
ticks = itertools.count(1)                                # this node's own counter in every clock it makes
ticks_lock = threading.Lock()
pool = ThreadPoolExecutor(max_workers=256)                # calls to replicas run here, in parallel (a call to a
                                                          # cut-off replica holds its thread until the timeout)
local = threading.local()                                 # each pool thread keeps one open connection per replica
stats = {"reads": 0, "writes": 0, "readsRefused": 0, "writesRefused": 0}
stats_lock = threading.Lock()


def call_replica(peer: str, method: str, key: str, body: dict | None = None) -> dict:
    """One message to one replica and its answer. Between data centers, each direction waits WAN_DELAY_MS first."""
    host, port, dc = PEERS[peer]
    if peer == NODE:
        host = "127.0.0.1"                                # our own replica: always reachable, even when cut off
    far = dc != MY_DC
    conns = getattr(local, "conns", None)
    if conns is None:
        conns = local.conns = {}
    if far:
        time.sleep(WAN_DELAY_S)                           # the request crosses the link between data centers
    try:
        conn = conns.get(peer) or http.client.HTTPConnection(host, port, timeout=REPLICA_TIMEOUT_S)
        conns[peer] = conn
        data = json.dumps(body).encode() if body is not None else None
        conn.request(method, "/replica/" + urllib.parse.quote(key, safe=""), body=data,
                     headers={"Content-Type": "application/json"} if data else {})
        resp = conn.getresponse()
        answer = json.loads(resp.read())
        if resp.status != 200:
            raise RuntimeError(f"replica {peer} answered {resp.status}")
    except Exception:
        conn = conns.pop(peer, None)
        if conn:
            conn.close()
        raise
    if far:
        time.sleep(WAN_DELAY_S)                           # and so does the answer
    return answer


def ask_all(method: str, key: str, need: int, body: dict | None = None) -> tuple[dict, dict]:
    """Send to all N replicas at once; return when `need` have answered, or as soon as that's impossible.
    Returns ({replica: answer}, {replica: why it failed}); replicas still running keep going in the background."""
    started = {pool.submit(call_replica, peer, method, key, body): peer for peer in PEERS}
    replied: dict[str, dict] = {}
    failed: dict[str, str] = {}
    pending = set(started)
    while pending and len(replied) < need and len(failed) <= N - need:
        done, pending = wait(pending, return_when=FIRST_COMPLETED)
        for f in done:
            try:
                replied[started[f]] = f.result()
            except Exception as e:                        # timed out, refused, unreachable
                failed[started[f]] = type(e).__name__
    return replied, failed


def coordinate_write(key: str, value, context: Clock, w: int) -> tuple[int, dict]:
    with ticks_lock:
        tick = next(ticks)
    clock = {**context, NODE: tick}                       # the new version has seen the context, plus this write
    version: Version = {"value": value, "clock": clock}
    replied, failed = ask_all("PUT", key, w, version)
    ok = len(replied) >= w
    with stats_lock:
        stats["writes"] += 1
        stats["writesRefused"] += not ok
    body = {"clock": clock, "acked": sorted(replied), "failed": failed}
    if not ok:
        body["error"] = f"only {len(replied)} of the {w} replicas needed stored it"
    return (200 if ok else 503), body


def coordinate_read(key: str, r: int) -> tuple[int, dict]:
    replied, failed = ask_all("GET", key, r)
    ok = len(replied) >= r
    with stats_lock:
        stats["reads"] += 1
        stats["readsRefused"] += not ok
    if not ok:
        return 503, {"error": f"only {len(replied)} of the {r} replicas needed answered",
                     "replied": sorted(replied), "failed": failed}
    versions = newest([v for answer in replied.values() for v in answer["versions"]])
    return 200, {"versions": versions, "context": merge(*(v["clock"] for v in versions)),
                 "replied": sorted(replied), "failed": failed}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"                         # keep connections open between requests
    disable_nagle_algorithm = True                        # send each answer at once (else small replies can wait
                                                          # ~40 ms for the other side's delayed ACK)

    def log_message(self, *args) -> None:                 # quiet
        pass

    def send(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self) -> dict:
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")

    def route(self) -> tuple[str, str, dict]:
        url = urllib.parse.urlsplit(self.path)
        parts = url.path.split("/", 2)
        key = urllib.parse.unquote(parts[2]) if len(parts) > 2 else ""
        return parts[1], key, dict(urllib.parse.parse_qsl(url.query))

    def do_GET(self) -> None:
        kind, key, q = self.route()
        if kind == "replica":
            self.send(200, {"versions": store.get(key)})
        elif kind == "kv":
            self.send(*coordinate_read(key, int(q.get("r", 1))))
        elif kind == "replica-dump":
            self.send(200, {k: store.get(k) for k in store.keys()})
        elif kind == "stats":
            with stats_lock:
                self.send(200, {**stats, "applied": store.applied, "ignored": store.ignored, "keys": len(store.keys())})
        elif kind == "health":
            self.send(200, {"node": NODE, "dc": MY_DC, "n": N})
        else:
            self.send(404, {"error": "not found"})

    def do_PUT(self) -> None:
        kind, key, q = self.route()
        body = self.body()
        if kind == "replica":
            self.send(200, {"applied": store.put(key, {"value": body["value"], "clock": body["clock"]})})
        elif kind == "kv":
            self.send(*coordinate_write(key, body.get("value"), body.get("context") or {}, int(q.get("w", 1))))
        else:
            self.send(404, {"error": "not found"})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PEERS[NODE][1]), Handler)
    server.daemon_threads = True
    print(f"node {NODE} ({MY_DC}) of {N}: {', '.join(PEERS)}; WAN delay {WAN_DELAY_S * 1000:g} ms", flush=True)
    server.serve_forever()
