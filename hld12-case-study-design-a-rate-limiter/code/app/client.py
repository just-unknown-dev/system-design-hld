"""HLD12: the clients that load the API (asyncio, HTTP/1.1 keep-alive, standard library only).

    python client.py trace   <plan.json> <out.json> [--path /gw/x] [--key trace]   send a planned trace on time
    python client.py edge    <out.json> [--n 100] [--half-ms 500]       n requests just before a minute boundary and
                                                                        n just after, for each algorithm's demo key
    python client.py burst   <out.json> --key K [--n 1000] [--conns 60] n requests, as fast as conns connections go
    python client.py steady  <out.json> [--rate 300] [--seconds 20] [--keys 1000]   requests at a fixed rate
    python client.py failure <out.json> [--seconds 40]                  a normal client (1 a second) and an abusive
                                                                        one (30 a second), while Redis is killed
    python client.py manners <out.json> [--want 150]                    a polite client and a hammering one
    python client.py show    <out.txt> <label:key:count[:path]>...      answers printed the way curl -i shows them

Every time stamp is time.time() in ms: the Docker VM's clock, the same one nginx and Redis use.
"""
import asyncio
import json
import math
import os
import random
import statistics
import sys
import time

HOST = os.environ.get("API_HOST", "gateway")
PORT = int(os.environ.get("API_PORT", "80"))


class Conn:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.r, self.w = reader, writer


class Pool:
    """Open connections, reused (keep-alive); a new one when none is free."""

    def __init__(self, host: str = HOST, port: int = PORT) -> None:
        self.host, self.port, self.idle = host, port, []

    async def get(self) -> Conn:
        if self.idle:
            return self.idle.pop()
        return Conn(*await asyncio.open_connection(self.host, self.port))

    def put(self, c: Conn) -> None:
        self.idle.append(c)


async def fetch(pool: Pool, path: str, headers: dict) -> dict:
    """One GET. Returns status, headers (lower-case names), the raw head (status line + header lines) and timings."""
    for attempt in (1, 2):   # a kept-alive connection the server closed: once more on a new one
        c = await pool.get()
        start, t0 = time.time() * 1000, time.perf_counter()
        try:
            head = f"GET {path} HTTP/1.1\r\nHost: api\r\n" + "".join(f"{k}: {v}\r\n" for k, v in headers.items())
            c.w.write((head + "\r\n").encode())
            line = await c.r.readline()
            if not line:
                raise ConnectionResetError("closed")
            raw = [line.decode().rstrip("\r\n")]
            hdrs = {}
            while (l := await c.r.readline()) not in (b"\r\n", b""):
                raw.append(l.decode().rstrip("\r\n"))
                k, v = raw[-1].split(":", 1)
                hdrs[k.strip().lower()] = v.strip()
            body = await c.r.readexactly(int(hdrs.get("content-length", "0")))
        except (ConnectionError, asyncio.IncompleteReadError):
            c.w.close()
            if attempt == 2:
                return {"status": 0, "start": start, "ms": (time.perf_counter() - t0) * 1000, "h": {}, "raw": [], "body": ""}
            continue
        if hdrs.get("connection", "").lower() == "close":
            c.w.close()
        else:
            pool.put(c)
        return {"status": int(raw[0].split()[1]), "start": start, "ms": (time.perf_counter() - t0) * 1000,
                "h": hdrs, "raw": raw, "body": body.decode(errors="replace")}


def keep(res: dict, *names: str) -> dict:
    return {n: res["h"][n] for n in names if n in res["h"]}


def save(path: str, data) -> None:
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, indent=0)


def arg(name: str, default):
    return type(default)(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def pct(values: list[float], p: float) -> float:
    v = sorted(values)
    return v[max(1, math.ceil(len(v) * p / 100)) - 1] if v else 0.0


async def warm(pool: Pool, n: int) -> None:
    """n requests at once with throwaway keys, before a measured run: every copy opens its Redis connections and
    starts its threads now, not during the measurement (a cold copy's first checks are slow)."""
    if n:
        await asyncio.gather(*(fetch(pool, "/api/hello", {"X-Api-Key": f"warm-{i}"}) for i in range(n)))
        await asyncio.sleep(1)


# ── modes ────────────────────────────────────────────────────────────────────────────────────────

async def trace(plan_file: str, out: str) -> None:
    """Every planned request at its planned moment, whatever the answers before it (open loop)."""
    path, key = arg("--path", "/gw/hello"), arg("--key", "trace")
    plan = json.load(open(plan_file))["requests"]
    pool, rows = Pool(), []
    t0 = time.time() * 1000 + 2000

    async def one(p: dict) -> None:
        await asyncio.sleep(max(0.0, (t0 + p["t_ms"]) / 1000 - time.time()))
        res = await fetch(pool, path, {"X-Api-Key": key, "X-Seq": str(p["seq"])})
        rows.append({"seq": p["seq"], "plannedMs": p["t_ms"], "sentMs": round(res["start"] - t0, 3),
                     "status": res["status"], "ms": round(res["ms"], 3), **keep(res, "retry-after")})

    await asyncio.gather(*(one(p) for p in plan))
    save(out, {"t0Ms": t0, "path": path, "key": key, "rows": sorted(rows, key=lambda x: x["seq"])})


async def edge(out: str) -> None:
    """For each algorithm's demo key: n requests spread over the last half_ms before a minute boundary and n over
    the first half_ms after it (100 a minute: a whole minute's quota on each side of the boundary)."""
    n, half, rounds = arg("--n", 100), arg("--half-ms", 500), arg("--rounds", 1)
    algos = ("fixed_window", "sliding_log", "sliding_window_counter", "token_bucket", "leaky_bucket")
    now = time.time() * 1000
    first = (now // 60000 + 1) * 60000
    if first - half - now < 3000:   # at least 3 s to get ready
        first += 60000
    pool, rows = Pool(), []
    await warm(pool, arg("--warm", 300))
    step = 2 * half / (2 * n)

    async def one(rnd: int, algo: str, i: int) -> None:   # round r: the r-th minute boundary, keys of its own
        boundary, offset = first + (rnd - 1) * 60000, -half + i * step
        await asyncio.sleep(max(0.0, (boundary + offset) / 1000 - time.time()))
        res = await fetch(pool, "/api/hello", {"X-Api-Key": f"demo-{algo}-r{rnd}"})
        rows.append({"round": rnd, "algorithm": algo, "i": i, "plannedMs": round(offset, 3),
                     "sentMs": round(res["start"] - boundary, 3), "status": res["status"], "ms": round(res["ms"], 3),
                     "checkedMs": round(float(res["h"]["x-now-ms"]) - boundary, 3) if "x-now-ms" in res["h"] else None,
                     "source": res["h"].get("x-limit-source", ""), **keep(res, "retry-after", "ratelimit")})

    await asyncio.gather(*(one(r, a, i) for r in range(1, rounds + 1) for a in algos for i in range(2 * n)))
    save(out, {"firstBoundaryMs": first, "n": n, "halfMs": half, "rounds": rounds,
               "rows": sorted(rows, key=lambda x: (x["round"], x["algorithm"], x["i"]))})


async def burst(out: str) -> None:
    """n requests with one API key, from conns connections at once, each sending its next as soon as it has an answer."""
    n, conns, key = arg("--n", 1000), arg("--conns", 60), arg("--key", "burst")
    pool, rows, left = Pool(), [], list(range(n))
    await warm(pool, arg("--warm", 200))
    t0 = time.time() * 1000

    async def worker() -> None:
        while left:
            i = left.pop()
            res = await fetch(pool, "/api/hello", {"X-Api-Key": key})
            rows.append({"i": i, "status": res["status"], "copy": res["h"].get("x-copy", "?"),
                         "source": res["h"].get("x-limit-source", ""),
                         "atMs": round(res["start"] - t0, 3), "ms": round(res["ms"], 3)})

    await asyncio.gather(*(worker() for _ in range(conns)))
    by_copy: dict[str, dict] = {}
    for row in rows:
        c = by_copy.setdefault(row["copy"], {"requests": 0, "allowed": 0})
        c["requests"] += 1
        c["allowed"] += row["status"] == 200
    save(out, {"key": key, "n": n, "conns": conns, "allowed": sum(r["status"] == 200 for r in rows),
               "rejected": sum(r["status"] == 429 for r in rows), "other": sum(r["status"] not in (200, 429) for r in rows),
               "spanMs": round(max(r["atMs"] + r["ms"] for r in rows), 1), "byCopy": dict(sorted(by_copy.items())),
               "sources": {x: sum(1 for r in rows if r["source"] == x) for x in sorted({r["source"] for r in rows})},
               "rows": sorted(rows, key=lambda x: x["atMs"])})


async def steady(out: str) -> None:
    """rate requests a second for seconds s, evenly spaced, each with a random one of `keys` API keys (so nobody
    reaches the limit): what the check costs when it says yes."""
    rate, seconds, keys = arg("--rate", 300), arg("--seconds", 20), arg("--keys", 1000)
    rng = random.Random(arg("--seed", 1))
    pool, rows = Pool(), []
    await warm(pool, arg("--warm", 200))
    t0 = time.time() * 1000 + 1000

    async def one(i: int) -> None:
        await asyncio.sleep(max(0.0, (t0 + i * 1000 / rate) / 1000 - time.time()))
        res = await fetch(pool, "/api/hello", {"X-Api-Key": f"user-{rng.randrange(keys)}"})
        rows.append((res["status"], round(res["ms"], 3), int(res["h"].get("x-check-us", "-1"))))

    await asyncio.gather(*(one(i) for i in range(rate * seconds)))
    ms = [r[1] for r in rows]
    check = [r[2] for r in rows if r[2] >= 0]
    save(out, {"rate": rate, "seconds": seconds, "keys": keys, "requests": len(rows),
               "statuses": {str(s): sum(1 for r in rows if r[0] == s) for s in sorted({r[0] for r in rows})},
               "medMs": round(statistics.median(ms), 3), "p99Ms": round(pct(ms, 99), 3), "maxMs": round(max(ms), 3),
               "checkMedUs": statistics.median(check) if check else None, "checkP99Us": pct(check, 99) if check else None,
               "checkMaxUs": max(check) if check else None,
               "sortedMs": [round(pct(ms, q / 2), 3) for q in range(1, 201)],
               "sortedCheckUs": [pct(check, q / 2) for q in range(1, 201)] if check else []})


async def failure(out: str) -> None:
    """A normal client (one request a second, under the limit) and an abusive one (30 a second), for seconds s.
    run_experiments.py kills Redis and starts it again meanwhile."""
    seconds = arg("--seconds", 40)
    pool, rows = Pool(), []
    await warm(pool, arg("--warm", 100))
    t0 = time.time() * 1000 + 1000
    plan = [("normal", i * 1000.0) for i in range(seconds)] + [("abusive", i * 1000 / 30) for i in range(30 * seconds)]

    async def one(who: str, at: float) -> None:
        await asyncio.sleep(max(0.0, (t0 + at) / 1000 - time.time()))
        res = await fetch(pool, "/api/hello", {"X-Api-Key": f"{who}-{arg('--tag', 'x')}"})
        rows.append({"who": who, "atMs": round(res["start"], 3), "status": res["status"], "ms": round(res["ms"], 3),
                     "source": res["h"].get("x-limit-source", "")})

    await asyncio.gather(*(one(w, a) for w, a in plan))
    save(out, {"t0Ms": t0, "seconds": seconds, "rows": sorted(rows, key=lambda x: x["atMs"])})


async def manners(out: str) -> None:
    """Two clients that each want `want` answers, as soon as they can. Both send one request at a time.
    polite: on a 429, waits Retry-After seconds. hammer: on a 429, asks again at once."""
    want, tag = arg("--want", 150), arg("--tag", "x")
    result = {}

    async def client(name: str) -> None:
        pool, ok, sent, rejected, t0, waits = Pool(), 0, 0, 0, time.perf_counter(), []
        while ok < want:
            res = await fetch(pool, "/api/hello", {"X-Api-Key": f"{name}-{tag}"})
            sent += 1
            if res["status"] == 200:
                ok += 1
            elif res["status"] == 429:
                rejected += 1
                if name == "polite":
                    waits.append(int(res["h"]["retry-after"]))
                    await asyncio.sleep(waits[-1])
        result[name] = {"want": want, "ok": ok, "sent": sent, "rejected": rejected,
                        "seconds": round(time.perf_counter() - t0, 2), "waits": waits}

    await asyncio.gather(client("polite"), client("hammer"))
    save(out, result)


async def show(out: str) -> None:
    """For each label:key:count[:path], send count requests with that key and print the last answer as curl -i would
    (the comment says which request it was for that key, counting from the first spec)."""
    pool, lines, sent = Pool(), [], {}
    for spec in sys.argv[3:]:
        label, key, count, *rest = spec.split(":")
        path = rest[0] if rest else "/api/hello"
        for _ in range(int(count)):
            res = await fetch(pool, path, {"X-Api-Key": key})
        sent[key] = sent.get(key, 0) + int(count)
        lines += [f"## {label}", f"$ curl -i -H 'X-Api-Key: {key}' http://localhost:4720{path}   # request {sent[key]}",
                  *[l for l in res["raw"] if not l.lower().startswith(("date:", "server:", "x-check-us", "x-now-ms"))],
                  "", res["body"], ""]
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines))


if __name__ == "__main__":
    mode = sys.argv[1]
    fn = {"trace": trace, "edge": edge, "burst": burst, "steady": steady, "failure": failure, "manners": manners,
          "show": show}[mode]
    args = [a for a in sys.argv[2:] if not a.startswith("--")][: (2 if mode == "trace" else 1)]
    asyncio.run(fn(*args))
