"""Turns HLD16's saved runs into the video's data file, so no scene retypes a number.

    python make_hld16_data.py
writes remotion/src/episodes/hld16/hld16Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import csv
import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld16" / "hld16Data.ts"
HLD07_USERS = HERE.parents[1] / "hld07-load-balancers-and-reverse-proxies" / "code" / "runs" / "hash" / "users.csv"
sys.path.insert(0, str(HERE))
from run_experiments import AFTER, BEFORE, RATE, ROUNDS, SAMPLE_KEYS, VNODES  # noqa: E402

RECOVERED_PCT = 95.0    # "recovered" = the first second after which the hit rate stays at or above this
CPU_BUSY_PCT = 90.0     # Postgres has 1 CPU: a second at ≥ 90 % of it counts as flat out


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def r1(x, nd: int = 1):
    return None if x is None else round(x, nd)


def spread_of(values: list[float]) -> dict:
    v = sorted(values)
    return {"min": v[0], "median": statistics.median(v), "max": v[-1]}


# ---------------------------------------------------------------- HLD07's callback (its own saved run)
def callbacks() -> dict:
    with open(HLD07_USERS, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    moved = lambda a, b: sum(1 for r in rows if r[a] != r[b])
    return {"hld07": {"users": len(rows), "hashMoved": moved("hash-3", "hash-4"),
                      "consistentMoved": moved("consistent-3", "consistent-4"), "from": 3, "to": 4,
                      "source": "HLD07 code/runs/hash/users.csv (nginx 1.31.8: hash vs hash … consistent)"}}


# ---------------------------------------------------------------- a million keys (load/keys.py)
def keys() -> dict:
    k = load("keys/keys.json")
    n = k["keys"]
    pct = lambda x: round(100 * x / n, 2)
    names = {"mod": "mod", "ring-1": "ring1", "ring-10": "ring10", "ring-100": "ring100", "ring-1000": "ring1000"}
    moves = {}
    for event in ("add", "remove"):
        m = k["moves"][event]
        moves[event] = {"nodesBefore": m["nodesBefore"], "nodesAfter": m["nodesAfter"]}
        for raw, short in names.items():
            x = m[raw]
            entry = {"moved": x["moved"], "pct": pct(x["moved"]), "movedBetweenOld": x["movedBetweenOld"],
                     "before": x["before"], "after": x["after"], "matrix": x["matrix"],
                     "beforePct": {node: pct(c) for node, c in x["before"].items()},
                     "afterPct": {node: pct(c) for node, c in x["after"].items()}}
            if event == "add":
                entry["toNew"] = sum(c for pair, c in x["matrix"].items() if pair.endswith(">" + k["new"])
                                     and not pair.startswith(k["new"]))
            else:
                dead = k["dead"]
                got = {pair.split(">")[1]: c for pair, c in x["matrix"].items() if pair.startswith(dead + ">")}
                entry["deadKeys"] = sum(got.values())
                entry["deadWentTo"] = got
                entry["deadWentToPct"] = {node: round(100 * c / sum(got.values()), 1) for node, c in got.items()}
                entry["busiestAfterPct"] = max(entry["afterPct"].values())
            moves[event][short] = entry
    four = len(k["nodes"])
    spread = []
    for v in k["sweep"]:
        rows = k["spread"][str(v)]
        mx = [r["maxOverFair"] for r in rows]
        s0 = rows[0]
        spread.append({"vnodes": v, "points": v * four,
                       "busiestOverFair": {kk: round(x, 3) for kk, x in spread_of(mx).items()},
                       "quietestOverFair": {kk: round(x, 3) for kk, x in spread_of([r["minOverFair"] for r in rows]).items()},
                       "cvPctMedian": round(statistics.median(r["cvPct"] for r in rows), 2),
                       "efficiencyMedian": round(statistics.median(1 / x for x in mx), 3),   # Dynamo's: average ÷ busiest
                       "seed0": {"sharesPct": {node: pct(c) for node, c in s0["shares"].items()},
                                 "busiestOverFair": round(s0["maxOverFair"], 3),
                                 "quietestOverFair": round(s0["minOverFair"], 3)}})
    seed_moves = {}
    for v, rows in k["seedMoves"].items():
        seed_moves[f"ring{v}"] = {
            "addTakenPct": {kk: round(100 * x / n, 2) for kk, x in spread_of([r["addTaken"] for r in rows]).items()},
            "removeLeftPct": {kk: round(100 * x / n, 2) for kk, x in spread_of([r["removeLeft"] for r in rows]).items()},
            "biggestReceiverPct": {kk: round(x, 1) for kk, x in spread_of([r["biggestReceiverPct"] for r in rows]).items()},
            "busiestAfterRemoveOverFair": {kk: round(x, 3) for kk, x in
                                           spread_of([r["busiestAfterRemoveOverFair"] for r in rows]).items()},
            "addTakenPctAll": [round(100 * r["addTaken"] / n, 2) for r in rows],
        }
    w = k["weights"]
    rp = k["replicas"]
    return {
        "count": n, "nodes": k["nodes"], "new": k["new"], "dead": k["dead"], "seeds": k["seeds"], "python": k["python"],
        # hash % 4 → hash % 5: a key stays only when both remainders pick the same node; over 20 consecutive hash
        # values (4 × 5), that's 0, 1, 2, 3: 4 of 20. Losing one of 4 (→ % 3): 3 of 12 stay.
        "modMath": {"addStay": sum(1 for x in range(20) if x % 4 == x % 5), "addOf": 20,
                    "removeStay": sum(1 for x in range(12) if [0, 1, 2, 3][x % 4] == [0, 1, 3][x % 3]),
                    "removeOf": 12},
        "ideal": {"addPct": round(100 / (four + 1), 2), "removePct": round(100 / four, 2), "fairPct": round(100 / four, 2),
                  "fairAfterRemovePct": round(100 / (four - 1), 2)},
        "moves": moves,
        "modTable": k["examples"]["modTable"],
        "spread": spread,
        "seedMoves": seed_moves,
        "weights": {"vnodes": w["vnodes"], "weight": w["weight"], "points": w["points"],
                    "sharesPct": {node: pct(c) for node, c in w["shares"].items()},
                    "idealBigPct": round(100 * 2 / 6, 2),
                    "bigOverSeedsPct": {kk: round(100 * x / n, 2) for kk, x in spread_of(w["bigShareOverSeeds"]).items()}},
        "replicas": {"nodes": rp["nodes"], "vnodes": rp["vnodes"], "copies": rp["replicas"],
                     "holdsPct": {node: pct(c) for node, c in rp["holds"].items()},
                     "idealHoldsPct": round(100 * rp["replicas"] / len(rp["nodes"]), 2),
                     "naiveDuplicateKeys": rp["naiveDuplicateKeys"], "naiveDuplicatePct": pct(rp["naiveDuplicateKeys"]),
                     "pointsSkipped": rp["pointsSkipped"], "examples": rp["examples"]},
        "lookups": k["lookups"],
        "ring": {"points": k["examples"]["points"], "keys": k["examples"]["keys"]},
    }


# ---------------------------------------------------------------- the live cache tier
ROLL = 5   # "back above 95 %" is judged on the hit rate over 5-second windows (one second holds ~100 requests: noisy)


def rolling(seconds: list[dict]) -> list[dict]:
    """The hit rate over the ROLL seconds starting at each second after the change."""
    after = [s for s in seconds if s["s"] >= 0]
    out = []
    for i in range(len(after) - ROLL + 1):
        w = after[i:i + ROLL]
        out.append({"s": w[0]["s"], "hitPct": round(100 * sum(x["hits"] for x in w) / sum(x["lookups"] for x in w), 2)})
    return out


def recovered_at(seconds: list[dict]) -> int | None:
    """The first second after the change from which the ROLL-second hit rate stays ≥ RECOVERED_PCT to the end of the
    run (None: not within the run)."""
    roll = rolling(seconds)
    for i, r in enumerate(roll):
        if all(x["hitPct"] >= RECOVERED_PCT for x in roll[i:]):
            return r["s"]
    return None


def lowest(seconds: list[dict]) -> dict:
    after = [s for s in seconds if s["s"] >= 0 and s["hitPct"] is not None]
    worst = min(after, key=lambda s: s["hitPct"])
    peak = max(after, key=lambda s: s["dbQueries"])
    cpu = [s["dbCpuPct"] for s in after if s["dbCpuPct"] is not None]
    busy = [s["s"] for s in after if s["dbCpuPct"] is not None and s["dbCpuPct"] >= CPU_BUSY_PCT]
    return {"hitPct": worst["hitPct"], "hitAt": worst["s"], "dbPeakPerSecond": peak["dbQueries"], "dbPeakAt": peak["s"],
            "dbCpuPeakPct": max(cpu) if cpu else None,
            "dbCpuBusySeconds": len(busy),               # seconds after the change with Postgres's CPU ≥ CPU_BUSY_PCT
            "dbCpuBusyLastS": max(busy) if busy else None,
            "p99PeakMs": max(s["p99Ms"] for s in after if s["p99Ms"] is not None),
            "maxMs": max(s["maxMs"] for s in after if s["maxMs"] is not None)}


def live_run(event: str, routing: str, n: int, suffix: str = "") -> dict:
    s = load(f"{event}/round-{n}/{routing}{suffix}-summary.json")
    keep = ("event", "routing", "replicas", "tier", "round", "k6", "t0", "events", "warm", "placement", "held", "dbsizeBefore", "dbsizeAfter", "cacheInfo", "db",
            "counts", "steady", "after10", "after30", "afterAll", "seconds")
    out = {k: s[k] for k in keep}
    # In a remove run the change (t0) is the moment the service logged the first request that met the dead node. k6
    # sent that same request a hair earlier (and its start is rebuilt from an end time stored to the whole millisecond,
    # minus the duration), so by k6's clock it falls in second -1: k6 counts one request more than the service's log
    # there and one fewer in second 0, and second -1's slowest is that request, with its timeouts. 8 of the 9 remove
    # runs (the ninth had no such request: the watcher dropped the node first). Flagged so the chart can draw it on
    # the change line.
    sec = {x["s"]: x for x in out["seconds"]}
    out["boundaryShift"] = int(sec[-1]["requests"] - sec[-1]["lookups"] == 1 and sec[0]["lookups"] - sec[0]["requests"] == 1)
    dropped = [t for t, w in s["events"] if w.startswith("dropped")]
    out["droppedAfterS"] = dropped[0] if dropped else None   # events are already in s after t0
    out["recoveredAt"] = recovered_at(s["seconds"])
    out["rolling"] = rolling(s["seconds"])
    out["low"] = lowest(s["seconds"])
    return out


def live_case(event: str, routing: str, suffix: str = "") -> dict:
    runs = [live_run(event, routing, n, suffix) for n in range(1, ROUNDS + 1)]
    best = min(runs, key=lambda r: r["after30"]["p99Ms"])   # the fastest round by p99 (30 s after the change)
    every = [{"round": r["round"], "p99Ms": r["after30"]["p99Ms"], "maxMs": r["after30"]["maxMs"],
              "hitPct30": r["after30"]["hitPct"], "lowHitPct": r["low"]["hitPct"], "dbQueries": r["afterAll"]["dbQueries"],
              "dbQueries30": r["after30"]["dbQueries"], "dbPeakPerSecond": r["low"]["dbPeakPerSecond"],
              "recoveredAt": r["recoveredAt"], "failed": r["afterAll"]["failed"], "errors": r["afterAll"]["errors"]}
             for r in runs]
    return {**best, "every": every,
            "pooled": {"dbQueries": [r["afterAll"]["dbQueries"] for r in runs],
                       "lowHitPct": [r["low"]["hitPct"] for r in runs],
                       "recoveredAt": [r["recoveredAt"] for r in runs]}}


def answers_moved() -> dict:
    """Of the live system's 2,400 day-view keys (the service's own KEYS lines, read from service.py), how many get a
    new node when cache-5 joins and when cache-3 dies, for mod N and the ring (ring.py, VNODES points): the misses the
    change can cause. Computed, so it is checked against the runs' DB queries, not measured."""
    sys.path.insert(0, str(HERE / "app"))
    import ring                                                          # stdlib only: hashlib + bisect
    from datetime import date, timedelta
    tree = ast.parse((HERE / "app/service.py").read_text(encoding="utf-8"))
    names = {"DAYS", "PEOPLE", "KEYS"}
    ns = {"date": date, "timedelta": timedelta}
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id in names for t in node.targets):
            exec(compile(ast.Module([node], []), "service.py", "exec"), ns)  # noqa: S102 (our own file)
    keys = ns["KEYS"]
    four = ["cache-1", "cache-2", "cache-3", "cache-4"]
    after = {"add": four + ["cache-5"], "remove": [n for n in four if n != "cache-3"]}
    out = {"answers": len(keys)}
    for event, nodes in after.items():
        out[event] = {}
        for kind in ("mod", "ring"):
            old, new = ring.router(kind, four, VNODES), ring.router(kind, nodes, VNODES)
            out[event][kind] = sum(old.node_for(k) != new.node_for(k) for k in keys)
    return out


def sample_keys() -> dict:
    """The sample keys' homes, step by step (S03's strip): the 64-bit hash, its remainders and the node each routing
    picks with 4 and 5 nodes. Computed with ring.py, the service's own routing code."""
    import ring                                                          # on sys.path from answers_moved()
    four = ["cache-1", "cache-2", "cache-3", "cache-4"]
    out = {}
    for k in SAMPLE_KEYS:
        x = ring.h(k)
        out[k] = {"hash": x, "mod4": x % 4, "mod5": x % 5,
                  "mod4Node": ring.router("mod", four).node_for(k), "mod5Node": ring.router("mod", four + ["cache-5"]).node_for(k),
                  "ring4Node": ring.router("ring", four, VNODES).node_for(k),
                  "ring5Node": ring.router("ring", four + ["cache-5"], VNODES).node_for(k)}
    return out


def js_safe(v):
    """Integers from 2^53 up (the 64-bit hashes) become strings: a JavaScript number would round them."""
    if isinstance(v, dict):
        return {k: js_safe(x) for k, x in v.items()}
    if isinstance(v, list):
        return [js_safe(x) for x in v]
    if isinstance(v, int) and not isinstance(v, bool) and abs(v) >= 2 ** 53:
        return str(v)
    return v


def live() -> dict:
    out = {"rate": RATE, "before": BEFORE, "after": AFTER, "vnodes": VNODES, "rounds": ROUNDS, "answers": 2400,
           "recoveredPct": RECOVERED_PCT, "sampleKeys": SAMPLE_KEYS}
    for event in ("add", "remove"):
        out[event] = {routing: live_case(event, routing) for routing in ("mod", "ring")}
    out["replicas"] = live_case("remove", "ring", "-r3")
    # how long after the first failed request the watcher dropped the dead node, in every remove run (all rounds)
    out["droppedAfterS"] = [round(t, 4) for event, routing, suffix in (("remove", "mod", ""), ("remove", "ring", ""),
                                                                    ("remove", "ring", "-r3"))
                            for n in range(1, ROUNDS + 1)
                            for t, w in load(f"{event}/round-{n}/{routing}{suffix}-summary.json")["events"]
                            if w.startswith("dropped")]
    a, rm = out["add"], out["remove"]
    out["computed"] = {
        "addDbTimes": round(a["mod"]["afterAll"]["dbQueries"] / a["ring"]["afterAll"]["dbQueries"], 1),
        "removeDbTimes": round(rm["mod"]["afterAll"]["dbQueries"] / rm["ring"]["afterAll"]["dbQueries"], 1),
        "addP99Times": round(a["mod"]["after30"]["p99Ms"] / a["ring"]["after30"]["p99Ms"], 1),
        "answersMoved": answers_moved(),
        "sampleKeys": sample_keys(),
    }
    return out


def capacity() -> dict:
    """Postgres flat out: every fresh stack's first /warm computed all 2,400 answers, ten at a time."""
    runs = [load("capacity/warm.json")]
    for event, routing, suffix in (("add", "mod", ""), ("remove", "mod", ""), ("remove", "ring", "-r3")):
        w = load(f"{event}/round-1/{routing}{suffix}-summary.json")["warm"]
        if "computeS" in w:
            runs.append({"warm": w, "perSecond": round(w["keys"] / w["computeS"], 2)})
    best = max(runs, key=lambda r: r["perSecond"])
    return {"perSecond": best["perSecond"], "every": [r["perSecond"] for r in runs], "answers": 2400,
            "bytes": best["warm"]["bytes"], "computeS": best["warm"]["computeS"]}


# ---------------------------------------------------------------- the real code, for the code cards
def code_of(path: Path, *names: str) -> dict:
    """The real lines of these functions, classes, methods (`Class.method`) or constants, by name."""
    src = text(path)
    lines = src.split("\n")
    tree = ast.parse(src)
    found = {}
    for node in tree.body:
        name = getattr(node, "name", None) or (node.targets[0].id if isinstance(node, ast.Assign) else None)
        if name in names:
            found[name] = lines[node.lineno - 1:node.end_lineno]
        if isinstance(node, ast.ClassDef):
            for item in node.body:
                full = f"{node.name}.{getattr(item, 'name', '')}"
                if full in names:
                    found[full] = [l[4:] for l in lines[item.lineno - 1:item.end_lineno]]
    missing = set(names) - set(found)
    assert not missing, f"not found in {path.name}: {missing}"
    return found


FIELDS = """
The fields (times in ms, rates a second, shares in % of all keys). Key counts are exact (deterministic: one run);
timed runs were repeated ROUNDS times, interleaved, and a timed case shows its fastest round by p99 over the 30 s after
the change (a pause on the laptop only ever adds delay), with every round in `every`:
environment     the laptop, Docker, Postgres, Redis, k6 and Python versions (runs/environment.txt)
callbacks       hld07: HLD07's own saved run (nginx, 1,000 users, 3 → 4 copies): hashMoved / consistentMoved
keys            a million keys (`booking:1` …), 4 cache nodes, counted with app/ring.py's own node_for (load/keys.py):
                modMath (computed: of 20 consecutive hash values, addStay stay when % 4 → % 5; of 12, removeStay
                when % 4 → % 3); ideal.addPct / removePct / fairPct (computed: 1/(N+1), 1/N);
                moves.add / moves.remove × mod / ring1 / ring10 / ring100 / ring1000 (1 … 1,000 points per node):
                moved, pct, movedBetweenOld (keys that moved between two nodes that were there all along), toNew,
                before / after (keys per node) and *Pct, matrix ("cache-1>cache-5": keys), deadKeys / deadWentTo /
                deadWentToPct (where cache-3's keys went), busiestAfterPct;
                modTable[] (the first 20 keys: hash % 4, % 5, % 20, node before / after);
                spread[] per vnodes (points = vnodes × 4) over `seeds` rings: busiestOverFair / quietestOverFair
                {min, median, max} (a node's share ÷ the fair 25 %), cvPctMedian (std ÷ fair), efficiencyMedian
                (Dynamo's load-balancing efficiency: average ÷ busiest), seed0 (the real names: sharesPct);
                seedMoves.ring1 … ring1000 over the seeds: addTakenPct, removeLeftPct, biggestReceiverPct (the
                share of a dead node's keys that one survivor got), busiestAfterRemoveOverFair;
                weights (cache-5 with twice the points): sharesPct, idealBigPct (computed), bigOverSeedsPct;
                replicas (5 nodes, 3 copies each): holdsPct, idealHoldsPct (computed), naiveDuplicatePct (keys whose
                next 3 points hold a node twice), examples[] {key, position, preference, nextPoints};
                lookups (µs per lookup, timeit, fastest of 5 rounds); ring.points["v-N"] {at (0–1 of the circle),
                node} and ring.keys[] (the first 48 keys: `at` and their node under each routing, e.g. "ring-100-5")
capacity        Postgres flat out: perSecond (day views a second with 10 at a time, nothing cached; the fastest of
                `every` fresh stacks), computeS, bytes (the 2,400 answers)
live            the cache tier at peak: `rate` day views a second over `answers` answers (every one equally likely),
                `before` s steady, then the change, then `after` s; vnodes per node on the ring;
                add.mod / add.ring (a fifth node joins), remove.mod / remove.ring (cache-3 is killed), replicas (3
                copies on 5 nodes, cache-3 killed): each the fastest round by p99: t0 (the change, on the
                containers' clock), events[] [s after t0, what], warm, placement / held (the sample keys' nodes and
                redis-cli EXISTS on every node), dbsizeBefore / dbsizeAfter (redis-cli DBSIZE per node), cacheInfo
                (each node's own hits / misses), db (pg_stat_statements: day-view calls), counts (the service's own),
                steady / after10 / after30 / afterAll (windows: requests, failed, lookups, hits, hitPct, misses,
                errors, hitsAfterError, dbQueries, medMs, p99Ms, p999Ms, maxMs, routeUsMed, cacheMsMed, dbMsMed),
                seconds[] (1 s slices from t0: requests, hits, hitPct, errors, dbQueries, medMs, p99Ms, maxMs,
                dbCpuPct), boundaryShift (1: second -1 holds, by k6's millisecond clock, a request the service logged at
                the change: draw it on the change line), droppedAfterS (when the watcher dropped the dead node), rolling[] (the hit rate over 5 s from each second), recoveredAt (the first
                second from which that stays ≥ recoveredPct to the end of the run), low (hitPct,
                dbPeakPerSecond, dbCpuPeakPct, dbCpuBusySeconds (seconds with Postgres's CPU ≥ 90 %), p99PeakMs, maxMs), every[] (each round), pooled; computed.* = ratios; computed.answersMoved = of the 2,400 day-view keys, how many get a new node
                (add / remove × mod / ring), from service.py's KEYS and ring.py; computed.sampleKeys[key] = hash, mod4, mod5
                and the node under mod / ring with 4 and 5 nodes (ring.py). Hashes (64-bit) are strings: JS numbers would round them;
                droppedAfterS[] (every remove run: s from the first failed request to the watcher dropping the node)
code            the real lines (app/ring.py, app/service.py, load/keys.py) by name, for the code cards
quotes          verbatim quotes with their sources (see ../sources.md)
"""

QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "kargerLocation": {"text": "When the range of the hash function (p in the example) changed, almost every item would be hashed to a new location.",
                       "source": "Karger, Lehman, Leighton, Panigrahy, Levine & Lewin, Consistent Hashing and Random Trees, STOC 1997, §4"},
    "kargerUseless": {"text": "Suddenly, all cached data is useless because clients are looking for it in a different location.",
                      "source": "Karger et al., STOC 1997, §4"},
    "kargerSmooth": {"text": "the expected fraction of objects that must be moved to a new cache is the minimum needed to maintain a balanced load across the caches.",
                     "source": "Karger et al., STOC 1997, §4"},
    "kargerPoints": {"text": "we actually need to have more than one point in the unit interval associated with each bucket.",
                     "source": "Karger et al., STOC 1997, §4.2"},
    "kargerOnlyNew": {"text": "When a new bucket is added, the only items that move are those that are now closest to one of the new bucket's associated points.",
                      "source": "Karger et al., STOC 1997, §4.2"},
    "kargerNoOld": {"text": "No items move between old buckets.", "source": "Karger et al., STOC 1997, §4.2"},
    "akamaiFirst": {"text": "Consistent hashing was the first algorithmic innovation in Akamai's CDN",
                    "source": "Maggs & Sitaraman (Akamai), Algorithmic Nuggets in Content Delivery, ACM SIGCOMM CCR 45(3), 2015, §3"},
    "akamaiPatents": {"text": "the patents on consistent hashing (e.g., [18]) formed an important component of the start-up company's initial portfolio of licensed intellectual property.",
                      "source": "Maggs & Sitaraman, SIGCOMM CCR 2015, §3"},
    "akamaiCluster": {"text": "Consistent hashing [17, 22] is used by the CDN to balance the load within a single cluster of servers.",
                      "source": "Maggs & Sitaraman, SIGCOMM CCR 2015, §3"},
    "akamaiDouble": {"text": "Simply remapping all of the objects in the lost bucket to another bucket is not ideal because then one bucket stores double the expected load.",
                     "source": "Maggs & Sitaraman, SIGCOMM CCR 2015, §3"},
    "dynamoRing": {"text": "the output range of a hash function is treated as a fixed circular space or \"ring\"",
                   "source": "DeCandia et al. (Amazon), Dynamo, SOSP 2007, §4.2"},
    "dynamoClockwise": {"text": "walking the ring clockwise to find the first node with a position larger than the item's position.",
                        "source": "DeCandia et al., Dynamo, SOSP 2007, §4.2"},
    "dynamoMd5": {"text": "It applies a MD5 hash on the key to generate a 128-bit identifier",
                  "source": "DeCandia et al., Dynamo, SOSP 2007, §4.1"},
    "dynamoUneven": {"text": "the random position assignment of each node on the ring leads to non-uniform data and load distribution.",
                     "source": "DeCandia et al., Dynamo, SOSP 2007, §4.2"},
    "dynamoHetero": {"text": "the basic algorithm is oblivious to the heterogeneity in the performance of nodes.",
                     "source": "DeCandia et al., Dynamo, SOSP 2007, §4.2"},
    "dynamoVnodes": {"text": "instead of mapping a node to a single point in the circle, each node gets assigned to multiple points in the ring.",
                     "source": "DeCandia et al., Dynamo, SOSP 2007, §4.2"},
    "dynamoDispersed": {"text": "the load handled by this node is evenly dispersed across the remaining available nodes.",
                        "source": "DeCandia et al., Dynamo, SOSP 2007, §4.2"},
    "dynamoCapacity": {"text": "The number of virtual nodes that a node is responsible can decided based on its capacity",
                       "source": "DeCandia et al., Dynamo, SOSP 2007, §4.2 (sic)"},
    "dynamoReplicas": {"text": "the coordinator replicates these keys at the N-1 clockwise successor nodes in the ring.",
                       "source": "DeCandia et al., Dynamo, SOSP 2007, §4.3"},
    "dynamoSkip": {"text": "the preference list for a key is constructed by skipping positions in the ring to ensure that the list contains only distinct physical nodes.",
                   "source": "DeCandia et al., Dynamo, SOSP 2007, §4.3"},
    "dynamoBootstrap": {"text": "the bootstrapping has taken almost a day to complete.",
                        "source": "DeCandia et al., Dynamo, SOSP 2007, §6.2 (Strategy 1)"},
    "dynamoEfficiency": {"text": "the ratio of average number of requests served by each node to the maximum number of requests served by the hottest node.",
                         "source": "DeCandia et al., Dynamo, SOSP 2007, §6.2 (load balancing efficiency)"},
    "cassandraCh": {"text": "Cassandra partitions data over storage nodes using a special form of hashing called consistent hashing.",
                    "source": "Apache Cassandra 5.0 docs, Architecture: Dynamo"},
    "cassandraNaive": {"text": "In this naive scheme, however, adding a single node might invalidate almost all of the mappings.",
                       "source": "Apache Cassandra 5.0 docs, Architecture: Dynamo"},
    "cassandraVnodes": {"text": "Virtual nodes solve the problem by assigning multiple tokens in the token ring to each physical node.",
                        "source": "Apache Cassandra 5.0 docs, Architecture: Dynamo"},
    "cassandra256": {"text": "to keep balance the default number of tokens per node had to be quite high, at 256.",
                     "source": "Apache Cassandra 5.0 docs, Architecture: Dynamo (about Cassandra 2.x)"},
    "cassandraNumTokens": {"text": "The more tokens, relative to other nodes, the larger the proportion of data that this node will store.",
                           "default": 16, "source": "Apache Cassandra 5.0 docs, cassandra.yaml: num_tokens (Default Value: 16)"},
    "nginxHash": {"text": "Note that adding or removing a server from the group may result in remapping most of the keys to different servers.",
                  "source": "nginx docs, ngx_http_upstream_module: hash"},
    "nginxKetama": {"text": "If the consistent parameter is specified, the ketama consistent hashing method will be used instead.",
                    "points": 160, "source": "nginx docs, ngx_http_upstream_module: hash (ketama_points 160)"},
    "redisSlots": {"text": "Redis Cluster does not use consistent hashing",
                   "source": "Redis docs, Scale with Redis Cluster"},
    "redisSlotKey": {"text": "every key is conceptually part of what we call a hash slot.",
                     "source": "Redis docs, Scale with Redis Cluster"},
    "redisCrc": {"text": "we simply take the CRC16 of the key modulo 16384.", "source": "Redis docs, Scale with Redis Cluster"},
    "redisSlotCount": {"text": "There are 16384 hash slots in Redis Cluster", "slots": 16384,
                       "source": "Redis docs, Scale with Redis Cluster"},
    "jumpLimit": {"text": "Its main limitation is that the buckets must be numbered sequentially",
                  "source": "Lamping & Veach (Google), A Fast, Minimal Memory, Consistent Hash Algorithm, arXiv:1406.2294, 2014"},
    "jumpNoStorage": {"text": "jump consistent hash requires no storage",
                      "source": "Lamping & Veach, arXiv:1406.2294, 2014, abstract"},
    "hrwWeight": {"text": "An object name and server address together are used to assign a random \"weight\" to each server.",
                  "source": "Thaler & Ravishankar, Using Name-Based Mappings to Increase Hit Rates, IEEE/ACM ToN 6(1), 1998, §IV-A"},
    "hrwHighest": {"text": "a request is sent to the active server with the highest weight.",
                   "source": "Thaler & Ravishankar, IEEE/ACM ToN 1998, §IV-A"},
}


def summary(d: dict) -> list[str]:
    s = ["HLD16 numbers (from runs/):", ""]
    c = d["callbacks"]["hld07"]
    s.append(f"HLD07 callback: {c['users']} users, 3 → 4 copies: hash moved {c['hashMoved']}, consistent {c['consistentMoved']}")
    k = d["keys"]
    s.append(f"keys: {k['count']:,} keys, nodes {k['nodes']}, +{k['new']} / -{k['dead']}; modMath {k['modMath']}; ideal {k['ideal']}")
    for event in ("add", "remove"):
        for name in ("mod", "ring1", "ring10", "ring100", "ring1000"):
            m = k["moves"][event][name]
            extra = (f"to new {m['toNew']:,}" if event == "add" else
                     f"dead keys {m['deadKeys']:,} went to {m['deadWentToPct']} %, busiest after {m['busiestAfterPct']} %")
            s.append(f"  {event} {name}: moved {m['moved']:,} ({m['pct']} %), between old nodes {m['movedBetweenOld']:,}; {extra}")
            s.append(f"      before % {m['beforePct']}  after % {m['afterPct']}")
    for row in k["spread"]:
        s.append(f"  spread {row['vnodes']} vnodes ({row['points']} points): busiest/fair {row['busiestOverFair']}, quietest/fair "
                 f"{row['quietestOverFair']}, cv median {row['cvPctMedian']} %, efficiency {row['efficiencyMedian']}; seed0 {row['seed0']}")
    for name, sm in k["seedMoves"].items():
        s.append(f"  seeds {name}: add taken % {sm['addTakenPct']}, remove left % {sm['removeLeftPct']}, biggest receiver % "
                 f"{sm['biggestReceiverPct']}, busiest after remove / fair {sm['busiestAfterRemoveOverFair']}")
    w = k["weights"]
    s.append(f"  weights: points {w['points']}, shares % {w['sharesPct']} (ideal big {w['idealBigPct']}), over seeds {w['bigOverSeedsPct']}")
    rp = k["replicas"]
    s.append(f"  replicas: holds % {rp['holdsPct']} (ideal {rp['idealHoldsPct']}), naive duplicates {rp['naiveDuplicateKeys']:,} "
             f"({rp['naiveDuplicatePct']} %), points skipped {rp['pointsSkipped']:,}")
    for e in rp["examples"][:4]:
        s.append(f"      {e['key']}: {e['preference']} (next points {e['nextPoints']})")
    s.append(f"  lookups µs: { {n: v['usBest'] for n, v in k['lookups'].items()} }")
    cap = d["capacity"]
    s.append(f"capacity: Postgres flat out {cap['perSecond']} day views / s (every {cap['every']}), {cap['bytes']:,} B of answers")
    L = d["live"]
    s.append(f"live: {L['rate']}/s over {L['answers']} answers, {L['before']} s + {L['after']} s, {L['rounds']} rounds")
    for event in ("add", "remove"):
        for routing in ("mod", "ring"):
            x = L[event][routing]
            s.append(f"  {event} {routing} (round {x['round']}, fastest by p99): steady {x['steady']}")
            s.append(f"      after10 {x['after10']}")
            s.append(f"      after30 {x['after30']}")
            s.append(f"      afterAll {x['afterAll']}")
            s.append(f"      low {x['low']}, recovered at {x['recoveredAt']} s; dbsize before {x['dbsizeBefore']} after {x['dbsizeAfter']}; "
                     f"pg calls {x['db']}; events {x['events'][:4]}")
            for e in x["every"]:
                s.append(f"      round {e}")
    x = L["replicas"]
    s.append(f"  replicas r3 (round {x['round']}): after30 {x['after30']}")
    s.append(f"      afterAll {x['afterAll']}; low {x['low']}; dbsize before {x['dbsizeBefore']}; placement {x['placement']}; held {x['held']}")
    for e in x["every"]:
        s.append(f"      round {e}")
    s.append(f"computed: {L['computed']}")
    return s


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")   # a Windows console isn't UTF-8 by default
    environment = text(RUNS / "environment.txt").rstrip("\n").split("\n")
    data = {
        "environment": environment,
        "callbacks": callbacks(),
        "keys": keys(),
        "capacity": capacity(),
        "live": live(),
        "code": {**code_of(HERE / "app" / "ring.py", "h", "ModN.node_for", "Ring.__init__", "Ring.node_for",
                           "Ring.nodes_for"),
                 **code_of(HERE / "app" / "service.py", "day_view", "watch", "reroute", "KEYS")},
        "quotes": QUOTES,
    }
    s = summary(data)
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld16-consistent-hashing/code/make_hld16_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD16 = {json.dumps(js_safe(data), indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
