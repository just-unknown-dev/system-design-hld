"""HLD16: how many keys move when the cache tier changes, and how evenly a ring spreads them. Exact counts on a
million keys, with the same routing code the service runs (app/ring.py).

    python keys.py --out /runs/keys        (the driver container: Python 3.14, standard library only; about a minute)

What it measures, for 4 cache nodes (cache-1 … cache-4):
  moves      add cache-5, or lose cache-3: every key looked up before and after with ring.py's node_for (hash % N,
             the ring with 1 point per node, and with 10, 100, 1,000 virtual nodes); how many changed node, and from
             which node to which
  spread     each node's share of the million keys for 1 … 1,000 virtual nodes, on 100 different rings each
             (seed 0 = the real node names; seeds 1–99 salt the names, which moves every point)
  seeds      the same 100 rings: the share a new node takes, the share a dead node leaves, and who gets it
  weights    cache-5 twice as big: twice the virtual nodes
  replicas   3 copies of every key on the next 3 distinct nodes clockwise (5 nodes, 100 virtual nodes each)
  lookups    how long one lookup takes (timeit, 5 rounds, interleaved; the fastest round is kept)
  examples   real positions on the ring and sample keys, for the pictures
"""
import argparse
import bisect
import json
import statistics
import sys
import time
import timeit
from collections import Counter
from pathlib import Path

sys.path.insert(0, "/app")
from ring import SPACE, ModN, Ring, h  # noqa: E402  (app/ring.py, mounted at /app)

KEYS = 1_000_000
NODES = ["cache-1", "cache-2", "cache-3", "cache-4"]
NEW, DEAD = "cache-5", "cache-3"
TRACKED = [1, 10, 100, 1000]                                             # the settings the video shows key by key
SWEEP = [1, 2, 4, 8, 10, 16, 32, 64, 100, 128, 160, 256, 512, 1000]     # virtual nodes per node, for the spread
SEEDS = 100
REPLICAS = 3


def key(i: int) -> str:
    return f"booking:{i}"


def salt(seed: int) -> str:
    return "" if seed == 0 else f"@{seed}"


def routers(nodes: list[str]) -> dict:
    return {"mod": ModN(nodes), **{f"ring-{v}": Ring(nodes, v) for v in TRACKED}}


def owners(r, keys: list[str]) -> list[str]:
    return [r.node_for(k) for k in keys]


def moves(keys: list[str]) -> dict:
    """Every key looked up before and after the change, with the service's own node_for."""
    before = {name: owners(r, keys) for name, r in routers(NODES).items()}
    out = {}
    for event, after_nodes in (("add", NODES + [NEW]), ("remove", [n for n in NODES if n != DEAD])):
        out[event] = {"nodesBefore": NODES, "nodesAfter": after_nodes}
        for name, r in routers(after_nodes).items():
            after = owners(r, keys)
            pairs = Counter(zip(before[name], after))
            moved = sum(n for (a, b), n in pairs.items() if a != b)
            out[event][name] = {
                "moved": moved,
                # keys that moved although nothing forced them: between two nodes that were there before and after
                "movedBetweenOld": sum(n for (a, b), n in pairs.items() if a != b and a in after_nodes and b in NODES),
                "matrix": {f"{a}>{b}": n for (a, b), n in sorted(pairs.items())},
                "before": dict(sorted(Counter(before[name]).items())),
                "after": dict(sorted(Counter(after).items())),
            }
            print(f"  {event} {name}: moved {moved:,}", flush=True)
    return out


def arc_counts(r: Ring, khs: list[int]) -> list[int]:
    """Keys per point, from the sorted key hashes: point j owns the keys in (point j−1, point j]; point 0 also owns
    everything after the last point (the wrap). The same answer as node_for, key by key (checked below)."""
    pts, n = r.points, len(khs)
    ends = [bisect.bisect_left(khs, p) for p in pts]          # keys before each point (a key equal to a point is its)
    counts = [ends[0] + (n - ends[-1])] + [ends[j] - ends[j - 1] for j in range(1, len(pts))]
    return counts


def shares(r: Ring, khs: list[int]) -> dict[str, int]:
    c: Counter[str] = Counter()
    for owner, n in zip(r.owners, arc_counts(r, khs)):
        c[owner] += n
    return {node: c[node] for node in r.nodes}


def spread(khs: list[int], check: dict) -> dict:
    """Each node's share of the keys, for every virtual-node count, on SEEDS different rings."""
    out = {}
    for v in SWEEP:
        rows = []
        for seed in range(SEEDS):
            s = shares(Ring(NODES, v, salt=salt(seed)), khs)
            vals = list(s.values())
            fair = KEYS / len(NODES)
            rows.append({"seed": seed, "shares": s, "maxOverFair": max(vals) / fair, "minOverFair": min(vals) / fair,
                         "cvPct": 100 * statistics.pstdev(vals) / fair})
            if seed == 0 and f"ring-{v}" in check:
                assert s == check[f"ring-{v}"], f"arc counts disagree with node_for at {v} virtual nodes"
        out[str(v)] = rows
        print(f"  spread {v}: busiest/fair median {statistics.median(r['maxOverFair'] for r in rows):.3f}", flush=True)
    return out


def seeds(khs: list[int]) -> dict:
    """On the same SEEDS rings: the share cache-5 takes when it joins (every key it now owns moved to it, and only
    those: checked key by key on seed 0), and where cache-3's keys go when it dies."""
    out = {}
    for v in TRACKED:
        rows = []
        for seed in range(SEEDS):
            r5 = Ring(NODES + [NEW], v, salt=salt(seed))
            r4 = Ring(NODES, v, salt=salt(seed))
            counts = arc_counts(r4, khs)
            got: Counter[str] = Counter()          # cache-3's keys, by the next point clockwise that isn't cache-3's
            P = len(r4.points)
            for j, (owner, n) in enumerate(zip(r4.owners, counts)):
                if owner == DEAD:
                    k = j
                    while r4.owners[k % P] == DEAD:
                        k += 1
                    got[r4.owners[k % P]] += n
            dead = sum(got.values())
            after = shares(r4, khs)
            for node, n in got.items():
                after[node] += n
            del after[DEAD]
            rows.append({"seed": seed, "addTaken": shares(r5, khs)[NEW], "removeLeft": dead,
                         "biggestReceiverPct": 100 * max(got.values()) / dead,
                         "received": dict(sorted(got.items())),
                         "busiestAfterRemoveOverFair": max(after.values()) / (KEYS / 3)})
        out[str(v)] = rows
    return out


def weights(keys: list[str], khs: list[int]) -> dict:
    """cache-5 is twice the size of the others: give it twice the virtual nodes (100 each, 200 for cache-5)."""
    nodes = NODES + [NEW]
    r = Ring(nodes, 100, weights={NEW: 2})
    measured = dict(sorted(Counter(owners(r, keys)).items()))
    over_seeds = [shares(Ring(nodes, 100, weights={NEW: 2}, salt=salt(s)), khs)[NEW] for s in range(SEEDS)]
    return {"vnodes": 100, "weight": {NEW: 2}, "points": {n: r.owners.count(n) for n in nodes}, "shares": measured,
            "bigShareOverSeeds": over_seeds}


def replicas(keys: list[str]) -> dict:
    """3 copies of every key on 5 nodes (100 virtual nodes each): the next 3 distinct nodes clockwise."""
    nodes = NODES + [NEW]
    r = Ring(nodes, 100)
    P = len(r.points)
    holds: Counter[str] = Counter()
    lists: Counter[tuple] = Counter()
    naive_dupes = skipped = 0
    examples = []
    for i, k in enumerate(keys):
        pref = r.nodes_for(k, REPLICAS)
        assert len(set(pref)) == REPLICAS
        holds.update(pref)
        lists[tuple(pref)] += 1
        j = bisect.bisect_left(r.points, h(k))
        naive = [r.owners[(j + d) % P] for d in range(REPLICAS)]   # the next 3 points, no skipping
        if len(set(naive)) < REPLICAS:
            naive_dupes += 1
        steps = 0                                               # points walked to find 3 distinct nodes
        seen: list[str] = []
        while len(seen) < REPLICAS:
            o = r.owners[(j + steps) % P]
            if o not in seen:
                seen.append(o)
            steps += 1
        skipped += steps - REPLICAS
        if i < 12:
            examples.append({"key": k, "position": h(k) / SPACE, "preference": pref, "nextPoints": naive})
    return {"nodes": nodes, "vnodes": 100, "replicas": REPLICAS, "keys": KEYS, "holds": dict(sorted(holds.items())),
            "naiveDuplicateKeys": naive_dupes, "pointsSkipped": skipped, "distinctLists": len(lists),
            "examples": examples}


def lookups(keys: list[str]) -> dict:
    """How long one lookup takes: 20,000 lookups per round, 5 rounds, interleaved; the fastest round is kept."""
    sample = keys[:20_000]
    rs = {"hash": None, "mod": ModN(NODES), **{f"ring-{v}": Ring(NODES, v) for v in (1, 100, 1000)}}
    rounds: dict[str, list[float]] = {name: [] for name in rs}
    for _ in range(5):
        for name, r in rs.items():
            fn = (lambda: [h(k) for k in sample]) if r is None else (lambda r=r: [r.node_for(k) for k in sample])
            rounds[name].append(timeit.timeit(fn, number=1) / len(sample) * 1e6)
    return {name: {"usBest": round(min(v), 3), "usRounds": [round(x, 3) for x in v]} for name, v in rounds.items()}


def examples(keys: list[str]) -> dict:
    """Real positions (fractions of the circle) for the pictures."""
    pts = lambda r: [{"at": p / SPACE, "node": n} for p, n in zip(r.points, r.owners)]
    out = {"points": {}, "keys": [], "modTable": []}
    for v in (1, 10, 100):
        out["points"][f"{v}-4"] = pts(Ring(NODES, v))
        out["points"][f"{v}-5"] = pts(Ring(NODES + [NEW], v))
    rr = {name: r for name, r in [*routers(NODES).items()]}
    rr5 = routers(NODES + [NEW])
    rr3 = routers([n for n in NODES if n != DEAD])
    for k in keys[:48]:
        out["keys"].append({"key": k, "at": h(k) / SPACE,
                            **{f"{name}-4": r.node_for(k) for name, r in rr.items()},
                            **{f"{name}-5": r.node_for(k) for name, r in rr5.items()},
                            **{f"{name}-3": r.node_for(k) for name, r in rr3.items()}})
    for k in keys[:20]:
        x = h(k)
        out["modTable"].append({"key": k, "mod4": x % 4, "mod5": x % 5, "mod20": x % 20,
                                "before": NODES[x % 4], "after": (NODES + [NEW])[x % 5]})
    return out


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--out", default="/runs/keys")
    out = Path(a.parse_args().out)
    out.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    keys = [key(i) for i in range(1, KEYS + 1)]
    khs = sorted(h(k) for k in keys)
    print("moves", flush=True)
    mv = moves(keys)
    check = {name.replace("ring-", "ring-"): mv["add"][name]["before"] for name in mv["add"] if name.startswith("ring-")}
    print("spread", flush=True)
    result = {
        "keys": KEYS, "nodes": NODES, "new": NEW, "dead": DEAD, "seeds": SEEDS, "sweep": SWEEP,
        "python": sys.version.split()[0],
        "moves": mv,
        "spread": spread(khs, check),
        "seedMoves": seeds(khs),
        "weights": weights(keys, khs),
        "replicas": replicas(keys),
        "lookups": lookups(keys),
        "examples": examples(keys),
    }
    result["seconds"] = round(time.time() - t0, 1)
    (out / "keys.json").write_text(json.dumps(result) + "\n", encoding="utf-8")
    print(f"done in {result['seconds']} s", flush=True)
