"""Turns HLD15's saved runs into the video's data file, so no scene retypes a number.

    python make_hld15_data.py
writes remotion/src/episodes/hld15/hld15Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only (it also imports our
own router.py and traffic.py, which are standard library only, for the computed values).
"""
import ast
import hashlib
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld15" / "hld15Data.ts"
sys.path[:0] = [str(HERE), str(HERE / "app"), str(HERE / "load")]
from run_experiments import (CEILING, CEILING_SECONDS, CEILING_USERS, DOUBLE, DOUBLE_PAIRS,  # noqa: E402
                             DOUBLE_SEEDS, ROUNDS, SCATTER, SCATTER_RATE, SCATTER_SECONDS, SKEW, SKEW_RATE,
                             SKEW_SECONDS)
import router  # noqa: E402
import traffic  # noqa: E402

EXAMPLE_CUSTOMER = 42      # the request we follow through the router on screen


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


# ------------------------------------------------------------------ the setup and the environment
def environment() -> dict:
    lines = text(RUNS / "env" / "environment.txt").splitlines()
    pick = lambda prefix: next((l for l in lines if l.startswith(prefix)), "")
    return {"docker": pick("Docker engine"), "vm": pick("Docker VM:"), "hostCpu": pick("Host CPU:")[10:].strip(),
            "python": pick("Python"), "postgres": pick("postgres (PostgreSQL)"),
            "psycopg": next((l for l in lines if l.lower().startswith("psycopg==")), ""),
            "shards": pick("shards:"), "app": pick("app:"), "postgresSettings": pick("shared_buffers"),
            "cpuTopology": pick("Docker VM CPU topology:")}


def partitions() -> dict:
    """Postgres's own partitioning inside one server (psql's echo of db/partitions.sql)."""
    out = text(RUNS / "env" / "partitions.txt")
    rows = [(m.group(1), int(m.group(2))) for m in re.finditer(r"^\s*(bookings_parted_\d)\s*\|\s*(\d+)\s*$", out, re.M)]
    plans = [[l.rstrip() for l in p.splitlines()]
             for p in re.findall(r"QUERY PLAN\s*\n-+\n(.*?)\n\(\d+ rows?\)", out, re.S)]
    scanned = lambda plan: sorted(set(re.findall(r"on (bookings_parted_\d)\b", "\n".join(plan))))
    return {"rows": [{"partition": p, "bookings": n} for p, n in rows], "total": sum(n for _, n in rows),
            "plans": {"withCustomer": plans[0], "withoutCustomer": plans[1]},
            "scannedWithCustomer": len(scanned(plans[0])), "scannedWithoutCustomer": len(scanned(plans[1])),
            "partitionsWithCustomer": scanned(plans[0])}


def setup() -> dict:
    mix = {"book": 50, "room": 40, "week": 10}
    return {"shards": router.SHARDS, "customers": traffic.CUSTOMERS, "zipfS": traffic.ZIPF_S,
            "bigCustomer": router.BIG, "bigSharePct": round(100 * traffic.BIG_SHARE), "bigRooms": traffic.BIG_ROOMS,
            "historyRows": 200_000, "today": str(traffic.TODAY), "newDays": traffic.NEW_DAYS,
            "rangeStarts": [str(d) for d in router.STARTS], "mixPct": mix, "rounds": ROUNDS,
            "shardCpus": 1, "shardMemoryMb": 768}


# ------------------------------------------------------------------ computed from our router and traffic shape
def computed() -> dict:
    base, skew = traffic.shares("base"), traffic.shares("skew")
    per_shard = lambda sh, place: [round(100 * sum(s for c, s in enumerate(sh, 1) if place(c) == i), 2)
                                   for i in range(router.SHARDS)]
    directory = router.Router("directory").directory
    key = f"customer-{EXAMPLE_CUSTOMER}"
    h = router.stable_hash(key)
    return {
        "topSharesPct": {"base": [round(100 * x, 2) for x in base[:5]], "skew": [round(100 * x, 2) for x in skew[:5]]},
        "customersPerShard": [sum(1 for c in range(1, traffic.CUSTOMERS + 1) if router.by_hash(c) == i)
                              for i in range(router.SHARDS)],
        "trafficPctPerShard": {"baseHash": per_shard(base, router.by_hash), "skewHash": per_shard(skew, router.by_hash),
                               "skewDirectory": per_shard(skew, directory.get)},
        "bigCustomerShard": router.by_hash(router.BIG) + 1,
        "customersMovedByDirectory": sum(1 for c, s in directory.items() if s != router.by_hash(c)),
        "example": {"customer": EXAMPLE_CUSTOMER, "key": key, "md5": hashlib.md5(key.encode()).hexdigest(),
                    "hash": str(h), "mod4": h % 4, "shard": h % 4 + 1, "mod5": h % 5, "shardOf5": h % 5 + 1},
        "bigCustomerNeighbors": sum(1 for c in range(1, traffic.CUSTOMERS + 1)
                                    if c != router.BIG and router.by_hash(c) == router.by_hash(router.BIG)),
        "idealMovedPct": round(100 / (router.SHARDS + 1)),   # adding a 5th shard, the least that must move: a fifth
    }


# ------------------------------------------------------------------ measured runs
def shard_view(x: dict) -> dict:
    lat = x["latency"]
    return {"shard": x["shard"], "sharePct": x["sharePct"], "queries": x["queries"],
            "queriesPerSecond": x["queriesPerSecond"], "writesPerSecond": x["writesPerSecond"], "cpuPct": x["cpuPct"],
            "medMs": lat.get("medMs"), "p99Ms": lat.get("p99Ms"), "maxMs": lat.get("maxMs"),
            "byKind": x["byKind"], "cpuPerSecond": x["cpuPerSecond"]}


def run_view(d: dict, rnd: int) -> dict:
    v = {"round": rnd, "requests": d["requests"], "perSecond": d["perSecond"], "errors": d["errors"],
         "writes": d["writes"], "writesPerSecond": d["writesPerSecond"], "conflicts": d["conflicts"],
         "medMs": d["latency"].get("medMs"), "p99Ms": d["latency"].get("p99Ms"), "maxMs": d["latency"].get("maxMs"),
         "byKind": {k: {"medMs": v.get("medMs"), "p99Ms": v.get("p99Ms"), "n": v["n"]} for k, v in d["byKind"].items()},
         "big": {"sharePct": d["byCustomer"]["big"]["sharePct"], "medMs": d["byCustomer"]["big"].get("medMs"),
                 "p99Ms": d["byCustomer"]["big"].get("p99Ms")},
         "others": {"medMs": d["byCustomer"]["others"].get("medMs"), "p99Ms": d["byCustomer"]["others"].get("p99Ms")},
         "byKindCustomer": {k: {who: {"medMs": w.get("medMs"), "p99Ms": w.get("p99Ms"), "n": w["n"]} for who, w in v.items()}
                            for k, v in d.get("byKindCustomer", {}).items()},
         "shards": [shard_view(x) for x in d["shards"]], "driverLagP99Ms": (d["driverLagMs"] or {}).get("p99Ms"),
         "drainS": d["drainS"]}
    hot = max(v["shards"], key=lambda s: s["sharePct"])
    v["hotShard"] = hot["shard"]
    v["cpuTotalPct"] = round(sum(s["cpuPct"] for s in v["shards"]), 1)
    cool = [s for s in v["shards"] if s is not hot]
    v["coolCpuPct"] = round(sum(s["cpuPct"] for s in cool) / len(cool), 1)   # the other three shards, on average
    v["coolP99Ms"] = max(s["p99Ms"] or 0 for s in cool)                        # the worst of the other three
    if "gather" in d:
        g = d["gather"]
        v["gather"] = {"requests": g["requests"], "medMs": g["latency"].get("medMs"), "p99Ms": g["latency"].get("p99Ms"),
                       "oneShardMedMs": g["sameKindOneShard"].get("medMs"), "oneShardP99Ms": g["sameKindOneShard"].get("p99Ms"),
                       "slowestShard": g["slowestShard"], "spreadMedMs": g["spreadMs"].get("medMs"),
                       "spreadP99Ms": g["spreadMs"].get("p99Ms"), "examples": g["examples"]}
    return v


def every_round(folder: str, name: str) -> list[dict]:
    return [run_view(load(f"{folder}/round-{n}/{name}.json"), n) for n in range(1, ROUNDS + 1)]


def brief(v: dict) -> dict:
    hot = next(s for s in v["shards"] if s["shard"] == v["hotShard"])
    return {"round": v["round"], "p99Ms": v["p99Ms"], "medMs": v["medMs"], "perSecond": v["perSecond"],
            "writesPerSecond": v["writesPerSecond"], "hotShard": v["hotShard"], "hotCpuPct": hot["cpuPct"],
            "hotP99Ms": hot["p99Ms"], "cpuPct": [s["cpuPct"] for s in v["shards"]]}


def fastest(folder: str, name: str) -> dict:
    """The round with the lowest p99 (a pause on the laptop only ever adds delay), every round in `every`."""
    rounds = every_round(folder, name)
    best = min(rounds, key=lambda v: v["p99Ms"])
    return {**best, "every": [brief(v) for v in rounds]}


def most(folder: str, name: str) -> dict:
    """The round with the most bookings a second (a pause only ever takes some away), every round in `every`."""
    rounds = every_round(folder, name)
    best = max(rounds, key=lambda v: v["writesPerSecond"])
    return {**best, "every": [brief(v) for v in rounds]}


def ceiling() -> dict:
    out = {"users": CEILING_USERS, "seconds": CEILING_SECONDS, "rounds": ROUNDS}
    for s in CEILING:
        v = most("ceiling", s)
        cpu_s = sum(x["cpuPct"] for x in v["shards"]) / 100 * CEILING_SECONDS
        v["cpuUsPerWrite"] = round(1e6 * cpu_s / v["writes"], 1)
        v["writeSharePct"] = [round(100 * x["writesPerSecond"] / max(1e-9, v["writesPerSecond"]), 1) for x in v["shards"]]
        out[s] = v
    one = out["one"]["writesPerSecond"]
    out["computed"] = {"hashTimesOne": round(out["hash"]["writesPerSecond"] / one, 2),
                       "rangeTimesOne": round(out["range"]["writesPerSecond"] / one, 2),
                       "cpuPerWriteHashOverOne": round(out["hash"]["cpuUsPerWrite"] / out["one"]["cpuUsPerWrite"], 2)}
    return out


def seeds() -> dict:
    return {p.stem: load(f"seed/{p.name}")["rows"] for p in sorted((RUNS / "seed").glob("*.json"))}


def skew() -> dict:
    out = {"rate": SKEW_RATE, "seconds": SKEW_SECONDS, "rounds": ROUNDS}
    for name in SKEW:
        out[re.sub(r"-(\w)", lambda m: m.group(1).upper(), name)] = fastest("skew", name)
    d, s = out["skewDirectory"], out["skewSplit"]
    # fix 2's price: the shards' CPU added up, against fix 1 (the big customer's week asks all four shards)
    out["computed"] = {"splitCpuOverDirectory": round(s["cpuTotalPct"] / d["cpuTotalPct"], 2)}
    return out


def scatter() -> dict:
    out = {"rate": SCATTER_RATE, "seconds": SCATTER_SECONDS, "rounds": ROUNDS}
    for name in SCATTER:
        out[name] = fastest("scatter", name)
    h, b = out["hash"], out["booking"]
    out["computed"] = {
        "queriesPerRequest": {k: round(sum(s["queries"] for s in out[k]["shards"]) / out[k]["requests"], 2) for k in SCATTER},
        "cpuTimes": round(b["cpuTotalPct"] / h["cpuTotalPct"], 2),
        # the same requests both times: a booking the hash run refused (its room was taken) but the booking-ID run
        # saved landed on another shard than the booking it overlaps: a double booking under the normal load
        "overlapsSaved": h["conflicts"] - b["conflicts"]}
    return out


def double() -> dict:
    out = {"pairs": DOUBLE_PAIRS, "seeds": list(DOUBLE_SEEDS)}
    for s in DOUBLE:
        runs = [load(f"double/{s}-seed-{n}.json") for n in DOUBLE_SEEDS]
        keys = ("pairs", "sameShard", "differentShards", "rejected", "doubleBooked")
        out[s] = {**{k: sum(r[k] for r in runs) for k in keys},
                  "every": [{k: r[k] for k in ("seed", *keys)} for r in runs],
                  "example": next((p for r in runs for p in r["examples"]
                                   if (p["bookings"][0]["shard"] != p["bookings"][1]["shard"]) == (s == "booking")), None)}
    return out


def reshard() -> dict:
    out = {}
    for t in ("base", "skew"):
        d = load(f"reshard/{t}.json")
        out[t] = {k: d[k] for k in ("from", "to", "customers", "rows", "misplaced", "movedCustomers", "movedRows",
                                    "movedCustomersPct", "movedRowsPct", "flows", "rowsPerNewShard")}
        out[t]["stayedRows"] = d["rows"] - d["movedRows"]
    return out


# ------------------------------------------------------------------ real code, by name
def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / constants (and methods of classes), by name, for the code cards."""
    src = text(path)
    lines = src.split("\n")
    out = {}

    def visit(body, prefix=""):
        for node in body:
            name = getattr(node, "name", None) or (node.targets[0].id if isinstance(node, ast.Assign)
                                                   and isinstance(node.targets[0], ast.Name) else None)
            if name and prefix + name in names:
                out[prefix + name] = lines[node.lineno - 1:node.end_lineno]
            if isinstance(node, ast.ClassDef):
                visit(node.body, node.name + ".")
    visit(ast.parse(src).body)
    missing = set(names) - set(out)
    assert not missing, f"not found in {path.name}: {missing}"
    return out


def code() -> dict:
    return {
        **functions(HERE / "app" / "router.py", "stable_hash", "by_hash", "STARTS", "by_range", "by_booking", "by_room",
                    "isolating_directory", "Router.for_booking", "Router.for_room_day", "Router.for_week"),
        **functions(HERE / "load" / "driver.py", "SQL"),
        "shardSql": [l for l in text(HERE / "db" / "shard.sql").split("\n")
                     if l.strip() and not l.startswith("-- HLD15") and not l.startswith("-- (app")],
    }


FIELDS = """
The fields (times in ms, rates a second; on one laptop, see `environment`; "fastest round by p99" = of the ROUNDS
interleaved rounds, the one with the lowest p99, since a pause on the laptop only ever adds delay; every round is in
`every`; shard numbers are 1-4 as on screen):
environment          the laptop, Docker, Python, Postgres, psycopg; the shards' and the app's cpusets (runs/env/environment.txt)
setup                shards, customers (1,000 companies), zipfS (the traffic shape), bigCustomer / bigSharePct /
                     bigRooms (the change request: customer 1 at 40 % of traffic, 2,000 rooms), historyRows (bookings
                     loaded before every run), today / newDays (new bookings are for the next 14 days), rangeStarts
                     (range partitioning: each shard's first day), mixPct (the requests: book / room / week), rounds
partitions           Postgres's own partitioning inside one server (db/partitions.sql on all 200,000 bookings):
                     rows[] {partition, bookings}, plans.withCustomer / withoutCustomer (EXPLAIN's lines: a query that
                     names the customer reads 1 partition, one that doesn't reads all 4), scannedWith(out)Customer
computed             from our router and traffic shape (tag: computed): topSharesPct.base / skew (the 5 biggest
                     customers' share of traffic), customersPerShard (hash % 4), trafficPctPerShard.baseHash /
                     skewHash / skewDirectory, bigCustomerShard, bigCustomerNeighbors (the other customers hash % 4 put on
                     its shard), customersMovedByDirectory, example (the request we follow: key, md5 (hex), hash (its
                     first 8 bytes as a number, a string: too big for a JS number), mod4, shard, mod5, shardOf5), idealMovedPct (the least that must move, 4 → 5)
seedRows             rows each shard got when the 200,000 bookings were loaded, per strategy-traffic (seed.py)
ceiling              why shard: closed load, bookings only, `users` users for `seconds` s, 3 rounds: one (one server),
                     range (four shards, by the booking's date), hash (four, by customer); each the round with the
                     most bookings a second: writesPerSecond, p99Ms, shards[] {shard, sharePct, writesPerSecond,
                     cpuPct, p99Ms, …}, writeSharePct[], cpuUsPerWrite (CPU time per booking, all shards), every[];
                     computed.hashTimesOne, rangeTimesOne, cpuPerWriteHashOverOne (tag: computed)
skew                 the hot customer: the usual mix at `rate` a second (open load) for `seconds` s; baseHash (before
                     the change request), skewHash (customer 1 at 40 %), skewDirectory (fix 1: a directory gives it a
                     shard of its own), skewSplit (fix 2: it is split by room over all four); each the fastest round by
                     p99: requests, perSecond, medMs, p99Ms, maxMs, byKind.{book,room,week}, big / others {medMs, p99Ms},
                     byKindCustomer.week.big / others (the company's week: one shard, or all four when split),
                     shards[] {shard, sharePct (of all queries), queriesPerSecond, cpuPct, medMs, p99Ms (from each
                     request's arrival), cpuPerSecond[]}, hotShard (the one with the biggest share), coolCpuPct (the
                     other three's CPU, mean), coolP99Ms (the other three's worst p99), cpuTotalPct, gather (requests that asked several
                     shards), driverLagP99Ms, every[] {round, p99Ms, hotShard, hotCpuPct, hotP99Ms, cpuPct[]};
                     computed.splitCpuOverDirectory (fix 2's CPU, all shards added up, over fix 1's; tag: computed)
scatter              the shard key decides what stays together, at `rate` a second: hash (by customer) vs booking (by
                     the booking's own ID: every read asks all four shards); the same fields; booking.gather {requests,
                     medMs, p99Ms, oneShardMedMs / oneShardP99Ms (the same kinds of reads that asked one shard: none
                     here), slowestShard[] (how often each shard was the last to answer: mostly the last one asked, since the
                     driver sends the four queries one after another), spreadMedMs / spreadP99Ms
                     (first to last answer), examples.median / p99 {ms, kind, shards[] {shard, ms}}};
                     computed.queriesPerRequest, cpuTimes (booking's CPU ÷ hash's, all shards), overlapsSaved (bookings
                     the hash run refused as overlapping but the booking-ID run saved: double bookings under load)
double               HLD01's rule across shards: `pairs` pairs of overlapping bookings of one room per seed, 3 seeds:
                     hash / booking: pairs, sameShard, differentShards, rejected (the shard said no), doubleBooked
                     (both saved), every[], example (one pair: customer, room, day, bookings[] {id, shard, result})
reshard              a fifth shard under hash % N, counted on the real rows (nothing moved): base / skew: customers,
                     rows, misplaced (0: every row was where hash % 4 says), movedCustomers / movedRows (+Pct),
                     stayedRows, flows[old][new] (rows), rowsPerNewShard[]
code                 the real lines by name (router.py: stable_hash, by_hash, STARTS, by_range, by_booking, by_room,
                     isolating_directory, Router.for_booking / for_room_day / for_week; driver.py: SQL; shardSql)
quotes               verbatim, with sources (see ../sources.md)
"""

QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "pgPartitioning": {"text": "Partitioning refers to splitting what is logically one large table into smaller physical pieces.",
                       "source": "PostgreSQL 16 documentation, §5.11 Table Partitioning"},
    "pgPruning": {"text": "Partition pruning is a query optimization technique that improves performance for declaratively partitioned tables.",
                  "source": "PostgreSQL 16 documentation, §5.11.4 Partition Pruning"},
    "pgExclusion": {"text": "There is no way to create an exclusion constraint spanning the whole partitioned table.",
                    "source": "PostgreSQL 16 documentation, §5.11.2.3 Limitations"},
    "dewittSkew": {"text": "The problem with range partitioning is that it risks data skew, where all the data is place in one partition",
                   "source": "D. DeWitt, J. Gray, Parallel Database Systems, CACM 1992"},
    "dewittSlowest": {"text": "The service time of a job is the service time of the slowest step of the job.",
                      "source": "D. DeWitt, J. Gray, Parallel Database Systems, CACM 1992"},
    "figmaHotspots": {"text": "This would have resulted in significant hotspots where a single shard contained the majority of our data.",
                      "source": "Figma Engineering, How Figma's databases team lived to tell the scale, 2024"},
    "figmaHash": {"text": "Instead, we decided to use the hash of the sharding key for routing.",
                  "source": "Figma Engineering, 2024"},
    "figmaScatter": {"text": "each scatter-gather contributes the same amount of load as it would if the database was unsharded.",
                     "source": "Figma Engineering, 2024"},
    "notionWorkspace": {"text": "Since Notion is a team-based product, our next decision was to partition data by workspace ID.",
                        "source": "Notion, Herding elephants, 2021"},
    "notionLogical": {"text": "we settled on an architecture consisting of 480 logical shards evenly distributed across 32 physical databases.",
                      "source": "Notion, Herding elephants, 2021"},
    "notionEnterprise": {"text": "A single large enterprise customer, for instance, generates more load than many average personal workspaces combined.",
                         "source": "Notion, Herding elephants, 2021"},
    "notionReshard": {"text": "we simply divided the existing logical schema partitions across more machines.",
                      "source": "Notion, The Great Re-shard, 2023"},
    "slackHotspots": {"text": "We found that we were hitting some major hotspots, while also massively underutilizing the majority of our database fleet.",
                      "source": "Slack Engineering, Scaling Datastores at Slack with Vitess, 2020"},
    "dynamoSuffix": {"text": "add a random number to the end of the partition key values",
                     "source": "Amazon DynamoDB Developer Guide, write sharding"},
    "dynamoMerge": {"text": "to read all the items for a given day, you would have to query the items for all the suffixes and then merge the results.",
                    "source": "Amazon DynamoDB Developer Guide, write sharding"},
}


if __name__ == "__main__":
    data = {"environment": environment(), "setup": setup(), "partitions": partitions(), "computed": computed(),
            "seedRows": seeds(), "ceiling": ceiling(), "skew": skew(), "scatter": scatter(), "double": double(),
            "reshard": reshard(), "code": code(), "quotes": QUOTES}

    s = [f"HLD15 data, from {RUNS} (times in ms)", ""]
    e = data["environment"]
    s += [f"{k}: {v}" for k, v in e.items() if k != "cpuTopology"] + [""]
    p = data["partitions"]
    s.append(f"partitions (one server): {p['rows']}; a query naming the customer scans {p['scannedWithCustomer']} partition(s), "
             f"without it {p['scannedWithoutCustomer']}")
    c = data["computed"]
    s.append(f"computed: top shares {c['topSharesPct']}; customers per shard {c['customersPerShard']}; traffic per shard "
             f"{c['trafficPctPerShard']}; big customer on shard {c['bigCustomerShard']}; the directory moves "
             f"{c['customersMovedByDirectory']} customers; example {c['example']}; ideal moved {c['idealMovedPct']} %")
    s.append(f"seed rows: {data['seedRows']}")
    s.append("")
    ce = data["ceiling"]
    for k in CEILING:
        v = ce[k]
        s.append(f"ceiling {k} (round {v['round']}, most writes): {v['writesPerSecond']} bookings/s, p99 {v['p99Ms']} ms, "
                 f"CPU per booking {v['cpuUsPerWrite']} µs; per shard writes % {v['writeSharePct']}, CPU % "
                 f"{[x['cpuPct'] for x in v['shards']]}, writes/s {[x['writesPerSecond'] for x in v['shards']]}")
        s.append(f"    every: {[(x['round'], x['writesPerSecond'], x['cpuPct']) for x in v['every']]}")
    s.append(f"    computed: {ce['computed']}")
    s.append("")

    def runline(label, v):
        s.append(f"{label} (round {v['round']}, fastest by p99): {v['requests']} requests ({v['perSecond']}/s), med {v['medMs']} "
                 f"p99 {v['p99Ms']} max {v['maxMs']} ms, errors {v['errors']}, writes {v['writesPerSecond']}/s, conflicts {v['conflicts']}, "
                 f"lag p99 {v['driverLagP99Ms']} ms, drain {v['drainS']} s; big {v['big']}, others {v['others']}")
        s.append(f"    by kind {v['byKind']}")
        if v["byKindCustomer"]:
            s.append(f"    week: big {v['byKindCustomer']['week']['big']}, others {v['byKindCustomer']['week']['others']}")
        for x in v["shards"]:
            s.append(f"    shard {x['shard']}: {x['sharePct']} % of queries ({x['queriesPerSecond']}/s), CPU {x['cpuPct']} %, "
                     f"med {x['medMs']} p99 {x['p99Ms']} max {x['maxMs']} ms, by kind {x['byKind']}")
        if "gather" in v:
            g = v["gather"]
            s.append(f"    gather: {g['requests']} requests, med {g['medMs']} p99 {g['p99Ms']} ms; slowest shard counts "
                     f"{g['slowestShard']}; spread med {g['spreadMedMs']} p99 {g['spreadP99Ms']} ms; examples {g['examples']}")
        for x in v["every"]:
            s.append(f"    round {x['round']}: p99 {x['p99Ms']} med {x['medMs']} ms, hot shard {x['hotShard']} CPU {x['hotCpuPct']} % "
                     f"p99 {x['hotP99Ms']} ms; CPU {x['cpuPct']}")

    sk = data["skew"]
    for k in ("baseHash", "skewHash", "skewDirectory", "skewSplit"):
        runline(f"skew {k} @ {sk['rate']}/s", sk[k])
    s.append("")
    sc = data["scatter"]
    for k in SCATTER:
        runline(f"scatter {k} @ {sc['rate']}/s", sc[k])
    s.append(f"    computed: {sc['computed']}")
    s.append("")
    for k in DOUBLE:
        d = data["double"][k]
        s.append(f"double {k}: pairs {d['pairs']}, same shard {d['sameShard']}, different {d['differentShards']}, rejected "
                 f"{d['rejected']}, double booked {d['doubleBooked']}; every {d['every']}; example {d['example']}")
    for k in ("base", "skew"):
        r = data["reshard"][k]
        s.append(f"reshard {k}: {r['movedCustomers']} of {r['customers']} customers ({r['movedCustomersPct']} %), {r['movedRows']} of "
                 f"{r['rows']} rows ({r['movedRowsPct']} %) move; misplaced {r['misplaced']}; rows per new shard "
                 f"{r['rowsPerNewShard']}; flows {r['flows']}")
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))

    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld15-partitioning-and-sharding/code/make_hld15_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD15 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")
