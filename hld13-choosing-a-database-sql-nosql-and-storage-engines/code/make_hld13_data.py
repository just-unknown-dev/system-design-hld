"""Turns HLD13's saved runs into the video's data file, so no scene retypes a number.

    python make_hld13_data.py
writes remotion/src/episodes/hld13/hld13Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import csv
import json
import math
import os
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = Path(os.environ.get("HLD13_RUNS", HERE / "runs"))      # HLD13_RUNS: test against another run
APP = HERE / "app"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld13" / "hld13Data.ts"
MB = 1024 * 1024


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def pct(sorted_values: list[float], p: float) -> float:
    """The p-th percentile by nearest rank."""
    k = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[k - 1]


def summary(ms: list[float]) -> dict:
    v = sorted(ms)
    return {"n": len(v), "medMs": round(pct(v, 50), 3), "p99Ms": round(pct(v, 99), 3), "maxMs": round(v[-1], 3),
            "minMs": round(v[0], 3)}


def rounds_csv(folder: str, key_cols: tuple[str, str]) -> dict:
    """Every timed call from the interleaved rounds: {(a, b): {round: [ms, ...]}}."""
    out: dict = {}
    for path in sorted((RUNS / folder).glob("round-*.csv")):
        rnd = int(path.stem.split("-")[1])
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                out.setdefault((row[key_cols[0]], row[key_cols[1]]), {}).setdefault(rnd, []).append(float(row["ms"]))
    return out


def best_of(by_round: dict) -> dict:
    """The fastest round by p99 (a pause on the laptop only ever adds delay: HLD04's rule); every round kept."""
    every = [{"round": r, **summary(ms)} for r, ms in sorted(by_round.items())]
    best = min(every, key=lambda e: e["p99Ms"])
    return {**best, "every": every}


def mb(n: int) -> float:
    return round(n / MB, 1)


# ---------------------------------------------------------------- the data and what each store holds
def data_settings() -> dict:
    """The data's own settings, read from app/data.py (seed, slot length, booking lengths in slots)."""
    consts = {}
    for node in ast.parse((APP / "data.py").read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            try:
                consts[node.targets[0].id] = ast.literal_eval(node.value)
            except ValueError:
                pass
    durations = list(consts["DURATIONS"])
    slot = int(re.search(r"^SLOT = timedelta\(minutes=(\d+)\)", (APP / "data.py").read_text(encoding="utf-8"), re.M)[1])
    return {"seed": consts["SEED"], "year": consts["YEAR"], "slotMinutes": slot, "durationsSlots": durations,
            "longestHours": max(durations) * slot / 60}


def data_and_sizes() -> dict:
    ld = load("load/load.json")
    s = ld["sizes"]
    pg, mg, rd = s["postgres"], s["mongo"], s["redis"]
    return {
        "loadSeconds": {k: v for k, v in ld.items() if k != "sizes"},
        "rooms": pg["tables"]["rooms"]["rows"], "users": pg["tables"]["users"]["rows"], **data_settings(),
        "bookings": pg["tables"]["bookings"]["rows"],
        "sizes": {
            # Postgres: tables + their indexes on disk (pg_table_size + pg_indexes_size)
            "postgres": {"totalBytes": pg["totalBytes"], "totalMb": mb(pg["totalBytes"]),
                         "bookingsTableMb": mb(pg["tables"]["bookings"]["tableBytes"]),
                         "bookingsIndexMb": mb(pg["tables"]["bookings"]["indexBytes"])},
            # MongoDB: on disk, compressed (storageSize + indexSize); and the documents' own size before compression
            "mongo": {"diskBytes": mg["storageBytes"] + mg["indexBytes"], "diskMb": mb(mg["storageBytes"] + mg["indexBytes"]),
                      "dataMb": mb(mg["dataBytes"]), "storageMb": mb(mg["storageBytes"]), "indexMb": mb(mg["indexBytes"]),
                      "bookingDocBytes": round(mg["collections"]["bookings"]["dataBytes"] / mg["collections"]["bookings"]["count"], 1)},
            # Redis: all of it in memory (INFO used_memory)
            "redis": {"memoryBytes": rd["usedMemoryBytes"], "memoryMb": mb(rd["usedMemoryBytes"]), "keys": rd["keys"],
                      "keysByKind": rd["keysByKind"],
                      # computed: the keys that exist only to answer a question (our own indexes, kept by our code)
                      "extraKeys": sum(rd["keysByKind"].get(k, 0) for k in EXTRA_KEYS), "extraKinds": list(EXTRA_KEYS)},
        },
    }


EXTRA_KEYS = ("user:*:bookings", "busy:*", "rooms", "room:names")


# ---------------------------------------------------------------- the three questions
QUESTIONS = ("by_id", "user", "free", "free-naive")


def patterns() -> dict:
    calls = rounds_csv("patterns", ("question", "store"))
    out = {"questions": {}}
    for (q, store), by_round in calls.items():
        out["questions"].setdefault(q, {})[store] = best_of(by_round)
    out["check"] = load("patterns/check.json")
    p = load("patterns/params.json")
    out["params"] = {k: p[k] for k in ("today", "tomorrow", "calls", "firstBookingId", "firstUserId")}
    out["rounds"] = len(next(iter(calls.values())))
    w = load("patterns/work.json")
    out["work"] = w
    # the fastest store per question (by the chosen round's median)
    out["fastest"] = {q: min(stores, key=lambda s: stores[s]["medMs"]) for q, stores in out["questions"].items()}
    return out


# ---------------------------------------------------------------- rename a room
def rename() -> dict:
    r = load("rename/rename.json")
    stores = {}
    for run in r["runs"]:
        stores.setdefault(run["store"], []).append(run)
    return {"room": r["room"], "name": r["name"], "newName": r["newName"], "roomBookings": r["roomBookings"],
            "stores": {s: {"changed": runs[0]["changed"], "bestMs": min(x["ms"] for x in runs),
                           "every": [{"round": x["round"], "ms": x["ms"], "changed": x["changed"]} for x in runs]}
                       for s, runs in stores.items()}}


# ---------------------------------------------------------------- the change request: search
def plan_lines(lines: list[str]) -> list[str]:
    return [l.rstrip() for l in lines]


def search() -> dict:
    s = load("search/search.json")
    calls = rounds_csv("search", ("method", "table"))
    tables = {}
    for t in ("bookings_10k", "bookings_100k", "bookings"):
        tables[t] = {"rows": s[t]["rows"], "matches": s["same"][t]["like"], "identical": s["same"][t]["identical"],
                     "ginMb": mb(s[t]["ginBytes"]), "ginBytes": s[t]["ginBytes"], "tableMb": mb(s[t]["tableBytes"]),
                     "ginBuildMs": min(s[t]["ginBuildMs"]), "ginBuildEveryMs": s[t]["ginBuildMs"],
                     "like": best_of(calls[("like", t)]), "fts": best_of(calls[("fts", t)])}
        for kind in ("like", "fts"):
            pl = s["plans"][f"{kind}:{t}"]
            tables[t][kind]["plan"] = plan_lines(pl["text"])
            tables[t][kind]["planNode"] = plan_facts(pl["json"])
    big = tables["bookings"]
    mongo = {"regex": {**best_of(calls[("mongo-regex", "bookings")]), **s["plans"]["mongo-regex"]},
             "text": {**best_of(calls[("mongo-text", "bookings")]), **s["plans"]["mongo-text"]},
             "matches": s["same"]["mongo"]["regex"], "identical": s["same"]["mongo"]["identical"],
             "sameAsPostgres": s["same"]["mongo"]["sameAsPostgres"],
             "textIndexMb": mb(s["mongoTextIndex"]["bytes"] or 0), "textIndexBuildMs": s["mongoTextIndex"]["buildMs"]}
    rs = s["redisSearch"]
    redis = {**best_of(calls[("redis-ft", "bookings")]), "command": rs["command"], "buildMs": rs["buildMs"],
             "indexMb": float(rs["info"]["total_index_memory_sz_mb"] or 0), "docs": int(rs["info"]["num_docs"]),
             "memoryAddedMb": mb(rs["usedMemoryBytes"] - rs["usedMemoryBeforeBytes"]),
             "matches": s["same"]["redis"]["total"], "sameAsPostgres": s["same"]["redis"]["sameAsPostgres"]}
    split = load_optional("search/redis-split.json")
    if split:                                           # where Redis's search time goes (redis_split.py)
        redis["split"] = redis_split(split)
    return {"word": "offsite", "tables": tables, "mongo": mongo, "redis": redis,
            "computed": {"likeOverFtsMed": round(big["like"]["medMs"] / big["fts"]["medMs"], 1),
                         "like10kTo100k": round(tables["bookings_100k"]["like"]["medMs"] / tables["bookings_10k"]["like"]["medMs"], 1),
                         "like100kTo1m": round(big["like"]["medMs"] / tables["bookings_100k"]["like"]["medMs"], 1),
                         "likeWorkers": big["like"]["planNode"].get("workersLaunched"),
                         "likeGrowth": round(big["like"]["medMs"] / tables["bookings_10k"]["like"]["medMs"], 1),
                         "ftsGrowth": round(big["fts"]["medMs"] / tables["bookings_10k"]["fts"]["medMs"], 1),
                         "rowsGrowth": round(big["rows"] / tables["bookings_10k"]["rows"], 1)}}


def load_optional(rel: str):
    f = RUNS / rel
    return json.loads(f.read_text(encoding="utf-8")) if f.exists() else None


def redis_split(sp: dict) -> dict:
    """Per variant (titles / keys / count): the round with the lowest client median, the client's median, Redis's own
    time a call (commandstats) and the rest (the trip and reading the reply: computed), every round kept."""
    out = {"calls": sp["calls"], "commands": sp["variants"], "protocol": sp.get("protocol"), "variants": {}}
    for v in sp["variants"]:
        rows = [r for r in sp["rounds"] if r["variant"] == v]
        best = min(rows, key=lambda r: r["clientMedMs"])
        out["variants"][v] = {"round": best["round"], "clientMedMs": best["clientMedMs"],
                              "serverMs": best["serverMsPerCall"],
                              "restMs": round(best["clientMedMs"] - best["serverMsPerCall"], 3) if best["serverMsPerCall"] else None,
                              "every": [{"round": r["round"], "clientMedMs": r["clientMedMs"], "serverMs": r["serverMsPerCall"]}
                                        for r in rows]}
    return out


def plan_facts(js: dict) -> dict:
    """The facts a plan card points at: node types top to bottom, rows read and thrown away, pages touched."""
    top = js["Plan"]
    nodes, stack = [], [top]
    removed = 0
    while stack:
        n = stack.pop(0)
        nodes.append(n["Node Type"] + (f" on {n['Relation Name']}" if "Relation Name" in n else "")
                     + (f" using {n['Index Name']}" if "Index Name" in n else ""))
        removed += n.get("Rows Removed by Filter", 0) * max(1, n.get("Actual Loops", 1)) if "Rows Removed by Filter" in n else 0
        stack.extend(n.get("Plans", []))
    return {"nodes": nodes, "rowsRemovedByFilter": removed, "rows": top.get("Actual Rows"),
            "sharedHit": top.get("Shared Hit Blocks"), "sharedRead": top.get("Shared Read Blocks"),
            "pages": (top.get("Shared Hit Blocks") or 0) + (top.get("Shared Read Blocks") or 0),
            "executionMs": js.get("Execution Time"), "workersLaunched": top.get("Workers Launched")}


# ---------------------------------------------------------------- B-trees: reads and the cost of every index
def btree() -> dict:
    b = load("btree/btree.json")
    setups = {}
    for run in b["runs"]:
        setups.setdefault(run["setup"], []).append(run)
    out = {"rows": b["rows"], "batch": b["batch"], "indexes": b["indexes"], "reads": b["reads"], "setups": {}}
    for name, runs in setups.items():
        best = max(runs, key=lambda r: r["rowsPerSecond"])        # the fastest round (pauses only slow it down)
        v = {"secondary": len(b["indexes"][name]), "round": best["round"], "rowsPerSecond": round(best["rowsPerSecond"]),
             "walBytesPerRow": round(best["walBytes"] / b["rows"], 1), "walRecordsPerRow": round(best["walRecords"] / b["rows"], 2),
             "walFpi": best["walFpi"], "indexMb": mb(best["indexBytes"]), "tableMb": mb(best["tableBytes"]),
             "every": [{"round": r["round"], "rowsPerSecond": round(r["rowsPerSecond"]),
                        "walBytesPerRow": round(r["walBytes"] / b["rows"], 1)} for r in runs]}
        if all("inside" in r for r in runs):                     # the same rows copied inside Postgres (no client)
            ins = max(runs, key=lambda r: r["inside"]["rowsPerSecond"])
            v["inside"] = {"round": ins["round"], "rowsPerSecond": round(ins["inside"]["rowsPerSecond"]),
                           "walBytesPerRow": round(ins["inside"]["walBytes"] / b["rows"], 1),
                           "walRecordsPerRow": round(ins["inside"]["walRecords"] / b["rows"], 2),
                           "every": [{"round": r["round"], "rowsPerSecond": round(r["inside"]["rowsPerSecond"])}
                                     for r in runs]}
        out["setups"][name] = v
    s = out["setups"]
    out["computed"] = {"slowdown5": round(s["0"]["rowsPerSecond"] / s["5"]["rowsPerSecond"], 2),
                       "walTimes5": round(s["5"]["walBytesPerRow"] / s["0"]["walBytesPerRow"], 2),
                       "slowdownGin": round(s["0"]["rowsPerSecond"] / s["gin"]["rowsPerSecond"], 2),
                       "walTimesGin": round(s["gin"]["walBytesPerRow"] / s["0"]["walBytesPerRow"], 2)}
    if "inside" in s["0"]:
        out["computed"] |= {
            "insideSlowdown1": round(s["0"]["inside"]["rowsPerSecond"] / s["1"]["inside"]["rowsPerSecond"], 2),
            "insideSlowdown3": round(s["0"]["inside"]["rowsPerSecond"] / s["3"]["inside"]["rowsPerSecond"], 2),
            "insideSlowdown5": round(s["0"]["inside"]["rowsPerSecond"] / s["5"]["inside"]["rowsPerSecond"], 2),
            "insideSlowdownGin": round(s["0"]["inside"]["rowsPerSecond"] / s["gin"]["inside"]["rowsPerSecond"], 2),
            "insideOverClient0": round(s["0"]["inside"]["rowsPerSecond"] / s["0"]["rowsPerSecond"], 2),
            # microseconds a row: what sending a row from Python adds (no extra index), and what five indexes add
            "sendUsPerRow": round(1e6 / s["0"]["rowsPerSecond"] - 1e6 / s["0"]["inside"]["rowsPerSecond"], 2),
            "fiveIndexesUsPerRow": round(1e6 / s["5"]["inside"]["rowsPerSecond"] - 1e6 / s["0"]["inside"]["rowsPerSecond"], 2)}
    return out


# ---------------------------------------------------------------- code, quotes
def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / constants, by name, for the code cards."""
    src = text(path)
    lines = src.split("\n")
    out = {}
    for node in ast.parse(src).body:
        if isinstance(node, ast.Assign):
            found = [t.id for t in node.targets if isinstance(t, ast.Name)] + [
                e.id for t in node.targets if isinstance(t, ast.Tuple) for e in t.elts if isinstance(e, ast.Name)]
        else:
            found = [getattr(node, "name", None)]
        for name in found:
            if name in names:
                out[name] = lines[node.lineno - 1:node.end_lineno]
    return out


def code_lines(fn: list[str]) -> int:
    """Lines of code in a function's body: not the def line, not blank, not only a comment, not its docstring
    (a multi-line SQL string counts: it's code)."""
    body, in_doc = [], False
    for k, l in enumerate(fn):
        s = l.strip()
        if k == 0 and s.startswith("def "):
            continue
        if in_doc:
            in_doc = not s.endswith('"""')
            continue
        if k == 1 and s.startswith('"""'):             # the docstring
            in_doc = not (s.endswith('"""') and len(s) > 3)
            continue
        if not s or s.startswith("#"):
            continue
        body.append(l)
    return len(body)


# ---------------------------------------------------------------- ACID: a booking and its payment
def acid() -> dict:
    """Each setup's outcome, with the store's error as it said it, and a short form for the screen (up to the first
    comma: MongoDB's validation error goes on to list the whole rule)."""
    a = load("acid/acid.json")
    for v in a.values():
        if isinstance(v, dict) and v.get("error"):
            v["errorShort"] = v["error"].split(", full error")[0]
    return a


# ---------------------------------------------------------------- our LSM model
def lsm() -> dict:
    m = load("lsm/model.json")
    return {k: m[k] for k in ("model", "n", "memtable", "fanout", "bloomBits", "flushes", "merges", "entriesWritten",
                              "writeAmplification", "runs")} | {
        "reads": {k: {"mean": v["runsSearchedMean"], "max": v["runsSearchedMax"], "histogram": v["histogram"]}
                  for k, v in m["reads"].items()}}


FIELDS = """
The fields (times in ms; "fastest round by p99" = of the 3 interleaved rounds, the one with the lowest p99, since a
pause on the laptop only ever adds delay; every round is kept in `every`; sizes in bytes and MB = 1,048,576 bytes):
environment     the laptop, Docker, Postgres, MongoDB, Redis versions (runs/environment.txt)
data            rooms, users, bookings (the same rows in every store, app/data.py: seed, year, slotMinutes,
                durationsSlots = booking lengths in slots, longestHours); loadSeconds; sizes: postgres
                (tables + indexes on disk), mongo (on disk, compressed: storage + indexes; dataMb = the documents
                before compression; bookingDocBytes), redis (memory: used_memory; keys; keysByKind; extraKeys = computed: the
                keys that exist only to answer questions, extraKinds)
sample          one real booking read back from each store (sample.py): postgres.bookings / rooms / users (rows),
                mongo.bookings / rooms / users (documents; the booking has its room inside), redis.<key> {type, value
                or size} (the booking's hash, the user's sorted set, the room's hash, a busy-room set it is in)
patterns        the three questions, one call at a time from a Python client in the next container:
                questions.by_id / user / free / free-naive . <store> = the fastest round by p99: n, medMs, p99Ms,
                maxMs, minMs, round, every[]; stores postgres, mongo, mongo-lookup (user only), redis, mongo-naive
                (free-naive only: the obvious filter without the 2-hour bound); check (every store's answers compared
                with Postgres's: mismatches); work (one call each: Postgres EXPLAIN text, MongoDB executionStats:
                totalKeysExamined / totalDocsExamined / nReturned / winningPlan stages, Redis commands and round
                trips); fastest (by median); params (today, tomorrow's window, calls per round)
rename          one room renamed in each store (3 rounds): changed = rows (Postgres), documents (MongoDB: the room
                and its copy in each of its bookings) or keys (Redis) written; bestMs; every[]
search          the change request, word `word`: tables bookings_10k / bookings_100k / bookings: rows, matches,
                identical (LIKE and full text found the same rows), ginMb, ginBuildMs (fastest of 3), like / fts:
                timing (fastest round by p99) + plan (EXPLAIN ANALYZE text lines) + planNode (nodes, rowsRemovedByFilter,
                pages, executionMs); mongo: regex / text (timing + nReturned, totalDocsExamined, totalKeysExamined,
                stages); redis: the Redis Query Engine (FT.SEARCH) timing, buildMs, indexMb (FT.INFO), memory;
                redis.split (redis_split.py): variants titles / keys / count: clientMedMs (the round with the lowest),
                serverMs (Redis's own time a call: INFO commandstats), restMs (computed: the trip and our client
                reading the reply), every[]; computed.* (ratios)
btree           reads: bookings_pkey / bookings_user_start {levels, pages}, lookup {pages touched by one lookup by
                id, plan}; setups "0" / "1" / "3" / "5" (secondary B-tree indexes) / "gin" (the full-text index
                instead): 100,000 rows inserted 1,000 per transaction from our Python client, the fastest of 3
                rounds: rowsPerSecond, walBytesPerRow (from the WAL position), walRecordsPerRow, indexMb, every[];
                inside {rowsPerSecond, walBytesPerRow, every[]}: the same rows copied inside Postgres (INSERT ...
                SELECT, 1,000 a statement), the client out of the way; computed.* (ratios; sendUsPerRow = what
                sending a row from Python adds, fiveIndexesUsPerRow = what five indexes add, both microseconds)
acid            a booking + its payment, the payment write failing (amount "25.00"): per setup error (verbatim),
                errorShort (up to MongoDB's ", full error"), bookingSaved, paymentSaved, halfDone; redis-multi
                replies (EXEC's own answers); mongo-one-document.saved
lsm             our LSM model (counts only, not a database's numbers): n keys written, memtable, fanout,
                flushes, merges, entriesWritten, writeAmplification, runs[] (tier, entries), reads.present /
                present-bloom / missing / missing-bloom {mean, max, histogram}: runs searched per lookup
code            the real lines by name (stores.py, acid.py, search.py, schema.sql), for the code cards;
                codeLines.* = lines of code per store per question (computed from those lines)
quotes          verbatim quotes with their sources (see ../sources.md)
"""

QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "mongoTogether": {"text": "data that's accessed together should be stored together",
                      "source": "MongoDB Manual, Data Modeling"},
    "mongoDuplicate": {"text": "frequently updating duplicate data can cause heavy workloads and performance issues.",
                       "source": "MongoDB Manual, Embedded Data Versus References"},
    "mongoAtomic": {"text": "In MongoDB, write operations are atomic on the single-document level, even if modifying multiple values.",
                    "source": "MongoDB Manual, Atomicity and Transactions"},
    "mongoStandalone": {"text": "MongoDB standalone deployments do not support transactions.",
                        "source": "MongoDB Manual, Production Considerations (transactions)"},
    "mongoLookup": {"text": "Performs a left outer join to a collection in the same database",
                    "source": "MongoDB Manual, $lookup"},
    "wiredTigerBtree": {"text": "WiredTiger represents database tables using a B-Tree data structure",
                        "source": "WiredTiger docs, B-Tree (architecture guide)"},
    "redisServer": {"text": "Redis is a data structure server.", "source": "Redis docs, Redis data types"},
    "redisErrors": {"text": "all the other commands will be executed even if some command fails during the transaction.",
                    "source": "Redis docs, Transactions"},
    "redisRollback": {"text": "Redis does not support rollbacks of transactions",
                      "source": "Redis docs, Transactions (What about rollbacks?)"},
    "pgTransaction": {"text": "it bundles multiple steps into a single, all-or-nothing operation.",
                      "source": "PostgreSQL 16 docs, 3.4 Transactions"},
    "pgRangeExclude": {"text": "That constraint will prevent any overlapping values from existing in the table at the same time",
                       "source": "PostgreSQL 16 docs, 8.17 Range Types"},
    "pgBtreeLike": {"text": "but not col LIKE '%bar'.", "source": "PostgreSQL 16 docs, 11.2 Index Types (B-Tree)"},
    "pgGin": {"text": "GIN stands for Generalized Inverted Index.", "source": "PostgreSQL 16 docs, 70.1 GIN Introduction"},
    "pgGinPosting": {"text": "A GIN index stores a set of (key, posting list) pairs", "source": "PostgreSQL 16 docs, 70.1 GIN Introduction"},
    "pgGinPending": {"text": "GIN is capable of postponing much of this work by inserting new tuples into a temporary, unsorted list of pending entries.",
                     "source": "PostgreSQL 16 docs, 70.4.1 GIN Fast Update Technique"},
    "pgFtsSlow": {"text": "most applications will find this approach too slow, except perhaps for occasional ad-hoc searches.",
                  "source": "PostgreSQL 16 docs, 12.2 Tables and Indexes (text search)"},
    "pgBtreeLevels": {"text": "PostgreSQL B-Tree indexes are multi-level tree structures",
                      "source": "PostgreSQL 16 docs, 67.4.1 B-Tree Structure"},
    "pgBtreeLeaves": {"text": "Typically, over 99% of all pages are leaf pages.",
                      "source": "PostgreSQL 16 docs, 67.4.1 B-Tree Structure"},
    "pgWal": {"text": "changes to data files (where tables and indexes reside) must be written only after those changes have been logged",
              "source": "PostgreSQL 16 docs, 30.3 Write-Ahead Logging (WAL)"},
    "ibmCodd": {"text": "linkable — or related — tables", "year": 1970,
                "source": "IBM history, The relational database (on E. F. Codd, A Relational Model of Data for Large Shared Data Banks, CACM 1970)"},
    "lsmDefers": {"text": "The LSM-tree uses an algorithm that defers and batches index changes",
                  "year": 1996, "source": "O'Neil, Cheng, Gawlick & O'Neil, The Log-Structured Merge-Tree, Acta Informatica 1996, abstract"},
    "lsmBtreeCost": {"text": "the B-tree will effectively double the I/O cost of the transaction to maintain an index",
                     "source": "O'Neil et al., The Log-Structured Merge-Tree, Acta Informatica 1996, abstract"},
    "lsmUseful": {"text": "most useful in applications where index inserts are more common than finds that retrieve the entries",
                  "source": "O'Neil et al., The Log-Structured Merge-Tree, Acta Informatica 1996, abstract"},
    "bigtableMap": {"text": "A Bigtable is a sparse, distributed, persistent multi-dimensional sorted map.",
                    "year": 2006, "source": "Chang et al., Bigtable, OSDI 2006, §2 Data Model"},
    "bigtableMemtable": {"text": "the recently committed ones are stored in memory in a sorted buffer called a memtable",
                         "source": "Chang et al., Bigtable, OSDI 2006, §5.3 Tablet Serving"},
    "cassandraLsm": {"text": "The architecture is based on Log Structured Merge (LSM) trees",
                     "source": "Apache Cassandra docs, Storage Engine"},
    "rocksdbConstructs": {"text": "The three basic constructs of RocksDB are memtable, sstfile and logfile.",
                          "source": "RocksDB wiki, RocksDB Overview"},
    "brewerBase": {"text": "BASE: Basically Available, Soft-state, Eventual consistency", "year": 2000,
                   "source": "Eric Brewer, Towards Robust Distributed Systems, PODC keynote, 19 July 2000"},
    "brewerStale": {"text": "stale data OK", "source": "Brewer, PODC keynote 2000, slide ACID vs. BASE (under Weak consistency)"},
    "brewerSpectrum": {"text": "But I think its a spectrum", "source": "Brewer, PODC keynote 2000, slide ACID vs. BASE"},
    "neo4j": {"text": "Neo4j is a native graph database", "source": "Neo4j docs, What is Neo4j"},
    "prometheus": {"text": "Prometheus fundamentally stores all data as time series", "source": "Prometheus docs, Data model"},
    "opensearch": {"text": "OpenSearch is a distributed search and analytics engine", "source": "OpenSearch docs, Introduction"},
    "opensearchInverted": {"text": "An inverted index maps words to the documents in which they occur.",
                           "source": "OpenSearch docs, Introduction"},
}


def environment() -> dict:
    lines = text(RUNS / "environment.txt").splitlines()
    pick = lambda prefix: next((l for l in lines if l.startswith(prefix)), "")
    return {"lines": lines, "docker": pick("Docker engine").removeprefix("Docker engine ").strip(),
            "postgres": pick("postgres (PostgreSQL)").split()[-1] if pick("postgres (PostgreSQL)") else "",
            "mongo": pick("mongod ").removeprefix("mongod ").strip(),
            "redis": re.search(r"v=(\S+)", pick("Redis server")).group(1) if pick("Redis server") else "",
            "python": pick("Python ").removeprefix("Python ").strip(),
            "pymongo": pick("pymongo==").split("==")[-1], "psycopg": pick("psycopg==").split("==")[-1],
            "redisPy": pick("redis==").split("==")[-1],
            "sharedBuffers": pick("Postgres shared_buffers").split(": ")[-1],
            "wiredTigerCacheBytes": int(pick("MongoDB WiredTiger cache bytes").split(": ")[-1] or 0),
            "redisModules": pick("Redis modules")}


def schema_lines() -> dict:
    """db/schema.sql's statements by name (the table definitions and the two indexes added after the rows)."""
    src = text(HERE / "db" / "schema.sql").split("\n")
    out, cur, name = {}, [], None
    for line in src:
        m = re.match(r"(CREATE TABLE|ALTER TABLE|CREATE INDEX|CREATE EXTENSION)\s+(?:IF NOT EXISTS\s+)?(\w+)", line)
        if m and name is None:
            name, cur = m.group(2) if m.group(1) != "ALTER TABLE" else "no_overlap", []
        if name is not None:
            cur.append(line)
            if line.split("--")[0].rstrip().endswith(";"):
                out[name] = cur
                name = None
    return out


def code() -> tuple[dict, dict]:
    stores = functions(APP / "stores.py", "pg_booking", "pg_user_bookings", "pg_free_rooms", "pg_book",
                       "pg_rename_room", "mongo_booking", "mongo_user_bookings", "mongo_user_bookings_lookup",
                       "mongo_free_rooms", "mongo_free_rooms_naive", "mongo_book", "mongo_rename_room",
                       "redis_booking", "redis_user_bookings", "redis_free_rooms", "redis_book", "redis_rename_room",
                       "MAX_LENGTH")
    acid_ = functions(APP / "acid.py", "pg_book_and_pay", "pg_book_then_pay", "mongo_book_and_pay",
                      "mongo_book_then_pay", "mongo_book_with_payment_inside", "redis_book_and_pay", "BAD_AMOUNT")
    search_ = functions(APP / "search.py", "like_sql", "fts_sql", "gin_index", "REDIS_FT", "redis_search")
    load_ = functions(APP / "load.py", "load_redis", "load_mongo")
    lsm_ = functions(APP / "lsm_model.py", "N", "MEMTABLE", "FANOUT")
    all_code = {"stores": stores, "acid": acid_, "search": search_, "load": load_, "schema": schema_lines(), "lsm": lsm_}
    count = {k: code_lines(v) for k, v in stores.items() if k != "MAX_LENGTH"}
    lines = {
        q: {s: count[f"{p}_{fn}"] for s, p in (("postgres", "pg"), ("mongo", "mongo"), ("redis", "redis"))}
        for q, fn in (("by_id", "booking"), ("user", "user_bookings"), ("free", "free_rooms"), ("book", "book"),
                      ("rename", "rename_room"))}
    lines["user"]["mongo-lookup"] = count["mongo_user_bookings_lookup"]
    return all_code, {"perStore": lines, "every": count}


def main() -> None:
    data = {
        "environment": environment(),
        "data": data_and_sizes(),
        "sample": load("sample/sample.json"),
        "patterns": patterns(),
        "rename": rename(),
        "search": search(),
        "btree": btree(),
        "acid": acid(),
        "lsm": lsm(),
    }
    data["code"], data["codeLines"] = code()
    data["quotes"] = QUOTES
    header = "\n".join("// " + l if l else "//" for l in (__doc__.strip().split("\n") + FIELDS.strip("\n").split("\n")))
    body = json.dumps(data, indent=1, ensure_ascii=False)
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(f"// HLD13 · Choosing a Database: the video's data, generated by series/07-system-design-hld/"
                  f"hld13-choosing-a-database-sql-nosql-and-storage-engines/code/make_hld13_data.py from code/runs/.\n"
                  f"// Don't edit by hand: run the script again.\n{header}\n\nexport const HLD13 = {body} as const;\n",
                  encoding="utf-8", newline="\n")
    (HERE / "output_data_summary.txt").write_text(summary_text(data), encoding="utf-8", newline="\n")
    print(f"wrote {TS} and output_data_summary.txt")


def ms(x: float) -> str:
    return f"{x:.3f} ms" if x < 1 else f"{x:.2f} ms" if x < 100 else f"{x:.0f} ms"


def summary_text(d: dict) -> str:
    out = ["HLD13 · the numbers the script uses (from code/runs/, built by make_hld13_data.py)", ""]
    w = out.append
    dd, sz = d["data"], d["data"]["sizes"]
    w(f"Data: {dd['rooms']:,} rooms, {dd['users']:,} users, {dd['bookings']:,} bookings (the same rows in all three)")
    w(f"  Postgres on disk {sz['postgres']['totalMb']} MB (bookings table {sz['postgres']['bookingsTableMb']} MB + "
      f"its indexes {sz['postgres']['bookingsIndexMb']} MB)")
    w(f"  MongoDB on disk {sz['mongo']['diskMb']} MB compressed (documents {sz['mongo']['dataMb']} MB before "
      f"compression; {sz['mongo']['bookingDocBytes']} bytes a booking)")
    w(f"  Redis in memory {sz['redis']['memoryMb']} MB, {sz['redis']['keys']:,} keys {sz['redis']['keysByKind']}")
    w("")
    p = d["patterns"]
    w(f"The three questions ({p['rounds']} interleaved rounds; fastest round by p99; median / p99 / max):")
    for q, stores in p["questions"].items():
        w(f"  {q}:")
        for s, v in stores.items():
            rounds = "  ".join(f"r{e['round']} {ms(e['medMs'])}/{ms(e['p99Ms'])}" for e in v["every"])
            w(f"    {s:13} med {ms(v['medMs']):>10}  p99 {ms(v['p99Ms']):>10}  max {ms(v['maxMs']):>10}   "
              f"(round {v['round']}; every: {rounds})")
    w(f"  answers checked against Postgres: {p['check']}")
    w(f"  fastest by median: {p['fastest']}")
    w("  work done (one call each):")
    for q, by in p["work"].items():
        w(f"    {q}: " + json.dumps({s: v for s, v in by.items() if s != 'postgresPlan'}, ensure_ascii=False)[:600])
    w("")
    r = d["rename"]
    w(f"Rename room {r['room']} ({r['roomBookings']:,} bookings): " + "; ".join(
        f"{s} changed {v['changed']:,} in {ms(v['bestMs'])}" for s, v in r["stores"].items()))
    w("")
    s = d["search"]
    w(f"Search for '{s['word']}' (fastest round by p99; median):")
    for t, v in s["tables"].items():
        w(f"  {t:14} {v['rows']:>9,} rows, {v['matches']:,} matches (same rows: {v['identical']}): "
          f"LIKE {ms(v['like']['medMs'])} (p99 {ms(v['like']['p99Ms'])}; {v['like']['planNode']['nodes'][:3]}) vs "
          f"full text {ms(v['fts']['medMs'])} (p99 {ms(v['fts']['p99Ms'])}); GIN {v['ginMb']} MB built in "
          f"{v['ginBuildMs']:.0f} ms")
    m = s["mongo"]
    w(f"  MongoDB: regex {ms(m['regex']['medMs'])} vs text index {ms(m['text']['medMs'])} ({m['matches']} matches, "
      f"same as Postgres: {m['sameAsPostgres']})")
    if "redis" in s:
        w(f"  Redis Query Engine: {ms(s['redis']['medMs'])}; {s['redis']}")
    w(f"  computed: {s['computed']}")
    w("")
    b = d["btree"]
    w(f"B-tree reads: {b['reads']}")
    w(f"Inserts ({b['rows']:,} rows, {b['batch']:,} a transaction; fastest of the rounds):")
    for name, v in b["setups"].items():
        w(f"  {name:>3} secondary: {v['rowsPerSecond']:,} rows/s from Python, {v['walBytesPerRow']} WAL bytes a row, "
          f"{v['walRecordsPerRow']} WAL records a row, indexes {v['indexMb']} MB; every {v['every']}")
        if "inside" in v:
            w(f"      inside Postgres: {v['inside']['rowsPerSecond']:,} rows/s, {v['inside']['walBytesPerRow']} WAL bytes a row; "
              f"every {v['inside']['every']}")
    w(f"  computed: {b['computed']}")
    w("")
    w("ACID: " + json.dumps(d["acid"], ensure_ascii=False)[:3000])
    w("")
    l = d["lsm"]
    w(f"LSM model: {l['n']:,} keys, memtable {l['memtable']:,}, fanout {l['fanout']}: {l['flushes']} flushes, "
      f"{l['merges']} merges, {l['entriesWritten']:,} entries written (write amplification {l['writeAmplification']}); "
      f"runs {l['runs']}; runs searched per read: " + ", ".join(f"{k} {v['mean']}" for k, v in l["reads"].items()))
    w("")
    w(f"Lines of code per store and question: {d['codeLines']['perStore']}")
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    main()
