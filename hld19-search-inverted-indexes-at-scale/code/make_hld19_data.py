"""Turns HLD19's saved runs into the video's data file, so no scene retypes a number.

    python make_hld19_data.py
writes remotion/src/episodes/hld19/hld19Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import json
import math
import re
import statistics
import sys
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld19" / "hld19Data.ts"
sys.path.insert(0, str(HERE))
from run_experiments import (DOCS, OS_REPS, OUTAGE_SECONDS, OUTAGE_START, OUTAGE_STOP, PG_REPS, ROUNDS,  # noqa: E402
                             SCALE_WORDS, SIZES, SYNC_MODES, SYNC_RATE, SYNC_SECONDS, WORDS)

RANK_QUERY = "budget review"        # the query whose ranking is explained on screen
sys.path.insert(0, str(HERE / "app"))
from tiny_index import STOP as STOP_WORDS  # noqa: E402


def load(name: str):
    return json.loads((RUNS / name).read_text(encoding="utf-8"))


def pct(sorted_values: list[float], p: float) -> float:
    """The p-th percentile by nearest rank."""
    k = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[k - 1]


def summary(ms: list[float]) -> dict:
    v = sorted(ms)
    return {"n": len(v), "medMs": round(statistics.median(v), 3), "p99Ms": round(pct(v, 99), 3),
            "minMs": round(v[0], 3), "maxMs": round(v[-1], 3)}


def best_of(rounds: list[dict]) -> dict:
    """Every round summarised, and the fastest round by p99 (a laptop's pauses only ever add delay: HLD04's rule)."""
    every = [{"round": r["round"], **summary(r["ms"]), **({"tookMedMs": statistics.median(r["took"])} if r.get("took") else {})}
             for r in rounds]
    best = min(every, key=lambda e: (e["p99Ms"], e["medMs"]))
    return {**best, "every": every}


def bench(name: str) -> dict:
    """bench.py's rounds grouped by (kind, where, word)."""
    data = load(name)
    out: dict = {}
    for r in data["rounds"]:
        out.setdefault((r["kind"], r["where"], r["word"]), []).append(r)
    return {"groups": out, "plans": data["plans"]}


def plan_numbers(lines: list[str]) -> dict:
    """Postgres's EXPLAIN (ANALYZE, BUFFERS) of one LIKE search: how many rows it read to keep the matches.
    A parallel scan reports rows per process (averaged over its loops), so totals are rows x loops."""
    text = "\n".join(lines)
    scan = re.search(r"(Parallel )?Seq Scan on (\S+).*?actual time=[\d.]+\.\.[\d.]+ rows=(\d+) loops=(\d+)\)", text)
    removed = int(re.search(r"Rows Removed by Filter: (\d+)", text).group(1))
    workers = re.search(r"Workers Launched: (\d+)", text)
    loops = int(scan.group(4))
    return {"parallel": bool(scan.group(1)), "table": scan.group(2), "loops": loops,
            "workersLaunched": int(workers.group(1)) if workers else 0,
            "matched": int(scan.group(3)) * loops, "removed": removed * loops,
            "rowsRead": (int(scan.group(3)) + removed) * loops,
            "executionMs": float(re.search(r"Execution Time: ([\d.]+) ms", text).group(1)), "lines": lines}


# ---------------------------------------------------------------- the tiny index
def tiny() -> dict:
    t = load("tiny/tiny.json")
    timing = {}
    for w, v in t["timing"].items():
        timing[w] = {"df": v["df"], **best_of(v["rounds"])}
    q = t["queries"]
    return {"docs": t["docs"], "buildS": t["buildS"], "textBytes": t["textBytes"], "terms": t["terms"],
            "postings": t["postings"], "termsInAll": t["termsInAll"], "avgLength": t["avgLength"],
            "fileBytes": t["size"]["fileBytes"], "plainBytes": t["size"]["plainBytes"],
            "computed": {"filePctOfText": round(100 * t["size"]["fileBytes"] / t["textBytes"], 1),
                         "plainPctOfText": round(100 * t["size"]["plainBytes"] / t["textBytes"], 1),
                         "postingsPerDoc": round(t["postings"] / t["docs"], 2)},
            "examples": {**t["examples"], **{w: t["stems"][w] for w in SPOKEN_STEMS}}, "firstDocs": t["firstDocs"], "postingsPeek": t["postingsPeek"],
            "queries": q, "timing": timing,
            "topDf": sorted(t["df"].items(), key=lambda x: -x[1])[:15]}


# ---------------------------------------------------------------- Postgres LIKE vs OpenSearch
def latency() -> dict:
    b = bench("search/latency.json")
    out = {"rounds": ROUNDS, "pgReps": PG_REPS, "osReps": OS_REPS, "words": {}}
    for w in WORDS:
        row = {}
        for kind, label in (("pg-like", "like"), ("pg-ilike", "ilike"), ("os", "opensearch")):
            rs = b["groups"][(kind, "bookings", w)]
            row[label] = {"matches": rs[0]["matches"], **best_of(rs)}
        row["computed"] = {"likeOverOs": round(row["like"]["medMs"] / row["opensearch"]["medMs"]),
                           "ilikeOverOs": round(row["ilike"]["medMs"] / row["opensearch"]["medMs"]),
                           "ilikeOverLike": round(row["ilike"]["medMs"] / row["like"]["medMs"], 2)}
        out["words"][w] = row
    out["plans"] = {k.split(":")[0]: plan_numbers(v) for k, v in b["plans"].items()}   # pg-like / pg-ilike, first word
    return out


def scale() -> dict:
    b = bench("search/scale.json")
    sizes = [n for n in SIZES if n < DOCS] + [DOCS]
    out = {"sizes": sizes, "words": {}}
    for w in SCALE_WORDS:
        out["words"][w] = []
        for n in sizes:
            where = "bookings" if n == DOCS else f"bookings_{n}"
            like = b["groups"][("pg-like", where, w)]
            os_ = b["groups"][("os", where, w)]
            out["words"][w].append({"docs": n, "like": {"matches": like[0]["matches"], **best_of(like)},
                                    "opensearch": {"matches": os_[0]["matches"], **best_of(os_)}})
        first, last = out["words"][w][0], out["words"][w][-1]
        out["words"][w + "Computed"] = {
            "docsTimes": round(last["docs"] / first["docs"]),
            "likeTimes": round(last["like"]["medMs"] / first["like"]["medMs"], 1),
            "osTimes": round(last["opensearch"]["medMs"] / first["opensearch"]["medMs"], 1)}
    return out


def explain_terms(e: dict) -> list[dict]:
    """BM25's own explanation of one hit, as one row per query term: idf (n, N), tf (freq, dl, avgdl) and the score."""
    rows = []

    def walk(node):
        d = node["description"]
        if d.startswith("weight(text:"):
            term = re.match(r"weight\(text:(\S+) in", d).group(1)
            vals = {}

            def grab(n):
                vals.setdefault(n["description"].split(",")[0].strip(), n["value"])
                for c in n.get("details", []):
                    grab(c)
            grab(node)
            idf = next(v for k, v in vals.items() if k.startswith("idf"))
            tf = next(v for k, v in vals.items() if k.startswith("tf"))
            rows.append({"term": term, "score": node["value"], "idf": idf, "tf": tf,
                         "n": vals.get("n"), "N": vals.get("N"), "freq": vals.get("freq"),
                         "k1": vals.get("k1"), "b": vals.get("b"), "dl": vals.get("dl"), "avgdl": vals.get("avgdl"),
                         "boost": vals.get("boost")})
            return
        for c in node.get("details", []):
            walk(c)
    walk(e)
    return rows


def ranking(insp: dict) -> dict:
    out = {}
    for q, r in insp["ranking"].items():
        hits = [{"id": h["id"], "score": round(h["score"], 6), "title": h["title"], "notes": h["notes"],
                 "terms": explain_terms(h["explanation"])} for h in r["hits"]]
        tiny_hits = r["tinyHits"]
        os_scores = [h["score"] for h in hits]
        tiny_scores = [h["score"] for h in tiny_hits]
        diffs = [abs(a - b) for a, b in zip(os_scores, tiny_scores)]
        out[q] = {"total": r["total"], "tinyMatched": r["tinyMatched"], "hits": hits, "tinyHits": tiny_hits,
                  "sameIds": len({h["id"] for h in hits} & {h["id"] for h in tiny_hits}),
                  "maxScoreDiff": round(max(diffs), 6) if diffs else None,
                  "topTied": sum(1 for s in os_scores if abs(s - os_scores[0]) < 1e-6)}
    return out


def change(insp: dict) -> dict:
    m = insp["meeting"]
    return {"docs": insp["docs"], "meeting": {k: v for k, v in m.items()},
            "review": insp["review"], "new": insp["new"], "plainCounts": insp["plainCounts"],
            "computed": {"likeMissesPct": round(100 * m["missedByLike"] / m["opensearch"], 1),
                         "ilikeMissesPct": round(100 * m["missedByIlike"] / m["opensearch"], 1),
                         "osOverLike": m["opensearch"] - m["like"],
                         "reviewInsidePct": round(100 * insp["review"]["onlyInside"] / insp["review"]["ilike"], 1)}}


SPOKEN_STEMS = ("monday", "every", "friday")   # stems the script shows beside the run's own examples (from tiny.json stems)


STAGE_NAMES = ["standard tokenizer", "possessive 's", "lowercase", "stop words", "stemmer (english)"]


def analyze(insp: dict) -> dict:
    a = insp["analyze"]
    ex = a["explain"]["detail"]
    toks = [[t["token"] for t in ex["tokenizer"]["tokens"]]] + [[t["token"] for t in f["tokens"]] for f in ex["tokenfilters"]]
    assert a["sameAsBuiltin"], "the spelled-out chain must match the built-in english analyzer"
    assert not a["stopwords"]["tokens"], "OpenSearch should drop every one of our stop words"
    words = a["formsText"].split()
    forms = {}
    for t in a["forms"]["tokens"]:
        forms[words[t["position"]]] = t["token"]
    # our stemmer vs OpenSearch's, on every word (letters only: room numbers and times are left alone by both)
    tiny_stems = load("tiny/tiny.json")["stems"]
    words_alpha = [w for w in tiny_stems if w.isalpha()]
    diff = {w: v for w, v in insp["stemAgreement"]["different"].items() if w.isalpha()}
    return {"sample": a["sample"], "stages": [{"name": n, "tokens": t} for n, t in zip(STAGE_NAMES, toks)],
            "forms": [{"word": w, "stem": forms.get(w)} for w in words],
            "stopWords": len(STOP_WORDS), "sameAsBuiltin": a["sameAsBuiltin"],
            "stemAgreement": {"words": len(words_alpha), "same": len(words_alpha) - len(diff), "different": diff,
                              "samePct": round(100 * (len(words_alpha) - len(diff)) / len(words_alpha), 1)}}


# ---------------------------------------------------------------- how much Lucene scores (runs/skip, added later)
def skip() -> dict:
    """OpenSearch's profile after a warm-up (with profiling on, every match is scored: score_count = matches), and,
    without profiling, our query vs the same with min_score 0 (which turns off the count shortcut and the skipping)."""
    d = load("skip/profile.json")
    def scored(p):
        return sum(q["counts"]["score_count"] for sh in p["perShard"] for q in sh["query"])
    def counts(p, key):
        return sum(q["counts"].get(key, 0) for sh in p["perShard"] for q in sh["query"])
    prof = {}
    for key in ("one", "four"):
        prof[key] = {w: {"total": ps[-1]["total"]["value"], "relation": ps[-1]["total"]["relation"],
                         "scored": [scored(p) for p in ps], "maxScoreCalls": [counts(p, "compute_max_score_count") for p in ps],
                         "minCompetitiveCalls": [counts(p, "set_min_competitive_score_count") for p in ps],
                         "perShardScored": [sum(q["counts"]["score_count"] for q in sh["query"]) for sh in ps[-1]["perShard"]],
                         "collectors": sorted({c["name"] for sh in ps[-1]["perShard"] for c in sh["collectors"]}),
                         "took": [p["took"] for p in ps]}
                     for w, ps in d[key].items()}
    timed = {}
    for w in d["words"]:
        row = {}
        for variant in d["timed"]["variants"]:
            rs = [r for r in d["timed"]["results"] if r["word"] == w and r["variant"] == variant]
            row[variant] = {**best_of(rs), "matches": rs[-1]["total"]["value"], "relation": rs[-1]["total"]["relation"]}
        row["sameTop"] = all(a["top"] == b["top"] for a, b in zip(
            [r for r in d["timed"]["results"] if r["word"] == w and r["variant"] == "plain"],
            [r for r in d["timed"]["results"] if r["word"] == w and r["variant"] == "minScore0"]))
        row["computed"] = {"minScoreOverPlain": round(row["minScore0"]["medMs"] / row["plain"]["medMs"], 1)}
        timed[w] = row
    return {"warmup": d["warmup"], "reps": d["timed"]["reps"], "rounds": d["timed"]["rounds"], "profile": prof,
            "timed": timed}


# ---------------------------------------------------------------- shards and replicas
def shards() -> dict:
    s = load("shards/setup.json")
    rep = load("shards/replicas.json")
    b = bench("shards/latency.json")
    lat = {}
    for w in WORDS:
        lat[w] = {"one": best_of(b["groups"][("os", "bookings", w)]), "four": best_of(b["groups"][("os", "bookings_s4", w)])}
    prof = s["profile"]
    per_shard = sorted(({"shard": int(re.search(r"\]\[(\d+)\]$", sh["id"]).group(1)),
                         "queryMs": round(sh["queryNs"] / 1e6, 3), "collectorMs": round(sh["collectorNs"] / 1e6, 3)}
                        for sh in prof["shards"]), key=lambda x: x["shard"])
    one_ids = [h["id"] for h in s["oneShard"]["hits"]]
    return {"copyS": s["copyS"], "indexBytes": int(s["index"]["store.size"]),
            "layout": {k: [{"shard": int(x["shard"]), "prirep": x["prirep"], "state": x["state"], "docs": int(x["docs"] or 0)}
                           for x in v] for k, v in s["shards"].items()},
            "profile": {"took": prof["took"], "shards": prof["_shards"], "total": prof["total"]["value"],
                        "perShard": per_shard, "hits": prof["hits"]},
            # each shard scores with its own statistics (idf, avgdl), so the 4-shard top ten can differ from 1 shard's
            "oneShardHits": s["oneShard"]["hits"],
            "topTenSame": len(set(one_ids) & {h["id"] for h in prof["hits"]}),
            "latency": lat,
            "replicas": {"status": rep["health"]["status"], "activePrimaries": rep["health"]["active_primary_shards"],
                         "active": rep["health"]["active_shards"], "unassigned": rep["health"]["unassigned_shards"],
                         "nodes": rep["health"]["number_of_nodes"], "catText": rep["catText"].rstrip("\n").split("\n"),
                         "why": next((d["explanation"] for d in rep["allocation"].get("node_allocation_decisions", [{}])[0].get("deciders", [])
                                      if d.get("decision") == "NO"), rep["allocation"].get("allocate_explanation")),
                         "after": rep["after"]["status"]}}


# ---------------------------------------------------------------- keeping search in sync
def iso(t: str) -> float:
    """Docker's RFC 3339 time (nanoseconds) as unix seconds."""
    t = t.strip().replace("Z", "+00:00")
    head, frac = (t.split(".") + ["0+00:00"])[:2]
    frac, tz = frac[:frac.index("+")] if "+" in frac else frac, frac[frac.index("+"):] if "+" in frac else "+00:00"
    return datetime.fromisoformat(head + tz).timestamp() + float("0." + frac)


def worker_log(name: str) -> dict:
    out = {}
    p = RUNS / f"{name}-worker.jsonl"
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            e = json.loads(line)
            for i in e["ids"]:
                out.setdefault(i, (e["picked"], e["acked"]))
    return out


def sync_run(name: str) -> dict:
    r = load(f"{name}.json")
    w = worker_log(name)
    t0 = r["start"]
    lags, worker_part, refresh_part = [], [], []
    for i, saved, seen in r["writes"]:
        if seen is None:
            continue
        lags.append((seen - saved) * 1000)
        if i in w:
            worker_part.append((w[i][1] - (t0 + saved)) * 1000)
            refresh_part.append(((t0 + seen) - w[i][1]) * 1000)
    steady = [p for t, p, _ in r["samples"] if 2 <= t <= r["seconds"]]
    return {"lags": [round(x, 1) for x in lags], "written": len(r["writes"]), "seen": len(lags),
            "workerMs": worker_part, "refreshMs": refresh_part, "pendingMean": statistics.mean(steady) if steady else 0,
            "pendingSamples": steady, "check": r["check"], "samples": r["samples"]}


def sync() -> dict:
    out = {"rate": SYNC_RATE, "seconds": SYNC_SECONDS, "rounds": ROUNDS, "pollMs": 20, "modes": {}}
    for mode, (interval, refresh) in SYNC_MODES.items():
        runs = [sync_run(f"sync/{mode}-round-{n}") for n in range(1, ROUNDS + 1)]
        lags = sorted(x for r in runs for x in r["lags"])
        worker = sorted(x for r in runs for x in r["workerMs"])
        ref = sorted(x for r in runs for x in r["refreshMs"])
        refreshes = [load(f"sync/{mode}-round-{n}-refreshes.json") for n in range(1, ROUNDS + 1)]
        pending = statistics.mean(x for r in runs for x in r["pendingSamples"])
        out["modes"][mode] = {
            "refreshInterval": interval, "refreshEachBatch": refresh == "true",
            "written": sum(r["written"] for r in runs), "seen": sum(r["seen"] for r in runs),
            "medMs": round(statistics.median(lags)), "p99Ms": round(pct(lags, 99)), "maxMs": round(lags[-1]),
            "minMs": round(lags[0]), "meanMs": round(statistics.mean(lags)),
            "workerMedMs": round(statistics.median(worker), 1) if worker else None,
            "refreshWaitMedMs": round(statistics.median(ref)) if ref else None,
            # OpenSearch's own refresh count over each probe (its container's start to its final check), per minute
            "refreshesPerMinute": round(60 * sum(r["refreshes"] for r in refreshes) / sum(r["seconds"] for r in refreshes)),
            "refreshes": [r["refreshes"] for r in refreshes],
            "pendingMean": round(pending, 2),
            "computed": {"littlePending": round(SYNC_RATE * statistics.mean(lags) / 1000, 2)},
            "every": [{"round": n + 1, "medMs": round(statistics.median(r["lags"])), "maxMs": round(max(r["lags"]))}
                      for n, r in enumerate(runs)],
            "lags": [round(x) for x in lags],
            "missing": sum(r["check"]["missingCount"] for r in runs),
            "different": sum(r["check"]["differentCount"] for r in runs)}
    out["outage"] = {"rate": SYNC_RATE, "seconds": OUTAGE_SECONDS, "stopAtS": OUTAGE_STOP, "startAtS": OUTAGE_START}
    for mode in ("outbox", "notify"):
        name = f"sync/outage-{mode}"
        r = load(f"{name}.json")
        ev = load(f"{name}-events.json")
        stopped, started = iso(ev["stopped"]) - r["start"], iso(ev["started"]) - r["start"]
        writes = r["writes"]
        during = [w for w in writes if stopped <= w[1] <= started]
        lost = [w for w in writes if w[2] is None]
        seen_after = [w[2] for w in during if w[2] is not None]
        out["outage"][mode] = {
            "stoppedAtS": round(stopped, 2), "startedAtS": round(started, 2), "downS": round(started - stopped, 2),
            "written": len(writes), "writtenWhileDown": len(during), "lost": len(lost),
            "lostWhileDown": sum(1 for w in during if w[2] is None),
            "caughtUpAtS": round(max(seen_after), 2) if seen_after else None,
            # written after the container restarted but before the worker was listening again (notify loses these too)
            "lostAfterRestart": sum(1 for w in writes if w[1] > started and w[2] is None),
            "firstSeenWriteAfterRestartS": round(min((w[1] for w in writes if w[1] > started and w[2] is not None),
                                                     default=0), 2),
            "computed": {"caughtUpAfterRestartS": round(max(seen_after) - started, 2) if seen_after else None},
            "maxOutbox": max(s[2] for s in r["samples"]), "maxPending": max(s[1] for s in r["samples"]),
            "samples": [[s[0], s[1], s[2]] for s in r["samples"][::5]],      # every 0.5 s
            "check": r["check"],
            "lagMaxMs": round(max((w[2] - w[1] for w in writes if w[2] is not None), default=0) * 1000)}
    return out


def header_counts(seen: dict) -> dict:
    out = {}
    for k, n in seen.items():
        name = k.split(":", 1)[0]
        out[name] = out.get(name, 0) + n
    return out


def mib(text: str) -> float:
    """docker stats' '1.034GiB' / '61.54MiB' / '900KiB' -> MiB."""
    num, unit = re.match(r"([\d.]+)\s*([KMG]i?B|B)", text).groups()
    return round(float(num) * {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[unit], 1)


# ---------------------------------------------------------------- the code on screen
def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / constants (or Class.method), by name, for the code cards."""
    src = path.read_text(encoding="utf-8")
    lines = src.split("\n")
    tree = ast.parse(src)
    out = {}
    for node in tree.body:
        name = getattr(node, "name", None) or (getattr(node.targets[0], "id", None) if isinstance(node, ast.Assign) else None)
        if name in names:
            out[name] = lines[node.lineno - 1:node.end_lineno]
        if isinstance(node, ast.ClassDef):
            for m in node.body:
                if isinstance(m, ast.FunctionDef) and f"{node.name}.{m.name}" in names:
                    out[f"{node.name}.{m.name}"] = lines[m.lineno - 1:m.end_lineno]
    return out


def code() -> dict:
    app = HERE / "app"
    out = {**functions(app / "tiny_index.py", "STOP", "WORD", "tokens", "_cv", "stem", "Index.add", "Index.search",
                       "varint"),
           **functions(app / "bench.py", "LIKE", "ILIKE", "match"),
           **functions(app / "sync.py", "index_changes", "outbox_loop", "notify_loop"),
           **functions(app / "opensearch.py", "doc")}
    out["outboxSql"] = (HERE / "db" / "outbox.sql").read_text(encoding="utf-8").rstrip("\n").split("\n")
    out["mapping"] = (HERE / "opensearch" / "bookings.json").read_text(encoding="utf-8").rstrip("\n").split("\n")
    return out


QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "zmBookIndex": {"text": "Fast query evaluation makes use of an index: a data structure that maps terms to the documents that contain them.",
                    "source": "Zobel & Moffat, Inverted Files for Text Search Engines, ACM Computing Surveys 38(2), 2006, §3"},
    "zmBook": {"text": "For example, the index of a book maps a set of selected terms to page numbers.",
               "source": "Zobel & Moffat, ACM Computing Surveys 38(2), 2006, §3"},
    "zmInvertedFile": {"text": "the inverted file: a collection of lists, one per term, recording the identifiers of the documents containing that term.",
                       "source": "Zobel & Moffat, ACM Computing Surveys 38(2), 2006, §3"},
    "zmGaps": {"text": "To facilitate compression, d-gaps are stored rather than straight document identifiers.",
               "example": "7, 18, 19, 22, 23, 25, 63 → 7, 11, 1, 3, 1, 2, 38",
               "source": "Zobel & Moffat, ACM Computing Surveys 38(2), 2006, §3"},
    "zmDocDistributed": {"text": "when queries arrive, they are passed to every subcollection and evaluated against every local index.",
                         "source": "Zobel & Moffat, ACM Computing Surveys 38(2), 2006, §9 (Document-Distributed Architectures)"},
    "zmReplication": {"text": "Replication (or mirroring) then involves making enough identical copies of the system so that the required query load can be handled.",
                      "source": "Zobel & Moffat, ACM Computing Surveys 38(2), 2006, §9"},
    "zmDbVsSearch": {"text": "Database systems return all matching records; search engines return a fixed number of matches, which are ranked by their statistical similarity.",
                     "source": "Zobel & Moffat, ACM Computing Surveys 38(2), 2006, §1"},
    "porterPurpose": {"text": "Removing suffixes by automatic means is an operation which is especially useful in the field of information retrieval.",
                      "source": "M. F. Porter, An algorithm for suffix stripping, Program 14(3), 1980"},
    "porterStep1a": {"rules": ["SSES -> SS", "IES  -> I", "SS   -> SS", "S    ->"],
                     "source": "M. F. Porter, An algorithm for suffix stripping, Program 14(3), 1980, Step 1a"},
    "porterStep1b": {"rules": ["(m>0) EED -> EE", "(*v*) ED  ->", "(*v*) ING ->"],
                     "source": "M. F. Porter, An algorithm for suffix stripping, Program 14(3), 1980, Step 1b"},
    "bm25Saturation": {"text": "any one term's contribution to the document score cannot exceed a saturation point",
                       "source": "Robertson & Zaragoza, The Probabilistic Relevance Framework: BM25 and Beyond, 2009, §3.4"},
    "bm25LengthB": {"text": "setting b = 1 will perform full document-length normalisation, while b = 0 will switch normalisation off.",
                    "source": "Robertson & Zaragoza, 2009, §3.4"},
    "bm25Values": {"text": "values such as 0.5 < b < 0.8 and 1.2 < k1 < 2 are reasonably good in many circumstances.",
                   "source": "Robertson & Zaragoza, 2009, §3.5"},
    "bm25K1Plus1": {"text": "A common variant is to add a (k1 + 1) component to the numerator of the saturation function.",
                    "source": "Robertson & Zaragoza, 2009, §3.5.1"},
    "luceneDefault": {"text": "IndexSearcher's default Similarity is changed to BM25Similarity.",
                      "source": "Apache Lucene 6.0.0 release notes, LUCENE-6789 (2016)"},
    "luceneDefaults": {"text": "BM25 with these default values: k1 = 1.2 b = 0.75",
                       "source": "Apache Lucene, BM25Similarity (javadoc)"},
    "luceneIdf": {"text": "Implemented as log(1 + (docCount - docFreq + 0.5)/(docFreq + 0.5)).",
                  "source": "Apache Lucene, BM25Similarity.idfExplain (javadoc)"},
    "luceneNoK1Plus1": {"text": "BM25 scores don't include the (k1+1) factor in their numerator anymore.",
                        "source": "Apache Lucene 8.0.0 release notes, LUCENE-8563"},
    "pgAnchored": {"text": "…anchored to the beginning of the string — for example, col LIKE 'foo%' or col ~ '^foo', but not col LIKE '%bar'.",
                   "source": "PostgreSQL 16 docs, §11.2.1 B-Tree"},
    "pgLikeWhole": {"text": "LIKE pattern matching always covers the entire string.",
                    "source": "PostgreSQL 16 docs, §9.7.1 LIKE"},
    "pgIlike": {"text": "The key word ILIKE can be used instead of LIKE to make the match case-insensitive according to the active locale.",
                "source": "PostgreSQL 16 docs, §9.7.1 LIKE"},
    "pgNotify": {"text": "sends a notification event together with an optional \"payload\" string to each client application that has previously executed LISTEN",
                 "source": "PostgreSQL 16 docs, NOTIFY"},
    "pgNotifyCommit": {"text": "if a NOTIFY is executed inside a transaction, the notify events are not delivered until and unless the transaction is committed.",
                       "source": "PostgreSQL 16 docs, NOTIFY"},
    "osInverted": {"text": "An inverted index maps words to the documents in which they occur.",
                   "source": "OpenSearch docs, Introduction to OpenSearch"},
    "osShards": {"text": "OpenSearch splits each index into shards and distributes those shards across the nodes in the cluster.",
                 "source": "OpenSearch docs, Introduction to OpenSearch (Shards)"},
    "osShardLucene": {"text": "Despite being one piece of an OpenSearch index, each shard is actually a full Lucene index.",
                      "source": "OpenSearch docs, Introduction to OpenSearch (Shards)"},
    "osReplicaNode": {"text": "OpenSearch distributes replica shards to different nodes than their corresponding primary shards",
                      "source": "OpenSearch docs, Introduction to OpenSearch (Primary and replica shards)"},
    "osRefresh": {"text": "making all operations performed on those indexes since the last refresh available for search.",
                  "source": "OpenSearch docs, Refresh index API"},
    "osRefreshEvery": {"text": "When not set, refreshes occur every second until the shard receives no search requests",
                       "source": "OpenSearch docs, Refresh index API (index.refresh_interval)"},
    "osBulkRefresh": {"text": "If true, OpenSearch refreshes the affected shards to make this operation visible to search,",
                      "source": "OpenSearch docs, Bulk API (refresh)"},
    "osYellow": {"text": "All primary shards are allocated, but some replica shards are unassigned.",
                 "source": "OpenSearch docs, Cluster health API"},
    "osEnglish": {"filters": ["stemmer (possessive_english)", "lowercase", "stop (_english_)", "keyword_marker", "stemmer (english)"],
                  "tokenizer": "standard", "source": "OpenSearch docs, English analyzer (internals)"},
    "debeziumRows": {"text": "The Debezium PostgreSQL connector captures row-level changes in the schemas of a PostgreSQL database.",
                     "source": "Debezium docs, PostgreSQL connector (Overview)"},
    "debeziumSnapshot": {"text": "The first time it connects to a PostgreSQL server or cluster, the connector takes a consistent snapshot of all schemas.",
                         "source": "Debezium docs, PostgreSQL connector (Overview)"},
    "debeziumWal": {"text": "Logical decoding extracts data changes from the PostgreSQL write-ahead log (WAL)",
                    "source": "Debezium docs, PostgreSQL connector"},
    "earlybirdLoad": {"text": "our system serves over two billion queries a day, with an average query latency of 50 ms.",
                      "source": "Busch et al., Earlybird: Real-Time Search at Twitter, ICDE 2012, §I"},
    "earlybird10s": {"text": "Usually, tweets are searchable within 10 seconds after creation.",
                     "source": "Busch et al., Earlybird: Real-Time Search at Twitter, ICDE 2012, §I"},
    "earlybirdLucene": {"text": "Earlybird is Twitter's real-time retrieval engine, built on top of the open-source Lucene search engine",
                        "source": "Busch et al., ICDE 2012, §III"},
    "earlybirdBlender": {"text": "The highest-ranking, most-recent tweets are returned to the Blender, which merges and re-ranks the results before returning them to the user.",
                         "source": "Busch et al., ICDE 2012, §III"},
    "githubScale": {"text": "representing 115 TB of code and 15.5 billion documents.",
                    "source": "T. Clem, The technology behind GitHub's new code search, GitHub blog, 6 Feb 2023"},
    "githubNgram": {"text": "we need a special type of inverted index called an ngram index.",
                    "source": "T. Clem, GitHub blog, 6 Feb 2023"},
    "githubAllShards": {"text": "a query request must be sent to each shard in the cluster.",
                        "source": "T. Clem, GitHub blog, 6 Feb 2023"},
    "cirrusBacked": {"text": "CirrusSearch is a MediaWiki extension that provides search support backed by Elasticsearch.",
                     "source": "Wikimedia wikitech, Search"},
    "cirrusUpdater": {"text": "The Cirrus Streaming Updater updates the Elasticsearch indexes for each and every mediawiki edit.",
                      "source": "Wikimedia wikitech, Search"},
    "cirrusWikipedia": {"text": "when someone edits a Wikipedia page, this is the process that finds the edit and adds it to the Elasticsearch index",
                        "source": "Wikimedia wikitech, Search"},
    "osFork": {"text": "OpenSearch is a fork of open source Elasticsearch 7.10.",
               "source": "OpenSearch FAQ, opensearch.org/faq (read 2026-12-24)"},
    "osCountShortcut": {"text": "Returns query total hit count if the query is a MatchAllDocsQuery or a TermQuery and the reader has no deletions",
                        "source": "OpenSearch source, server/.../search/query/TopDocsCollectorContext.java, shortcutTotalHitCount (main, read 2026-12-24)"},
    "luceneMinCompetitive": {"text": "Optional method: Tell the scorer that its iterator may safely ignore all documents whose score is less than the given minScore.",
                             "source": "Apache Lucene 10.0 javadoc, Scorable.setMinCompetitiveScore"},
    "luceneImpacts": {"text": "Codecs now have the ability to index score impacts.",
                      "source": "Apache Lucene 8.0.0 release notes, LUCENE-4198"},
    "luceneTopHits": {"text": "IndexSearcher's search and searchAfter methods now only compute total hit counts accurately up to 1,000 in order to enable top-hits optimizations such as block-max WAND",
                      "source": "Apache Lucene 8.0.0 release notes, LUCENE-8060"},
    "pgIlikeLower": {"text": "For efficiency reasons, in the single byte case we don't call lower() on the pattern and text, but instead call SB_lower_char on each character.",
                     "source": "PostgreSQL 16 source, src/backend/utils/adt/like.c, Generic_Text_IC_like (REL_16_STABLE, read 2026-12-24)"},
    "pgIlikeMulti": {"text": "In the multi-byte case we don't have much choice",
                     "source": "PostgreSQL 16 source, src/backend/utils/adt/like.c, Generic_Text_IC_like (REL_16_STABLE, read 2026-12-24)"},
    "cirrus": {"text": "The CirrusSearch extension implements searching for MediaWiki using either Elasticsearch or, since MediaWiki 1.44, OpenSearch",
               "source": "MediaWiki, Extension:CirrusSearch"},
}

FIELDS = """
The fields (times in ms; "fastest round by p99" = of the ROUNDS interleaved rounds, the one with the lowest p99, since
a pause on the laptop only ever adds delay; every round is kept in `every`; p99 by nearest rank):
environment   the laptop, Docker, Postgres, OpenSearch (Lucene) and Python versions (runs/environment.txt)
docs          the bookings: count, seed, textBytes (title + newline + notes, UTF-8), made by app/docs.py
load          postgresS (COPY + VACUUM ANALYZE), opensearchIndexS (bulk), opensearchS (+ refresh + merge to one segment),
              tables / indexes sizes (pg_total_relation_size; _cat/indices store.size), memory (docker stats after load:
              used, limit, usedMiB per container), extraHeaders (unusual response headers while loading, by name)
tiny          our Python index over the same bookings: buildS, textBytes, terms, postings, fileBytes (d-gaps + varints),
              plainBytes (4-byte numbers), computed.*; examples (word -> our stem; plus SPOKEN_STEMS), firstDocs, postingsPeek, queries
              (top 10 by BM25: id, score, length, text), timing.<word> (df, fastest round by p99, every[])
latency       one client, a word at a time: words.<word>.like / ilike / opensearch {matches, medMs, p99Ms, maxMs,
              round, every[]}, computed (ratios of medians); plans (Postgres EXPLAIN ANALYZE: rows removed, workers)
scale         the first n bookings (sizes): words.<word>[] {docs, like {...}, opensearch {...}}, <word>Computed
change        the change request: meeting {like, ilike, forms{}, anyForm, metOnly, opensearch, opensearchMeetings,
              missedByLike, missedByIlike, missedExample}, review {ilike, wordForms, onlyInside, opensearch,
              insideExample}, new {word, newsOnly, opensearch, newsExample}, computed.*
analyze       OpenSearch's english analyzer: sample, stages[] {name, tokens}, forms; stopWords (our list's size: the
              same 33 words OpenSearch drops); sameAsBuiltin (the spelled-out chain gave the built-in analyzer's
              tokens); stemAgreement (our stemmer vs OpenSearch's on every word the bookings use: words, same,
              samePct, different{word: [ours, theirs]})
ranking       per query: total, hits[] (OpenSearch: id, score, title, notes, terms[] = BM25's explanation per term:
              score, idf, n, N, tf, freq, dl, avgdl, k1, b), tinyHits[], sameIds, maxScoreDiff, topTied
shards        copyS, indexBytes, layout (1 vs 4 primary shards: docs), profile (the first search on 4 shards, cold,
              profiled: took, shards, total, perShard[] queryMs / collectorMs, hits: not a speed), oneShardHits,
              topTenSame (how many of the 4-shard top ten are in the 1-shard top ten), latency.<word>.one / four
              (fastest round by p99), replicas (1 replica asked for on one node: status, unassigned, catText, why, after)
skip          added after the search group (runs/skip): profile.one / four.<word> {total, scored[] (the TermQuery's
              score_count, 3 profiled searches after `warmup` searches), maxScoreCalls[], perShardScored[]};
              timed.<word> (1-shard index, no profiling, `rounds` x `reps`): plain / minScore0 (the same query with
              "min_score": 0: the same matches and top ten, but every match scored and counted), sameTop, computed
sync          new bookings at `rate` a second for `seconds` s, `rounds` rounds; modes 1s / 10s / each-batch:
              written, seen, medMs / p99Ms / maxMs / meanMs (saved -> searchable), workerMedMs (saved -> OpenSearch
              accepted), refreshWaitMedMs (accepted -> searchable), refreshesPerMinute, pendingMean (measured: saved
              but not yet searchable, sampled every 100 ms), computed.littlePending (rate x mean lag), every[], lags[],
              missing, different; outage.outbox / notify: the worker stopped at stoppedAtS for downS s: written,
              writtenWhileDown, lost, lostWhileDown, lostAfterRestart (saved after the restart, before the worker
              listened again), firstSeenWriteAfterRestartS, caughtUpAtS, computed.caughtUpAfterRestartS, maxOutbox,
              maxPending, samples[] [t, pending, outbox] every 0.5 s, check
code          the real lines by name, for the code cards
quotes        verbatim quotes with their sources (see ../sources.md)
"""


if __name__ == "__main__":
    insp = load("search/inspect.json")
    ld = load("search/load.json")
    stats = load("search/stats-after-load.json")
    environment = (RUNS / "environment.txt").read_text(encoding="utf-8").rstrip("\n").split("\n")
    data = {
        "environment": environment,
        "docs": {"count": ld["docs"], "seed": 19, "textBytes": ld["textBytes"]},
        "load": {"postgresS": ld["postgresS"], "opensearchIndexS": ld["opensearchIndexS"], "opensearchS": ld["opensearchS"],
                 "tables": ld["tables"], "indexes": {k: {"docs": int(v["docs.count"]), "bytes": int(v["store.size"])}
                                                     for k, v in ld["indexes"].items()},
                 # docker stats right after loading: used / the compose limit, per container of this stack only
                 "memory": {s["Name"].removeprefix("hld19-").removesuffix("-1"): {
                     "used": s["MemUsage"].split(" / ")[0], "limit": s["MemUsage"].split(" / ")[1],
                     "usedMiB": mib(s["MemUsage"].split(" / ")[0])}
                     for s in stats if s["Name"].startswith("hld19-")},
                 # extra response headers OpenSearch sent while loading, counted by name (the _reindex sends one
                 # TASK_RESOURCE_USAGE header per internal scroll batch: what broke http.client's 100-header limit)
                 "extraHeaders": header_counts(ld.get("warnings", {}))},
        "tiny": tiny(),
        "latency": latency(),
        "scale": scale(),
        "change": change(insp),
        "analyze": analyze(insp),
        "ranking": ranking(insp),
        "shards": shards(),
        "skip": skip(),
        "sync": sync(),
        "code": code(),
        "quotes": QUOTES,
    }
    d = data
    s = ["HLD19 numbers (from runs/):", ""]
    s.append(f"docs {d['docs']}; load {json.dumps({k: d['load'][k] for k in ('postgresS', 'opensearchIndexS', 'opensearchS')})}")
    s.append(f"tables {d['load']['tables']}")
    s.append(f"indexes {d['load']['indexes']}; memory {d['load']['memory']}")
    t = d["tiny"]
    s.append(f"tiny: {t['docs']} docs built in {t['buildS']} s; text {t['textBytes']} B; {t['terms']} terms, {t['postings']} postings "
             f"({t['computed']['postingsPerDoc']} a booking), file {t['fileBytes']} B ({t['computed']['filePctOfText']} % of the text), "
             f"plain {t['plainBytes']} B ({t['computed']['plainPctOfText']} %)")
    for w, v in t["timing"].items():
        s.append(f"    tiny {w}: df {v['df']}, round {v['round']} med {v['medMs']} p99 {v['p99Ms']} ms; every {[(e['medMs'], e['p99Ms']) for e in v['every']]}")
    for q, v in t["queries"].items():
        s.append(f"    tiny query {q!r}: {v['matched']} matched; top {[(h['id'], h['score'], h['length']) for h in v['hits'][:3]]}")
    s.append("")
    for w, row in d["latency"]["words"].items():
        s.append(f"latency {w!r}: " + "; ".join(f"{k} {row[k]['matches']} matches, round {row[k]['round']} med {row[k]['medMs']} p99 {row[k]['p99Ms']} max {row[k]['maxMs']}"
                                                for k in ("like", "ilike", "opensearch")) + f"; computed {row['computed']}")
        for k in ("like", "ilike", "opensearch"):
            s.append(f"    {k} every {[(e['round'], e['medMs'], e['p99Ms']) for e in row[k]['every']]}")
    for k, p in d["latency"]["plans"].items():
        s.append(f"plan {k}: {'parallel ' if p['parallel'] else ''}seq scan, {p['loops']} loops, workers {p['workersLaunched']}, "
                 f"read {p['rowsRead']} rows, kept {p['matched']}, removed {p['removed']}, exec {p['executionMs']} ms")
    for w in SCALE_WORDS:
        s.append(f"scale {w!r}: " + "; ".join(f"{x['docs']}: like {x['like']['medMs']} ({x['like']['matches']}) os {x['opensearch']['medMs']} ({x['opensearch']['matches']})"
                                              for x in d["scale"]["words"][w]) + f"; computed {d['scale']['words'][w + 'Computed']}")
    s.append("")
    c = d["change"]
    s.append(f"change meeting: {json.dumps({k: v for k, v in c['meeting'].items()}, default=str)}")
    s.append(f"change review: {json.dumps(c['review'], default=str)}")
    s.append(f"change new: {json.dumps(c['new'], default=str)}")
    s.append(f"plain counts: {c['plainCounts']}; computed {c['computed']}")
    a = d["analyze"]
    s.append(f"analyze stages: {[(st['name'], st['tokens']) for st in a['stages']]}")
    s.append(f"analyze forms: {[(x['word'], x['stem']) for x in a['forms']]}; same as built-in {a.get('sameAsBuiltin')}")
    s.append(f"stem agreement: {a['stemAgreement']['same']} of {a['stemAgreement']['words']} ({a['stemAgreement']['samePct']} %); different {a['stemAgreement']['different']}")
    for q, r in d["ranking"].items():
        s.append(f"ranking {q!r}: total {r['total']} (tiny {r['tinyMatched']}), top tied {r['topTied']}, same ids {r['sameIds']}, max score diff {r['maxScoreDiff']}")
        for h in r["hits"][:3]:
            s.append(f"    {h['id']} {h['score']} {h['title']!r} / {h['notes']!r}: {h['terms']}")
        s.append(f"    tiny top: {[(h['id'], h['score']) for h in r['tinyHits'][:3]]}")
    s.append("")
    sh = d["shards"]
    s.append(f"shards: copy {sh['copyS']} s; layout {sh['layout']}")
    s.append(f"    profile: took {sh['profile']['took']}, {sh['profile']['shards']}, per shard {sh['profile']['perShard']}")
    for w, v in sh["latency"].items():
        s.append(f"    {w!r}: one shard med {v['one']['medMs']} p99 {v['one']['p99Ms']} (round {v['one']['round']}); "
                 f"four med {v['four']['medMs']} p99 {v['four']['p99Ms']} (round {v['four']['round']})")
    s.append(f"    replicas: {json.dumps({k: v for k, v in sh['replicas'].items()})}")
    s.append("")
    k = d["skip"]
    for w, v in k["profile"]["one"].items():
        s.append(f"skip profile one {w!r}: total {v['total']} ({v['relation']}), scored {v['scored']}, max-score calls "
                 f"{v['maxScoreCalls']}, min-competitive calls {v['minCompetitiveCalls']}, took {v['took']}; "
                 f"four: scored per shard {k['profile']['four'][w]['perShardScored']}")
    for w, v in k["timed"].items():
        s.append(f"skip timed {w!r}: plain {v['plain']['matches']} med {v['plain']['medMs']} p99 {v['plain']['p99Ms']} "
                 f"(round {v['plain']['round']}, took med {v['plain'].get('tookMedMs')}); min_score 0 {v['minScore0']['matches']} "
                 f"med {v['minScore0']['medMs']} p99 {v['minScore0']['p99Ms']} (round {v['minScore0']['round']}, took med "
                 f"{v['minScore0'].get('tookMedMs')}); same top {v['sameTop']}; computed {v['computed']}")
    s.append("")
    sy = d["sync"]
    for mode, m in sy["modes"].items():
        s.append(f"sync {mode}: {m['written']} written, {m['seen']} seen; lag med {m['medMs']} p99 {m['p99Ms']} max {m['maxMs']} min {m['minMs']} mean {m['meanMs']} ms; "
                 f"worker med {m['workerMedMs']} ms, refresh wait med {m['refreshWaitMedMs']} ms; refreshes/min {m['refreshesPerMinute']} {m['refreshes']}; "
                 f"pending mean {m['pendingMean']} vs computed {m['computed']['littlePending']}; every {m['every']}; missing {m['missing']} different {m['different']}")
    for mode in ("outbox", "notify"):
        o = sy["outage"][mode]
        s.append(f"outage {mode}: {json.dumps({k: v for k, v in o.items() if k not in ('samples', 'check')})}")
        s.append(f"    check: {json.dumps({k: v for k, v in o['check'].items() if k not in ('missing', 'different')})}")
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))

    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld19-search-inverted-indexes-at-scale/code/make_hld19_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD19 = {json.dumps(data, indent=1, ensure_ascii=False, default=str)} as const;\n",
        encoding="utf-8", newline="\n")
