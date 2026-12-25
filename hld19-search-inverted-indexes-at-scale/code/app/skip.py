"""How much of a postings list does Lucene actually score? OpenSearch's profile, after a warm-up.

    python skip.py --out /runs/skip/profile.json

Our tiny Python index scores every booking in a word's list, so "meeting" (in 432,000 bookings) is ~50x slower than
"interpreter" (189). OpenSearch answered both in about a millisecond. The profile's breakdown counts how many
documents the TermQuery's scorer was asked to score (`score_count`), how many it stepped to (`next_doc_count`,
`advance_count`) and how often the collector asked for the best score still possible in a block of the list
(`compute_max_score_count`, `shallow_advance_count`): Lucene skips the blocks that can't make the top ten.
Run on the 1-shard index and, for the scatter-gather picture, on a 4-shard copy, each after a warm-up.

The first run (18:28) showed that a profiled search scores every match (score_count = the matches, no max-score
calls), yet unprofiled "meeting" took about a millisecond. So we also time, without profiling, our usual query
against the same query with "min_score": 0. That keeps every match (every score is above 0) but turns off
OpenSearch's count shortcut (a TermQuery's total comes from the index's own docFreq, TopDocsCollectorContext.java)
and with it Lucene's skipping: every match must be scored and counted. Interleaved rounds, the fastest by p99.
"""
import argparse
import json
import time

from bench import match
from load import create_index, settle
from opensearch import OpenSearch

WORDS = ["meeting", "review", "budget", "projector", "interpreter"]
COUNTS = ("score_count", "next_doc_count", "advance_count", "shallow_advance_count", "compute_max_score_count",
          "build_scorer_count", "create_weight_count", "set_min_competitive_score_count")


def walk(node: dict) -> dict:
    """One profiled query node and its children: type, description, time and the breakdown's counts."""
    b = node.get("breakdown", {})
    return {"type": node["type"], "description": node["description"][:80], "timeNs": node["time_in_nanos"],
            "counts": {k: b.get(k, 0) for k in COUNTS},
            "children": [walk(c) for c in node.get("children", [])]}


def collectors(c: dict) -> list:
    return [{"name": c["name"], "reason": c.get("reason"), "timeNs": c.get("time_in_nanos")}] + \
        [x for ch in c.get("children", []) for x in collectors(ch)]


def profile(es: OpenSearch, index: str, word: str) -> dict:
    r = es.search(index, {**match(word), "profile": True})
    return {"took": r["took"], "total": r["hits"]["total"], "shards": r["_shards"],
            "hits": [{"id": h["_id"], "score": h["_score"]} for h in r["hits"]["hits"]],
            "perShard": [{"id": s["id"], "query": [walk(q) for q in s["searches"][0]["query"]],
                          "collectors": [x for c in s["searches"][0].get("collector", []) for x in collectors(c)]}
                         for s in r["profile"]["shards"]]}


def main() -> None:
    a = argparse.ArgumentParser()
    a.add_argument("--out", required=True)
    a.add_argument("--warmup", type=int, default=100)
    a.add_argument("--reps", type=int, default=100)
    a.add_argument("--rounds", type=int, default=3)
    args = a.parse_args()
    es = OpenSearch()
    out = {"warmup": args.warmup, "words": WORDS, "one": {}, "four": {}}
    t0 = time.perf_counter()
    create_index(es, "bookings_s4", shards=4, refresh="-1")
    es.call("POST", "/_reindex?refresh=true", {"source": {"index": "bookings", "size": 5000}, "dest": {"index": "bookings_s4"}})
    out["copyS"] = round(time.perf_counter() - t0, 2)
    out["index4"] = settle(es, "bookings_s4")
    for index, key in (("bookings", "one"), ("bookings_s4", "four")):
        for _ in range(args.warmup):                   # warm the caches first: we want the steady state, not a cold start
            for w in WORDS:
                es.search(index, match(w))
        for w in WORDS:
            out[key][w] = [profile(es, index, w) for _ in range(3)]   # three profiles each, all kept
    # timed, no profiling: our query vs the same with min_score 0 (every match scored), interleaved, 1-shard index
    out["timed"] = {"reps": args.reps, "rounds": args.rounds, "variants": ["plain", "minScore0"], "results": []}
    for rnd in range(1, args.rounds + 1):
        for w in WORDS:
            for variant in ("plain", "minScore0"):
                body = match(w) if variant == "plain" else {**match(w), "min_score": 0}
                ms, took, total = [], [], None
                for _ in range(args.reps):
                    t = time.perf_counter()
                    r = es.search("bookings", body)
                    ms.append(round((time.perf_counter() - t) * 1000, 3))
                    took.append(r["took"])
                    total = r["hits"]["total"]
                out["timed"]["results"].append({"round": rnd, "word": w, "variant": variant, "ms": ms, "took": took,
                                                "total": total, "top": [h["_id"] for h in r["hits"]["hits"]]})
                print(f"   round {rnd} {w!r} {variant}: {total['value']} ({total['relation']}), "
                      f"median {sorted(ms)[len(ms) // 2]} ms", flush=True)
    json.dump(out, open(args.out, "w"), indent=1)
    for key in ("one", "four"):
        for w in WORDS:
            p = out[key][w][-1]
            scored = sum(q["counts"]["score_count"] for s in p["perShard"] for q in s["query"])
            print(f"   {key} {w!r}: total {p['total']['value']} ({p['total']['relation']}), scored {scored}, took {p['took']} ms")


if __name__ == "__main__":
    main()
