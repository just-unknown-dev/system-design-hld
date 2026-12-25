"""What each search really finds (exact counts), what the analyzer does to words, and why the top hit is the top hit.

    python inspect_search.py --out /runs/inspect.json
"""
import argparse
import json
import os

import psycopg

from opensearch import OpenSearch

DB = os.environ.get("DATABASE_URL", "postgresql://postgres:hld19-local-only@db/booking")
TEXT = "(title || ' ' || notes)"
# Every way the bookings write the word: which documents contain each form as a whole word (Postgres regex, \m \M =
# start / end of a word; case-sensitive)
STOP_CHECK = {"a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it", "no",
              "not", "of", "on", "or", "such", "that", "the", "their", "then", "there", "these", "they", "this", "to",
              "was", "will", "with"}   # tiny_index.STOP: does OpenSearch drop every one of them? (expect no tokens)
FORMS = ["meeting", "Meeting", "meetings", "Meetings", "MEETING", "meet", "Meet", "meets", "met"]


def count(db, where: str, *params) -> int:
    return db.execute(f"SELECT count(*) FROM bookings WHERE {where}", params).fetchone()[0]


def hits(es: OpenSearch, query: dict, size: int = 0, **extra) -> dict:
    return es.search("bookings", {"query": query, "size": size, "track_total_hits": True, **extra})


def main() -> None:
    a = argparse.ArgumentParser()
    a.add_argument("--out", default="/runs/inspect.json")
    a.add_argument("--tiny", default="/runs/tiny/tiny.json")
    args = a.parse_args()
    es, out = OpenSearch(), {}
    with psycopg.connect(DB, autocommit=True) as db:
        n = count(db, "true")
        out["docs"] = n
        # the change request: "Searching 'meeting' must also find 'Meetings'"
        out["meeting"] = {
            "like": count(db, "title LIKE %s OR notes LIKE %s", "%meeting%", "%meeting%"),
            "ilike": count(db, "title ILIKE %s OR notes ILIKE %s", "%meeting%", "%meeting%"),
            "forms": {f: count(db, f"{TEXT} ~ %s", rf"\m{f}\M") for f in FORMS},
            "anyForm": count(db, f"{TEXT} ~* %s", r"\m(meeting|meetings|meet|meets)\M"),
            "metOnly": count(db, f"{TEXT} ~ %s AND NOT {TEXT} ~* %s", r"\mmet\M", r"\m(meeting|meetings|meet|meets)\M"),
            "opensearch": hits(es, {"match": {"text": "meeting"}})["hits"]["total"]["value"],
            "opensearchMeetings": hits(es, {"match": {"text": "Meetings"}})["hits"]["total"]["value"],
            "missedByLike": count(db, f"NOT (title LIKE '%%meeting%%' OR notes LIKE '%%meeting%%') AND {TEXT} ~* %s",
                                  r"\m(meeting|meetings)\M"),
            "missedByIlike": count(db, f"NOT {TEXT} ILIKE '%%meeting%%' AND {TEXT} ~* %s", r"\m(meet|meets)\M"),
        }
        # one booking LIKE misses: the first with a capital "Meetings"
        out["meeting"]["missedExample"] = db.execute(
            f"SELECT id, title, notes FROM bookings WHERE NOT (title LIKE '%%meeting%%' OR notes LIKE '%%meeting%%') "
            f"AND {TEXT} ~ %s ORDER BY id LIMIT 1", [r"\mMeetings\M"]).fetchone()
        # LIKE also finds words inside other words: "review" inside "preview"
        out["review"] = {
            "ilike": count(db, "title ILIKE %s OR notes ILIKE %s", "%review%", "%review%"),
            "wordForms": count(db, f"{TEXT} ~* %s", r"\m(review|reviews|reviewed|reviewing)\M"),
            "onlyInside": count(db, f"{TEXT} ILIKE '%%review%%' AND NOT {TEXT} ~* %s",
                                r"\m(review|reviews|reviewed|reviewing)\M"),
            "opensearch": hits(es, {"match": {"text": "review"}})["hits"]["total"]["value"],
            "insideExample": db.execute(f"SELECT id, title, notes FROM bookings WHERE {TEXT} ILIKE '%%preview%%' "
                                        f"AND NOT {TEXT} ~* %s ORDER BY id LIMIT 1",
                                        [r"\m(review|reviews|reviewed|reviewing)\M"]).fetchone(),
        }
        # and the stemmer's own mistake: "news" becomes "new"
        out["new"] = {
            "word": count(db, f"{TEXT} ~* %s", r"\mnew\M"),
            "newsOnly": count(db, f"{TEXT} ~* %s AND NOT {TEXT} ~* %s", r"\mnews\M", r"\mnew\M"),
            "opensearch": hits(es, {"match": {"text": "new"}})["hits"]["total"]["value"],
            "newsExample": db.execute(f"SELECT id, title, notes FROM bookings WHERE {TEXT} ~* %s AND NOT {TEXT} ~* %s "
                                      f"ORDER BY id LIMIT 1", [r"\mnews\M", r"\mnew\M"]).fetchone(),
        }
        out["plainCounts"] = {w: {"ilike": count(db, "title ILIKE %s OR notes ILIKE %s", f"%{w}%", f"%{w}%"),
                                  "opensearch": hits(es, {"match": {"text": w}})["hits"]["total"]["value"]}
                              for w in ("budget", "projector", "whiteboard", "planning", "interview")}

    # the analyzer, stage by stage. _analyze explains each step only for an analyzer spelled out by hand, so the
    # english analyzer's chain is spelled out (its keyword_marker step is left out: it marks no words by default)
    # and checked against the built-in one
    sample = "Weekly Meetings: payments team\nFollow-up from last week's meeting. The team meets every Monday."
    chain = [{"type": "stemmer", "language": "possessive_english"}, "lowercase",
             {"type": "stop", "stopwords": "_english_"}, {"type": "stemmer", "language": "english"}]
    stages = es.call("POST", "/_analyze", {"tokenizer": "standard", "filter": chain, "text": sample, "explain": True})
    builtin = es.call("POST", "/_analyze", {"analyzer": "english", "text": sample})
    forms = "meeting Meeting meetings Meetings MEETING meet meets met review reviews preview news new planning planned hiring weekly interviewing"
    out["analyze"] = {
        "sample": sample, "chain": chain, "explain": stages,
        "builtin": [t["token"] for t in builtin["tokens"]],
        "sameAsBuiltin": [t["token"] for t in stages["detail"]["tokenfilters"][-1]["tokens"]] == [t["token"] for t in builtin["tokens"]],
        "formsText": forms,
        "forms": es.call("POST", "/_analyze", {"analyzer": "english", "text": forms}),
        "stopwords": es.call("POST", "/_analyze", {"analyzer": "english", "text": " ".join(sorted(STOP_CHECK))}),
    }
    # our tiny stemmer vs OpenSearch's english analyzer, on every word our bookings use
    tiny = json.load(open(args.tiny))
    words = list(tiny["stems"])
    theirs = {}
    for i in range(0, len(words), 200):
        part = words[i:i + 200]
        for t in es.call("POST", "/_analyze", {"analyzer": "english", "text": " ".join(part)})["tokens"]:
            theirs[part[t["position"]]] = t["token"]
    out["stemAgreement"] = {"words": len(words), "same": sum(1 for w in words if theirs.get(w) == tiny["stems"][w]),
                            "different": {w: [tiny["stems"][w], theirs.get(w)] for w in words
                                          if theirs.get(w) != tiny["stems"][w]}}

    # ranking: BM25's own explanation of the top hits, and the same queries in our tiny index
    out["ranking"] = {}
    for q in tiny["queries"]:
        r = hits(es, {"match": {"text": q}}, size=10, explain=True, _source=["title", "notes"])
        out["ranking"][q] = {"total": r["hits"]["total"]["value"],
                             "hits": [{"id": int(h["_id"]), "score": h["_score"], "title": h["_source"]["title"],
                                       "notes": h["_source"]["notes"], "explanation": h["_explanation"]}
                                      for h in r["hits"]["hits"]],
                             "tinyHits": tiny["queries"][q]["hits"], "tinyMatched": tiny["queries"][q]["matched"]}
    json.dump(out, open(args.out, "w"), indent=1, default=str)
    print(json.dumps({k: out[k] for k in ("meeting", "review", "new")}, default=str))


if __name__ == "__main__":
    main()
