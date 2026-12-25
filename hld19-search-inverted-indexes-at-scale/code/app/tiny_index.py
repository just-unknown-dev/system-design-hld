"""A tiny inverted index in plain Python (standard library only): the idea behind every search engine.

    tokens()  splits text into words, lowercases them, drops stop words and stems the rest ("Meetings" -> "meet")
    stem()    a small suffix stemmer: the first step of Porter's 1980 algorithm (plurals, -ed, -ing)
    Index     word -> postings list (which bookings contain it, how many times), and BM25 ranking

    python tiny_index.py --docs 1000000 --out /runs/tiny      # build it over the bookings, measure, save results
"""
import argparse
import heapq
import json
import math
import re
import time
from array import array
from collections import Counter

# Lucene's English stop words (the ones OpenSearch's english analyzer drops), so both indexes see the same terms
STOP = {"a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it", "no", "not",
        "of", "on", "or", "such", "that", "the", "their", "then", "there", "these", "they", "this", "to", "was",
        "will", "with"}
WORD = re.compile(r"[a-z0-9]+(?:'[a-z]+)?")


def tokens(text: str) -> list[str]:
    """Words, lowercased, without stop words, stemmed: what goes into the index (and what a query looks up)."""
    words = (w.removesuffix("'s") for w in WORD.findall(text.lower()))
    return [stem(w) for w in words if w not in STOP]


def _cv(w: str) -> str:
    """'c' or 'v' per letter. Porter: a, e, i, o, u are vowels, and so is y after a consonant."""
    out = ""
    for ch in w:
        out += "v" if ch in "aeiou" or (ch == "y" and out[-1:] == "c") else "c"
    return out


def stem(w: str) -> str:
    """Porter's step 1: plurals, then -ed / -ing, then y -> i. ("meetings" -> "meeting" -> "meet")"""
    if w.endswith("sses") or w.endswith("ies"):
        w = w[:-2]
    elif w.endswith("s") and not w.endswith("ss"):
        w = w[:-1]
    if w.endswith("eed"):
        if _cv(w[:-3]).count("vc") > 0:
            w = w[:-1]
    else:
        for suffix in ("ed", "ing"):
            if w.endswith(suffix) and "v" in _cv(w[:-len(suffix)]):
                w = w[:-len(suffix)]
                cv = _cv(w)
                if w.endswith(("at", "bl", "iz")):
                    w += "e"                                   # "hopping" -> "hop", but "rated" -> "rate"
                elif cv.endswith("cc") and w[-1] == w[-2] and w[-1] not in "lsz":
                    w = w[:-1]                                 # "planning" -> "plann" -> "plan"
                elif cv.count("vc") == 1 and cv.endswith("cvc") and w[-1] not in "wxy":
                    w += "e"                                   # "hiring" -> "hir" -> "hire"
                break
    if w.endswith("y") and "v" in _cv(w[:-1]):
        w = w[:-1] + "i"                                       # "weekly" -> "weekli"
    return w


class Index:
    def __init__(self):
        self.postings = {}          # term -> (booking ids, how many times the term is in each), in id order
        self.lengths = array("H")   # how many terms each booking has (booking id 1 is lengths[0])

    def add(self, doc_id: int, text: str) -> None:
        terms = tokens(text)
        self.lengths.append(len(terms))
        for term, count in Counter(terms).items():
            ids, counts = self.postings.setdefault(term, (array("I"), array("H")))
            ids.append(doc_id)
            counts.append(count)

    def search(self, query: str, k: int = 10, k1: float = 1.2, b: float = 0.75) -> list[tuple[float, int]]:
        """BM25 (Robertson & Zaragoza), written the way Lucene computes it: the k best bookings for the query."""
        n_docs = len(self.lengths)
        avgdl = sum(self.lengths) / n_docs
        scores = Counter()
        for term in set(tokens(query)):
            ids, counts = self.postings.get(term, ((), ()))
            idf = math.log(1 + (n_docs - len(ids) + 0.5) / (len(ids) + 0.5))   # rare words count for more
            for doc_id, f in zip(ids, counts):
                dl = self.lengths[doc_id - 1]
                scores[doc_id] += idf * f / (f + k1 * (1 - b + b * dl / avgdl))  # more often, shorter: higher
        return heapq.nlargest(k, ((s, -d) for d, s in scores.items()))          # ties: the lower id first


def varint(n: int) -> bytes:
    """A number in as few bytes as it needs: 7 bits a byte (small numbers take one byte)."""
    out = bytearray()
    while n >= 128:
        out.append(n & 127 | 128)
        n >>= 7
    out.append(n)
    return bytes(out)


def save(index: Index, path: str) -> dict:
    """Write the index to one file: each term, then its postings as gaps between ids (d-gaps) and counts, as
    varints (Zobel & Moffat's compressed inverted file, in its simplest form). Returns the sizes."""
    plain = 0
    with open(path, "wb") as f:
        for term in sorted(index.postings):
            ids, counts = index.postings[term]
            t = term.encode()
            f.write(varint(len(t)) + t + varint(len(ids)))
            prev = 0
            for doc_id, c in zip(ids, counts):
                f.write(varint(doc_id - prev) + varint(c))
                prev = doc_id
            plain += len(t) + 4 + 8 * len(ids)         # the same, as plain 4-byte numbers: id + count each
        f.write(b"".join(varint(n) for n in index.lengths))
        plain += 4 * len(index.lengths)
        size = f.tell()
    return {"fileBytes": size, "plainBytes": plain}


def main() -> None:
    from docs import bookings
    a = argparse.ArgumentParser()
    a.add_argument("--docs", type=int, default=1_000_000)
    a.add_argument("--out", default="/runs/tiny")
    a.add_argument("--words", default="meeting,review,budget,projector,interpreter")
    a.add_argument("--queries", default="budget review|weekly payments sync|meeting")
    a.add_argument("--rounds", type=int, default=3)
    a.add_argument("--reps", type=int, default=20)
    args = a.parse_args()
    out = {"docs": args.docs}

    index, text_bytes, titles = Index(), 0, {}
    t0 = time.perf_counter()
    for doc_id, room, starts, title, notes in bookings(args.docs):
        text = f"{title}\n{notes}"
        text_bytes += len(text.encode())
        index.add(doc_id, text)
        titles[doc_id] = text
    out["buildS"] = round(time.perf_counter() - t0, 2)     # includes making up the bookings
    out["textBytes"] = text_bytes
    out["terms"] = len(index.postings)
    out["postings"] = sum(len(ids) for ids, _ in index.postings.values())
    out["termsInAll"] = sum(index.lengths)
    out["avgLength"] = round(out["termsInAll"] / args.docs, 4)
    out["size"] = save(index, f"{args.out}/index.bin")
    out["df"] = {t: len(index.postings[t][0]) for t in sorted(index.postings)}   # every term and its document count
    stems = Counter()
    for doc_id in range(1, min(args.docs, 200_000) + 1):     # every word form we wrote, and what it became
        for w in WORD.findall(titles[doc_id].lower()):
            w = w.removesuffix("'s")
            if w not in STOP:
                stems[w] += 1
    out["stems"] = {w: stem(w) for w in sorted(stems)}
    out["examples"] = {w: stem(w) for w in ("meeting", "meetings", "meet", "meets", "met", "review", "reviews",
                                            "reviewed", "preview", "planning", "planned", "plans", "hiring",
                                            "news", "new", "weekly", "interviewing")}
    out["firstDocs"] = [{"id": d, "text": titles[d], "tokens": tokens(titles[d])} for d in range(1, 6)]

    # what the visuals show: the real postings of a few terms (their first ids) and the real top hits of queries
    out["postingsPeek"] = {t: {"df": len(index.postings[t][0]), "first": list(index.postings[t][0][:12]),
                               "counts": list(index.postings[t][1][:12])}
                           for t in ("meet", "review", "budget", "projector", "interpreter", "sync") if t in index.postings}
    out["queries"] = {}
    for q in args.queries.split("|"):
        hits = index.search(q, k=10)
        out["queries"][q] = {"tokens": tokens(q),
                             "hits": [{"id": -d, "score": round(s, 6), "length": index.lengths[-d - 1],
                                       "text": titles[-d]} for s, d in hits],
                             "matched": len({d for t in set(tokens(q)) for d in index.postings.get(t, ((),))[0]})}

    # how long a search takes in plain Python: each word `reps` times a round, rounds interleaved
    words = args.words.split(",")
    timing = {w: [] for w in words}
    for r in range(args.rounds):
        for w in (words if r % 2 == 0 else words[::-1]):
            ms = []
            for _ in range(args.reps):
                t = time.perf_counter()
                index.search(w)
                ms.append((time.perf_counter() - t) * 1000)
            timing[w].append({"round": r + 1, "ms": [round(x, 3) for x in ms]})
    out["timing"] = {w: {"df": len(index.postings.get(tokens(w)[0], ((),))[0]), "rounds": timing[w]} for w in words}
    with open(f"{args.out}/tiny.json", "w", encoding="utf-8") as f:
        json.dump(out, f, indent=1)
    print(json.dumps({k: out[k] for k in ("docs", "buildS", "textBytes", "terms", "postings", "size")}))


if __name__ == "__main__":
    main()
