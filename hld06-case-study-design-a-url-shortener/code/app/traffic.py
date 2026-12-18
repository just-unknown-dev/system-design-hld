"""HLD06: the clicks for a load test: which link each click goes to, one code a line.
A few links get most of the clicks: the k-th most popular link gets 1/k as many as the most popular one (a Zipf curve,
s = 1). Which links are popular is a seeded shuffle, and so is the list: every run sends exactly the same clicks.
    python traffic.py <clicks> <out file>     (LINKS=1000000)
"""
import itertools
import json
import os
import random
import sys

from codes import random_keys

LINKS = int(os.environ.get("LINKS", "1000000"))
ZIPF_S = 1.0
SEED = 6  # the same seed as seed.py: the same codes


def main(clicks: int, out: str) -> None:
    by_popularity = random_keys(LINKS, seed=SEED)        # the links seed.py created…
    random.Random(SEED + 1).shuffle(by_popularity)       # …in a random order of popularity
    weights = [1 / k**ZIPF_S for k in range(1, LINKS + 1)]
    cum = list(itertools.accumulate(weights))
    seq = random.Random(SEED + 2).choices(by_popularity, cum_weights=cum, k=clicks)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(seq) + "\n")
    share = lambda top: round(100 * cum[top - 1] / cum[-1], 1)  # computed from the curve: the top links' share
    print(json.dumps({"clicks": clicks, "links": LINKS, "zipfS": ZIPF_S, "distinctInList": len(set(seq)),
                      "top1PctShare": share(LINKS // 100), "top10PctShare": share(LINKS // 10),
                      "top20PctShare": share(LINKS // 5), "topLinkShare": share(1)}))


if __name__ == "__main__":
    main(int(sys.argv[1]), sys.argv[2])
