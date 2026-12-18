"""HLD06: the birthday problem, measured. URLS different, real-looking URLs, each hashed (SHA-256) into a k-character
base62 code, for k = 4, 5, 6 and 7: how many URLs got a code an earlier URL already had (a collision), next to what
the maths expects (n(n - 1) / 2N, the birthday problem). Each colliding URL is then hashed again with a salt until its code is free (the collision check).
    python collisions.py <urls> <seed>   -> one JSON line
"""
import json
import sys
import time

from codes import hash_code
from urls import real_looking_urls


def expected_collisions(n: int, space: int) -> float:
    """The expected number of collisions when n codes are handed out one by one, each checked: code number i (from 0)
    lands on one of the i codes already taken with chance i / space, so the sum is n(n - 1) / 2·space: the birthday
    problem's "about n² / 2N"."""
    return n * (n - 1) / (2 * space)


def main(n: int, seed: int) -> None:
    t0 = time.perf_counter()
    urls = real_looking_urls(n, seed)
    assert len(set(urls)) == n  # every URL is different, so every repeat code is a real collision
    out = {"urls": n, "seed": seed, "examples": urls[:3], "byLength": []}
    for k in (4, 5, 6, 7):
        space = 62**k
        taken: set[str] = set()
        collisions, max_tries = 0, 1
        for url in urls:
            code = hash_code(url, k)
            if code in taken:
                collisions += 1
                salt = 0
                while code in taken:  # the collision check: try again with a salt until the code is free
                    salt += 1
                    code = hash_code(url, k, salt)
                max_tries = max(max_tries, salt + 1)
            taken.add(code)
        out["byLength"].append({"k": k, "space": space, "collisions": collisions,
                                "expected": round(expected_collisions(n, space), 2), "maxTries": max_tries})
    out["seconds"] = round(time.perf_counter() - t0, 1)
    print(json.dumps(out))


if __name__ == "__main__":
    main(int(sys.argv[1]), int(sys.argv[2]))
