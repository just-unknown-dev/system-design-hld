"""HLD06: short codes. Base62 (0-9, a-z, A-Z: 62 characters that are safe in a URL), and the three ways to make one."""
import hashlib
import random

BASE62 = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
LENGTH = 7  # 62**7 = 3,521,614,606,208 possible codes


def base62(n: int) -> str:
    """1. A counter's number in base62: 1 -> '1', 61 -> 'Z', 62 -> '10', 1,000,000 -> '4c92'."""
    out = ""
    while True:
        n, digit = divmod(n, 62)
        out = BASE62[digit] + out
        if n == 0:
            return out


def hash_code(url: str, k: int = LENGTH, salt: int = 0) -> str:
    """2. A hash of the URL: SHA-256 as a number, kept to k base62 characters (mod 62**k).
    The same URL always gets the same code. On a collision, try again with a salt."""
    data = url if salt == 0 else f"{url}#{salt}"
    n = int.from_bytes(hashlib.sha256(data.encode()).digest()) % 62**k
    return base62(n).rjust(k, "0")


def random_keys(count: int, seed: int, k: int = LENGTH) -> list[str]:
    """3. Pre-generated keys: random codes made ahead of time, every one different."""
    rng = random.Random(seed)
    keys: list[str] = []
    seen: set[str] = set()
    while len(keys) < count:
        key = "".join(rng.choices(BASE62, k=k))
        if key not in seen:  # a repeat is thrown away here, long before anyone uses it
            seen.add(key)
            keys.append(key)
    return keys  # in the order they were made: random, so the next key says nothing about the last
