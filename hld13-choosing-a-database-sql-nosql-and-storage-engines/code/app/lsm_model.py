"""Our model of an LSM tree (a log-structured merge tree), to count what one does. A model, not a database: no disk,
no clocks, no numbers from RocksDB or Cassandra. It only counts.

Writes go into a memtable (in memory). When it holds MEMTABLE entries it is written out, sorted, as one run (an
SSTable in real stores). When FANOUT runs of the same size pile up, they are merged into one bigger run (size-tiered
compaction). We count every entry written (flushes + merges): the write amplification.
Reads look in the memtable, then in each run from newest to oldest, until they find the key; a key that was never
written is looked for in every run. With a Bloom filter per run (BLOOM_BITS bits a key), a run whose filter says
"not here" is skipped; we count the runs actually searched.

    python lsm_model.py --out /runs/lsm
"""
import argparse
import bisect
import hashlib
import heapq
import json
import random
from pathlib import Path

N = 1_000_000            # keys written (like our million bookings), each once, in random order
MEMTABLE = 10_000        # entries the memtable holds before it is flushed as a run
FANOUT = 4               # runs of one size merged together
BLOOM_BITS, BLOOM_HASHES = 10, 7
READS = 100_000
SEED = 13


class Bloom:
    """A Bloom filter: a few bits per key; "maybe here" or "certainly not here"."""

    def __init__(self, keys: list[int]):
        self.m = max(64, BLOOM_BITS * len(keys))
        self.bits = bytearray(self.m // 8 + 1)
        for k in keys:
            for i in self._positions(k):
                self.bits[i >> 3] |= 1 << (i & 7)

    def _positions(self, key: int):
        d = hashlib.blake2b(key.to_bytes(8, "little"), digest_size=16).digest()
        h1, h2 = int.from_bytes(d[:8], "little"), int.from_bytes(d[8:], "little") | 1
        return ((h1 + i * h2) % self.m for i in range(BLOOM_HASHES))

    def may_contain(self, key: int) -> bool:
        return all(self.bits[i >> 3] >> (i & 7) & 1 for i in self._positions(key))


class LSM:
    def __init__(self):
        self.memtable: dict[int, int] = {}
        self.runs: list[dict] = []                 # newest last: {"keys": sorted list, "tier": n, "bloom": Bloom}
        self.written = 0                           # entries written to runs: flushes + merges
        self.flushes = self.merges = 0

    def put(self, key: int, value: int):
        self.memtable[key] = value
        if len(self.memtable) >= MEMTABLE:
            self.flush()

    def flush(self):
        keys = sorted(self.memtable)
        self.memtable = {}
        self.written += len(keys)
        self.flushes += 1
        self.runs.append({"keys": keys, "tier": 0})
        self.compact()

    def compact(self):
        """Merge FANOUT runs of the same tier into one run of the next tier (and repeat while that makes more)."""
        while True:
            tiers = [r["tier"] for r in self.runs]
            full = next((t for t in sorted(set(tiers)) if tiers.count(t) >= FANOUT), None)
            if full is None:
                return
            group = [r for r in self.runs if r["tier"] == full][:FANOUT]
            merged = list(heapq.merge(*(r["keys"] for r in group)))
            self.written += len(merged)
            self.merges += 1
            self.runs = [r for r in self.runs if r not in group]
            self.runs.append({"keys": merged, "tier": full + 1})
            self.runs.sort(key=lambda r: -r["tier"])   # oldest (biggest) first, newest last

    def add_blooms(self):
        for r in self.runs:
            r["bloom"] = Bloom(r["keys"])

    def get(self, key: int, bloom: bool) -> tuple[bool, int]:
        """(found, runs searched)."""
        if key in self.memtable:
            return True, 0
        searched = 0
        for r in reversed(self.runs):                  # newest first
            if bloom and not r["bloom"].may_contain(key):
                continue
            searched += 1
            i = bisect.bisect_left(r["keys"], key)
            if i < len(r["keys"]) and r["keys"][i] == key:
                return True, searched
        return False, searched


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--out", default="/runs/lsm")
    args = a.parse_args()
    rng = random.Random(SEED)
    keys = list(range(1, 2 * N + 1, 2))               # odd numbers: written; even numbers: never written
    rng.shuffle(keys)
    lsm = LSM()
    for k in keys:
        lsm.put(k, k)
    lsm.add_blooms()
    present = [rng.choice(keys) for _ in range(READS)]
    missing = [rng.randrange(2, 2 * N + 1, 2) for _ in range(READS)]
    reads = {}
    for name, sample in (("present", present), ("missing", missing)):
        for bloom in (False, True):
            results = [lsm.get(k, bloom) for k in sample]
            assert all(found == (name == "present") for found, _ in results)
            searched = [s for _, s in results]
            reads[f"{name}{'-bloom' if bloom else ''}"] = {
                "reads": len(sample), "runsSearchedTotal": sum(searched),
                "runsSearchedMean": round(sum(searched) / len(sample), 3), "runsSearchedMax": max(searched),
                "histogram": {str(n): searched.count(n) for n in sorted(set(searched))}}
    out = {"model": "ours (lsm_model.py): counts only, not a database's numbers",
           "n": N, "memtable": MEMTABLE, "fanout": FANOUT, "bloomBits": BLOOM_BITS, "bloomHashes": BLOOM_HASHES,
           "flushes": lsm.flushes, "merges": lsm.merges, "entriesWritten": lsm.written,
           "writeAmplification": round(lsm.written / N, 3),
           "runs": [{"tier": r["tier"], "entries": len(r["keys"])} for r in lsm.runs],
           "memtableLeft": len(lsm.memtable), "reads": reads}
    Path(args.out).mkdir(parents=True, exist_ok=True)
    (Path(args.out) / "model.json").write_text(json.dumps(out, indent=1) + "\n")
    print(json.dumps({k: v for k, v in out.items() if k != "reads"}), json.dumps(
        {k: v["runsSearchedMean"] for k, v in reads.items()}))
