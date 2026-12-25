"""Resharding with hash % N: if a fifth shard joins, which bookings must move?

    python reshard.py --name reshard/base
Asks every shard how many bookings each customer has there (the data seed.py loaded with --strategy hash), checks
that each customer sits where hash % 4 puts it, and counts who would move under hash % 5. Nothing is moved.
"""
import argparse
import json

from router import SHARDS, by_hash
from shards import connect

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--name", required=True)
    a.add_argument("--to", type=int, default=SHARDS + 1)
    args = a.parse_args()
    rows_by = {}
    misplaced = 0
    for s in range(SHARDS):
        with connect(s) as conn:
            for customer, n in conn.execute("SELECT customer, count(*) FROM bookings GROUP BY customer"):
                rows_by[customer] = rows_by.get(customer, 0) + n
                misplaced += by_hash(customer) != s
    flows = [[0] * args.to for _ in range(SHARDS)]          # rows from old shard (row) to new shard (column)
    moved_customers = moved_rows = 0
    for customer, n in rows_by.items():
        old, new = by_hash(customer), by_hash(customer, args.to)
        flows[old][new] += n
        if old != new:
            moved_customers += 1
            moved_rows += n
    total = sum(rows_by.values())
    out = {"from": SHARDS, "to": args.to, "customers": len(rows_by), "rows": total, "misplaced": misplaced,
           "movedCustomers": moved_customers, "movedRows": moved_rows,
           "movedCustomersPct": round(100 * moved_customers / len(rows_by), 2),
           "movedRowsPct": round(100 * moved_rows / total, 2), "flows": flows,
           "rowsPerNewShard": [sum(flows[o][n] for o in range(SHARDS)) for n in range(args.to)]}
    with open(f"/runs/{args.name}.json", "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, indent=1)
    print(json.dumps(out))
