"""HLD12: the traffic we record, planned (seeded, the same every time).

One client (API key `trace`) for 180 s, against a limit of 100 requests a minute:
  * steady traffic: requests at random moments, one a second on average (60 a minute, well under the limit);
  * a burst at 70 s: 150 requests in 1.5 s (a script gone wrong, or a retry storm).
The client sends each request at its planned moment; nginx writes down when each one really arrived, and those
arrival times are the recorded trace every algorithm replays.

    python trace_plan.py > plan.json
"""
import json
import random
import sys

SEED = 12
SECONDS = 180
STEADY_PER_S = 1.0
BURST_AT_S, BURST_N, BURST_SPAN_S = 70.0, 150, 1.5


def plan() -> list[dict]:
    rng = random.Random(SEED)
    rows, t = [], rng.expovariate(STEADY_PER_S)
    while t < SECONDS:                                    # Poisson arrivals: random gaps, one a second on average
        rows.append({"t_ms": round(t * 1000, 3), "kind": "steady"})
        t += rng.expovariate(STEADY_PER_S)
    step = BURST_SPAN_S / BURST_N
    rows += [{"t_ms": round((BURST_AT_S + i * step) * 1000, 3), "kind": "burst"} for i in range(BURST_N)]
    rows.sort(key=lambda r: r["t_ms"])
    for i, r in enumerate(rows):
        r["seq"] = i
    return rows


if __name__ == "__main__":
    json.dump({"seed": SEED, "seconds": SECONDS, "steadyPerS": STEADY_PER_S, "burstAtS": BURST_AT_S,
               "burstN": BURST_N, "burstSpanS": BURST_SPAN_S, "requests": plan()}, sys.stdout, indent=0)
