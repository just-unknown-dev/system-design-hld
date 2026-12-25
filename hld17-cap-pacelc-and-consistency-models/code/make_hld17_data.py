"""Turns HLD17's saved runs into the video's data file, so no scene retypes a number.

    python make_hld17_data.py
writes remotion/src/episodes/hld17/hld17Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder). Standard library only.
"""
import ast
import gzip
import json
import math
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld17" / "hld17Data.ts"
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE / "load"))
sys.path.insert(0, str(HERE / "kvstore"))
from etcd_cut import MINOR_WRITERS  # noqa: E402
from run_experiments import (BOOKING_CUT, BOOKING_MODES, BOOKING_ROUNDS, CUT, CUT_ROUNDS, ELSE_ROUNDS,  # noqa: E402
                             ELSE_SECONDS, ETCD_FOLLOWER, ETCD_LEADER, ETCD_ORDER, SETTINGS)


# Near the heal, a request can begin during the cut and still get through once the link is back (its messages
# cross 25 ms later, or a retried connect lands after the heal). So "during the cut" counts:
CUT_EDGE_S = 1.2    # our store: requests begun from the cut to 1.2 s before the heal (a whole 1 s replica wait fits)
BOOK_EDGE_S = 0.2   # bookings: attempts begun from the cut to 0.2 s before the heal


def load(name: str):
    """A saved run; the big per-request files are kept gzipped (runs/**/<name>.json.gz)."""
    path = RUNS / name
    if not path.exists() and path.with_name(path.name + ".gz").exists():
        return json.loads(gzip.decompress(path.with_name(path.name + ".gz").read_bytes()).decode("utf-8"))
    return json.loads(path.read_text(encoding="utf-8"))


def pct(values: list[float], p: float) -> float | None:
    """The p-th percentile by nearest rank."""
    if not values:
        return None
    s = sorted(values)
    return s[max(1, math.ceil(p / 100 * len(s))) - 1]


def r2(x: float | None, nd: int = 2) -> float | None:
    return None if x is None else round(x, nd)


def lat(ms: list[float]) -> dict:
    return {"count": len(ms), "medMs": r2(pct(ms, 50)), "p99Ms": r2(pct(ms, 99)), "maxMs": r2(max(ms) if ms else None)}


def cut_times(name: str, container: str) -> tuple[float, float]:
    """When Docker cut the container off the wan link, and when it reconnected it (the daemon's own timestamps)."""
    ev = load(f"{name}-events.json")["events"]
    tc = next(e["time"] for e in ev if e["container"] == container and e["action"] == "disconnect")
    th = next(e["time"] for e in ev if e["container"] == container and e["action"] == "connect" and e["time"] > tc)
    return tc, th


def spread(values: list) -> dict:
    return {"every": values, "min": min(values), "max": max(values)}


# ---------------------------------------------------------------- etcd: a follower cut off
def etcd_follower(n: int) -> dict:
    name = f"etcd/follower-{n}"
    d = load(f"{name}.json")
    tc, th = cut_times(name, "hld17-etcd3-1")
    ev = d["events"]
    t0, t_end = d["t0"], d["t0"] + d["seconds"]

    def phase(rows, a, b):
        return [x for x in rows if a <= x[0] < b]

    mw = ev["major-write"]
    before_w = [x[1] for x in phase(mw, t0, tc) if x[2]]
    during_w = [x[1] for x in phase(mw, tc, th) if x[2]]
    # the attempts that began during the cut (dc2's writes and linearizable reads through etcd3)
    minor = {}
    for kind in ("minor-write", "minor-lin"):
        rows = phase(ev[kind], tc, th)
        failed = [x for x in rows if not x[2]]
        minor[kind] = {"attempts": len(rows), "failed": len(failed), "ok": len(rows) - len(failed),
                       # answered OK before the heal (an attempt begun during the cut may succeed after it)
                       "answeredDuringCut": sum(1 for x in rows if x[2] and x[0] + x[1] / 1000 < th),
                       "failMs": [r2(x[1], 1) for x in failed], "failMedMs": r2(pct([x[1] for x in failed], 50), 1),
                       "errors": sorted({str(x[4] if kind == "minor-write" else x[6]) for x in failed})}
    ser = phase(ev["minor-ser"], tc, th)
    answered = [x for x in ser if x[2]]
    stale = [x for x in answered if x[3] is not None and x[3] < x[4]]
    behind = [x[4] - x[3] for x in stale]
    served_values = sorted({x[3] for x in answered})
    # before the cut: reads through etcd3, linearizable vs serializable (the "else": no partition)
    lin_before = [x[1] for x in phase(ev["minor-lin"], t0 + 1, tc) if x[2]]
    ser_before = [x[1] for x in phase(ev["minor-ser"], t0 + 1, tc) if x[2]]
    ser_before_stale = sum(1 for x in phase(ev["minor-ser"], t0, tc) if x[2] and x[3] < x[4])
    # after the heal: how soon etcd3 is useful again
    probes = ev["minor-probe"]                             # a fresh write through etcd3 every 100 ms, 1 s timeout
    back = [x for x in probes if x[0] >= th and x[2]]
    first_write_back = (back[0][0] + back[0][1] / 1000 - th) if back else None
    probes_during = phase(probes, tc, th - 1.0)            # begun and timed out within the cut
    pending = [x for x in ev["minor-write"] if x[0] < th <= x[0] + x[1] / 1000]
    fresh_after = [x for x in ev["minor-ser"] if x[0] >= th and x[2] and x[3] >= x[4]]
    caught_up = (fresh_after[0][0] - th) if fresh_after else None
    major_lin_during = phase(ev["major-lin"], tc, th)
    return {"round": n, "cutAtS": r2(tc - t0), "cutS": r2(th - tc), "healAtS": r2(th - t0),
            "leader": d["setup"]["leader"],
            "majorWrite": {"before": lat(before_w), "during": lat(during_w),
                           "failedDuring": sum(1 for x in phase(mw, tc, th) if not x[2])},
            "majorLin": {"during": lat([x[1] for x in major_lin_during if x[2]]),
                         "failedDuring": sum(1 for x in major_lin_during if not x[2])},
            "minorWrite": minor["minor-write"], "minorLin": minor["minor-lin"],
            "minorSer": {"reads": len(ser), "answered": len(answered), "stale": len(stale),
                         "stalePct": r2(100 * len(stale) / max(1, len(answered)), 1),
                         "maxBehind": max(behind) if behind else 0,
                         "valuesServed": served_values[:5] + (["…"] if len(served_values) > 5 else []),
                         "newestAcked": max((x[4] for x in ser), default=None),
                         "medMs": r2(pct([x[1] for x in answered], 50))},
            "minorProbe": {"attempts": len(probes_during), "failed": sum(1 for x in probes_during if not x[2])},
            "majorProbe": {"attempts": len(phase(ev["major-probe"], tc, th)),
                           "failed": sum(1 for x in phase(ev["major-probe"], tc, th) if not x[2])},
            "beforeCut": {"linMs": lat(lin_before), "serMs": lat(ser_before), "serStale": ser_before_stale},
            "afterHeal": {"firstWriteOkS": r2(first_write_back, 3), "caughtUpS": r2(caught_up, 3),
                          "writesPendingAtHeal": [[r2(x[0] - th, 3), r2(x[1], 1), x[2], x[4]] for x in pending]},
            "timeline": etcd_timeline(ev, t0, d["seconds"]),
            # every attempt through etcd3 as a bar [start s, answer s, ok], every serializable read as a dot
            # [s, fresh?, versions behind] (s from the run's start)
            "minorWriteBars": [[r2(x[0] - t0, 3), r2(x[0] + x[1] / 1000 - t0, 3), x[2]] for x in ev["minor-write"]],
            "minorLinBars": [[r2(x[0] - t0, 3), r2(x[0] + x[1] / 1000 - t0, 3), x[2]] for x in ev["minor-lin"]],
            "serDots": [[r2(x[0] - t0, 3), (x[3] >= x[4]) if x[2] else None, (x[4] - x[3]) if x[2] else None]
                        for x in ev["minor-ser"]],
            "minorProbeDots": [[r2(x[0] - t0, 3), x[2]] for x in ev["minor-probe"]],
            "majorProbeDots": [[r2(x[0] - t0, 3), x[2]] for x in ev["major-probe"]]}


def etcd_timeline(ev: dict, t0: float, seconds: float, step: float = 0.5) -> list[dict]:
    """Per half second: dc1 writes acknowledged, dc2 attempts finished ok / failed, serializable reads fresh / stale."""
    out = []
    for i in range(int(seconds / step)):
        a, b = t0 + i * step, t0 + (i + 1) * step
        row = {"s": r2(i * step, 1)}
        row["majorAcked"] = sum(1 for x in ev["major-write"] if x[2] and a <= x[0] + x[1] / 1000 < b)
        row["minorWriteOk"] = sum(1 for x in ev["minor-write"] if x[2] and a <= x[0] + x[1] / 1000 < b)
        row["minorWriteFailed"] = sum(1 for x in ev["minor-write"] if not x[2] and a <= x[0] + x[1] / 1000 < b)
        row["minorLinOk"] = sum(1 for x in ev["minor-lin"] if x[2] and a <= x[0] + x[1] / 1000 < b)
        row["minorLinFailed"] = sum(1 for x in ev["minor-lin"] if not x[2] and a <= x[0] + x[1] / 1000 < b)
        ser = [x for x in ev["minor-ser"] if x[2] and a <= x[0] < b]
        row["serFresh"] = sum(1 for x in ser if x[3] >= x[4])
        row["serStale"] = sum(1 for x in ser if x[3] < x[4])
        row["serBehind"] = max((x[4] - x[3] for x in ser), default=0)
        out.append(row)
    return out


# ---------------------------------------------------------------- etcd: the leader cut off
def etcd_leader(n: int) -> dict:
    name = f"etcd/leader-{n}"
    d = load(f"{name}.json")
    tc, th = cut_times(name, "hld17-etcd3-1")
    ev, ids = d["events"], d["setup"]["ids"]
    by_id = {v: k for k, v in ids.items()}
    old = ids["etcd3"]
    st = sorted(ev["status"], key=lambda x: x[0])
    new = next(((x[0] + x[1] / 1000, x[4]) for x in st if x[0] >= tc and x[2] in ("etcd1", "etcd2") and x[3]
                and x[4] not in (None, "0", 0, old)), (None, None))
    stepped_down = next((x[0] for x in st if x[0] >= tc and x[2] == "etcd3" and x[3] and x[4] != old), None)
    rejoined = next((x[0] for x in st if x[0] >= th and x[2] == "etcd3" and x[3] and x[4] == new[1]), None)
    mw = ev["major-write"]
    # when dc1 could write again: the first fresh write (a probe begun after the cut) that etcd acknowledged
    back = [x for x in ev["major-probe"] if x[0] >= tc and x[2]]
    first_after = (back[0][0] + back[0][1] / 1000) if back else None
    probe_failed = [x for x in ev["major-probe"] if x[0] >= tc - 1.0 and not x[2] and x[0] < (first_after or th)]
    # dc1's steady writer: the write in flight at the cut, and how long it waited
    failed = [x for x in mw if not x[2] and x[0] + x[1] / 1000 >= tc and x[0] <= (first_after or th)]
    before_w = [x[1] for x in mw if x[2] and x[0] < tc]
    after_w = [x[1] for x in mw if x[2] and x[0] > (first_after or th) and x[0] < th]
    return {"round": n, "cutAtS": r2(tc - d["t0"]), "cutS": r2(th - tc),
            "newLeaderS": r2(new[0] - tc, 3) if new[0] else None, "newLeader": by_id.get(new[1]),
            "oldLeaderSteppedDownS": r2(stepped_down - tc, 3) if stepped_down else None,
            "writesBackS": r2(first_after - tc, 3) if first_after else None,
            "probesFailed": len(probe_failed),
            "stuckWrites": [[r2(x[0] - tc, 3), r2(x[1], 1), str(x[4])] for x in failed],
            "failedWrites": len(failed), "errors": sorted({str(x[4]) for x in failed}),
            "writeBefore": lat(before_w), "writeAfter": lat(after_w),
            "rejoinedS": r2(rejoined - th, 3) if rejoined else None,
            "termBefore": d["setup"]["term"],
            "termAfter": next((x[5] for x in reversed(st) if x[3] and x[5]), None)}


def etcd() -> dict:
    follower = [etcd_follower(i) for i in range(1, ETCD_ORDER.count("follower") + 1)]
    leader = [etcd_leader(i) for i in range(1, ETCD_ORDER.count("leader") + 1)]
    best = min(follower, key=lambda r: r["majorWrite"]["during"]["p99Ms"])  # fastest round by p99 (during the cut)
    elect = [r["newLeaderS"] for r in leader]
    fail_ms = [ms for r in follower for ms in r["minorWrite"]["failMs"]]
    pooled = {"minorWriteAttempts": sum(r["minorWrite"]["attempts"] for r in follower),
              "minorWriteFailed": sum(r["minorWrite"]["failed"] for r in follower),
              "minorWriteFailMedMs": r2(pct(fail_ms, 50), 1), "minorWriteFailMinMs": min(fail_ms, default=None),
              "minorWriteFailMaxMs": max(fail_ms, default=None),
              "minorLinAttempts": sum(r["minorLin"]["attempts"] for r in follower),
              "minorLinFailed": sum(r["minorLin"]["failed"] for r in follower),
              "minorAnsweredDuringCut": sum(r[k]["answeredDuringCut"] for r in follower for k in ("minorWrite", "minorLin")),
              "minorProbes": sum(r["minorProbe"]["attempts"] for r in follower),
              "minorProbesFailed": sum(r["minorProbe"]["failed"] for r in follower),
              "majorProbes": sum(r["majorProbe"]["attempts"] for r in follower),
              "majorProbesFailed": sum(r["majorProbe"]["failed"] for r in follower),
              "caughtUpS": spread([r["afterHeal"]["caughtUpS"] for r in follower]),
              "firstWriteOkS": spread([r["afterHeal"]["firstWriteOkS"] for r in follower]),
              "pendingAtHealFailed": sum(1 for r in follower for x in r["afterHeal"]["writesPendingAtHeal"] if not x[2]),
              "pendingAtHeal": sum(len(r["afterHeal"]["writesPendingAtHeal"]) for r in follower),
              "serReads": sum(r["minorSer"]["reads"] for r in follower),
              "serAnswered": sum(r["minorSer"]["answered"] for r in follower),
              "serStale": sum(r["minorSer"]["stale"] for r in follower),
              "serMaxBehind": max(r["minorSer"]["maxBehind"] for r in follower),
              "majorWriteFailedDuring": sum(r["majorWrite"]["failedDuring"] for r in follower)}
    heavy = ("timeline", "minorWriteBars", "minorLinBars", "serDots", "minorProbeDots", "majorProbeDots")
    rounds = [{k: v for k, v in r.items() if k not in heavy} for r in follower]   # the per-event lists: `show` only
    return {"follower": {"settings": ETCD_FOLLOWER, "minorWriters": MINOR_WRITERS, "rounds": rounds,
                         "best": best["round"], "show": best, "pooled": pooled},
            "leader": {"settings": ETCD_LEADER, "rounds": leader, "newLeaderS": spread(elect),
                       "newLeaderMedS": r2(statistics.median(elect), 3),
                       "writesBackS": spread([r["writesBackS"] for r in leader]),
                       "writesBackMedS": r2(statistics.median([r["writesBackS"] for r in leader]), 3),
                       "stuckMs": [w[1] for r in leader for w in r["stuckWrites"]],
                       "steppedDownS": spread([r["oldLeaderSteppedDownS"] for r in leader]),
                       "steppedDownMedS": r2(statistics.median([r["oldLeaderSteppedDownS"] for r in leader]), 3),
                       "rejoinedS": spread([r["rejoinedS"] for r in leader])}}


# ---------------------------------------------------------------- our store: W and R, no partition (the "else")
def quorum_run(name: str, window: tuple[float, float] | None = None) -> dict:
    d = load(f"{name}.json")
    a, b = window or (d["startAt"], d["startAt"] + d["seconds"])
    w = [x for x in d["writes"] if a <= x[0] < b]
    r = [x for x in d["reads"] if a <= x[0] < b]
    out = {"writes": {**lat([x[1] for x in w if x[2] == 200]), "attempts": len(w),
                      "refused": sum(1 for x in w if x[2] != 200),
                      "refusedMedMs": r2(pct([x[1] for x in w if x[2] != 200], 50))}}
    for side in ("dc1", "dc2"):
        rs = [x for x in r if x[3] == side]
        ok = [x for x in rs if x[2] == 200]
        stale = [x for x in ok if x[6] is not None and x[6] < x[7]]
        out[side] = {**lat([x[1] for x in ok]), "attempts": len(rs), "refused": len(rs) - len(ok),
                     "stale": len(stale), "stalePct": r2(100 * len(stale) / max(1, len(ok)), 1),
                     "staleBehindMax": max((x[7] - x[6] for x in stale), default=0),
                     "staleAgeMedMs": r2(pct([(x[0] - x[8]) * 1000 for x in stale], 50), 1)}
    for side in ("dc1", "dc2"):
        ws = [x for x in w if x[3] == side]
        out[f"writes{side.upper()}"] = {**lat([x[1] for x in ws if x[2] == 200]), "attempts": len(ws),
                                        "refused": sum(1 for x in ws if x[2] != 200)}
    return out


def quorum_else() -> dict:
    out = {"seconds": ELSE_SECONDS, "rounds": ELSE_ROUNDS, "settings": {}}
    for w, r in SETTINGS:
        runs = [{"round": n, **quorum_run(f"quorum/else/round-{n}/w{w}r{r}")} for n in range(1, ELSE_ROUNDS + 1)]
        pick = lambda f: min(runs, key=f)                  # noqa: E731
        bw = pick(lambda x: x["writes"]["p99Ms"])
        b1 = pick(lambda x: x["dc1"]["p99Ms"])
        b2 = pick(lambda x: x["dc2"]["p99Ms"])
        out["settings"][f"w{w}r{r}"] = {
            "w": w, "r": r, "overlap": r + w > 3,
            "write": {**bw["writes"], "round": bw["round"]}, "readDc1": {**b1["dc1"], "round": b1["round"]},
            "readDc2": {**b2["dc2"], "round": b2["round"]},
            "staleDc1": sum(x["dc1"]["stale"] for x in runs), "staleDc2": sum(x["dc2"]["stale"] for x in runs),
            "readsDc1": sum(x["dc1"]["attempts"] - x["dc1"]["refused"] for x in runs),
            "readsDc2": sum(x["dc2"]["attempts"] - x["dc2"]["refused"] for x in runs),
            "writesAll": sum(x["writes"]["attempts"] for x in runs),
            "refused": sum(x["writes"]["refused"] + x["dc1"]["refused"] + x["dc2"]["refused"] for x in runs),
            "every": [{"round": x["round"], "writeP99Ms": x["writes"]["p99Ms"], "writeMedMs": x["writes"]["medMs"],
                       "dc1P99Ms": x["dc1"]["p99Ms"], "dc2P99Ms": x["dc2"]["p99Ms"], "dc2MedMs": x["dc2"]["medMs"],
                       "staleDc1": x["dc1"]["stale"], "staleDc2": x["dc2"]["stale"]} for x in runs]}
    s = out["settings"]["w1r1"]
    out["computed"] = {"staleDc2Pct11": r2(100 * s["staleDc2"] / max(1, s["readsDc2"]), 1)}
    return out


# ---------------------------------------------------------------- our store: kv-c cut off
def quorum_cut() -> dict:
    out = {"settings": CUT, "rounds": CUT_ROUNDS, "modes": {}}
    for w, r in SETTINGS:
        runs = []
        for n in range(1, CUT_ROUNDS + 1):
            name = f"quorum/cut/round-{n}/w{w}r{r}"
            tc, th = cut_times(name, "hld17-kv-c-1")
            during = quorum_run(name, (tc, th - CUT_EDGE_S))
            runs.append({"round": n, "cutS": r2(th - tc), "countedS": r2(th - CUT_EDGE_S - tc), **during})
        pooled = {}
        for side in ("dc1", "dc2"):
            ws = f"writes{side.upper()}"
            pooled[side] = {"writes": sum(x[ws]["attempts"] for x in runs),
                            "writesRefused": sum(x[ws]["refused"] for x in runs),
                            "reads": sum(x[side]["attempts"] for x in runs),
                            "readsRefused": sum(x[side]["refused"] for x in runs),
                            "stale": sum(x[side]["stale"] for x in runs)}
            p = pooled[side]
            p["writesOk"], p["readsOk"] = p["writes"] - p["writesRefused"], p["reads"] - p["readsRefused"]
            p["writesState"] = "all" if p["writesRefused"] == 0 else ("none" if p["writesOk"] == 0 else "some")
            p["readsState"] = "all" if p["readsRefused"] == 0 else ("none" if p["readsOk"] == 0 else "some")
        out["modes"][f"w{w}r{r}"] = {"w": w, "r": r, "pooled": pooled, "every": runs}
    p = out["modes"]["w1r1"]["pooled"]
    out["computed"] = {"stalePct11": r2(100 * (p["dc1"]["stale"] + p["dc2"]["stale"]) / (p["dc1"]["readsOk"] + p["dc2"]["readsOk"]), 1)}
    return out


# ---------------------------------------------------------------- the change request: bookings
def bookings_run(name: str, store: str) -> dict:
    d = load(f"{name}.json")
    container = "hld17-kv-c-1" if store == "kv" else "hld17-etcd3-1"
    tc, th = cut_times(name, container)
    att = d["attempts"]
    phase_of = lambda t: "before" if t < tc else ("during" if t < th - BOOK_EDGE_S else "after")  # noqa: E731
    counts: dict = {}
    for x in att:
        k = (x["side"], phase_of(x["t"]), x["result"])
        counts[k] = counts.get(k, 0) + 1
    table = {f"{s}.{p}.{res}": counts.get((s, p, res), 0) for s in ("dc1", "dc2") for p in ("before", "during", "after")
             for res in ("booked", "taken", "refused")}
    conflicts, examples = [], []
    for slot, versions in d["final"].items():
        vs = [v for v in versions if (v.get("value") if isinstance(v, dict) else v)] if isinstance(versions, list) else []
        if len(vs) > 1:
            conflicts.append(slot)
            if len(examples) < 2:
                examples.append({"slot": slot, "versions": vs})
    told_booked = {(x["side"], x["slot"]) for x in att if x["result"] == "booked"}
    refused_but_stored = []
    for x in att:
        if x["result"] != "refused":
            continue
        vs = d["final"].get(x["slot"]) or []
        holders = [(v.get("value") or {}).get("by") if isinstance(v, dict) else v for v in vs]
        if x["side"] in holders and (x["side"], x["slot"]) not in told_booked:
            refused_but_stored.append(x["slot"])
    refused_ms = [x["ms"] for x in att if x["result"] == "refused"]
    # the grid: per slot (in slot order) who holds it at the end (dc1 / dc2 / both / none), and when each side's
    # booking was made, refused or found taken (s from the start)
    holders_of = {}
    for slot, vs in d["final"].items():
        vs = vs if isinstance(vs, list) else []
        by = sorted({((v.get("value") or {}).get("by") if isinstance(v, dict) else v) for v in vs} - {None})
        holders_of[slot] = "both" if len(by) > 1 else (by[0] if by else "none")
    cells = []
    for i, slot in enumerate(d["slots"]):
        mine = {x["side"]: x for x in att if x["slot"] == slot}
        cells.append({"i": i, "slot": slot, "holder": holders_of.get(slot, "none"),
                      **{side: [r2(mine[side]["t"] - d["startAt"], 3), mine[side]["result"]] for side in mine}})
    return {"cutAtS": r2(tc - d["startAt"]), "cutS": r2(th - tc), "healAtS": r2(th - d["startAt"]),
            "seconds": r2(max(x["t"] for x in att) - d["startAt"], 2), "table": table, "cells": cells,
            "booked": sum(1 for x in att if x["result"] == "booked"),
            "bookedDuring": sum(1 for x in att if x["result"] == "booked" and phase_of(x["t"]) == "during"),
            "refused": sum(1 for x in att if x["result"] == "refused"),
            "refusedDuring": sum(1 for x in att if x["result"] == "refused" and phase_of(x["t"]) == "during"),
            "refusedMedMs": r2(pct(refused_ms, 50), 1), "conflicts": len(conflicts), "conflictSlots": conflicts,
            "examples": examples, "refusedButStored": refused_but_stored,
            "slotsBookedOnce": sum(1 for v in d["final"].values() if isinstance(v, list) and len(v) == 1)}


def bookings() -> dict:
    out = {"slots": 120, "everyS": 0.25, "gapS": 0.3, "cut": BOOKING_CUT, "rounds": BOOKING_ROUNDS, "modes": {}}
    for mode, (store, w, r) in BOOKING_MODES.items():
        runs = [{"round": n, **bookings_run(f"bookings/round-{n}/{mode}", store)} for n in range(1, BOOKING_ROUNDS + 1)]
        # the round shown in full: the middle one by its headline count (AP: rooms booked twice; else: refusals)
        key = "conflicts" if mode == "ap" else "refusedDuring"
        show = sorted(runs, key=lambda x: (x[key], x["round"]))[len(runs) // 2]
        light = [{k: v for k, v in x.items() if k not in ("cells", "examples", "conflictSlots")} for x in runs]
        out["modes"][mode] = {"store": store, "w": w, "r": r, "every": light, "show": show, "shownRound": show["round"],
                              "conflicts": spread([x["conflicts"] for x in runs]),
                              "refusedDuring": spread([x["refusedDuring"] for x in runs]),
                              "bookedDuring": spread([x["bookedDuring"] for x in runs]),
                              "refusedButStored": sum(len(x["refusedButStored"]) for x in runs)}
    ap = out["modes"]["ap"]["show"]
    out["modes"]["ap"]["show"]["example"] = ap["examples"][0] if ap["examples"] else None
    return out


def functions(path: Path, *names: str) -> dict:
    """The real lines of these top-level functions / constants, by name, for the code cards."""
    src = path.read_text(encoding="utf-8")
    lines = src.split("\n")
    out = {}
    for node in ast.parse(src).body:
        name = getattr(node, "name", None) or (getattr(node.targets[0], "id", None) if isinstance(node, ast.Assign) else None)
        if name in names:
            out[name] = lines[node.lineno - 1:node.end_lineno]
        if isinstance(node, ast.ClassDef):                 # methods, as Class.method
            for m in node.body:
                if f"{node.name}.{getattr(m, 'name', '')}" in names:
                    out[f"{node.name}.{m.name}"] = [l[4:] for l in lines[m.lineno - 1:m.end_lineno]]
    missing = set(names) - set(out)
    if missing:
        raise SystemExit(f"not found in {path.name}: {missing}")
    return out


QUOTES = {  # verbatim from the primary sources in ../sources.md (read 2026-12-24)
    "brewer2000": {"text": "Theorem: You can have at most two of these properties for any shared-data system",
                   "rows": ["Consistency", "Availability", "Tolerance to network Partitions"],
                   "source": "Brewer, Towards Robust Distributed Systems, PODC keynote, 2000 (slide \"The CAP Theorem\")"},
    "brewer2000Minority": {"text": "Make minority partitions unavailable",
                           "source": "Brewer, PODC keynote, 2000 (slide \"Forfeit Availability\")"},
    "glTheorem": {"text": "It is impossible in the asynchronous network model to implement a read/write data object "
                          "that guarantees the following properties:",
                  "rows": ["Availability", "Atomic consistency"],
                  "source": "Gilbert & Lynch, Brewer's Conjecture and the Feasibility of Consistent, Available, "
                            "Partition-Tolerant Web Services, SIGACT News 2002, §3.1"},
    "glLost": {"text": "in all fair executions (including those in which messages are lost).",
               "source": "Gilbert & Lynch, SIGACT News 2002, §3.1"},
    "glAvailable": {"text": "every request received by a non-failing node in the system must result in a response.",
                    "source": "Gilbert & Lynch, SIGACT News 2002, §2.2"},
    "glConsistent": {"text": "any read operation that begins after a write operation completes must return that value, "
                             "or the result of a later write operation.",
                     "source": "Gilbert & Lynch, SIGACT News 2002, §2.1"},
    "glPartition": {"text": "the network will be allowed to lose arbitrarily many messages sent from one node to another.",
                    "source": "Gilbert & Lynch, SIGACT News 2002, §2.3"},
    "brewer2012Misleading": {"text": "The \"2 of 3\" formulation was always misleading because it tended to "
                                     "oversimplify the tensions among properties.",
                             "source": "Brewer, CAP Twelve Years Later: How the \"Rules\" Have Changed, IEEE Computer 2012"},
    "brewer2012Rare": {"text": "First, because partitions are rare, there is little reason to forfeit C or A when the "
                               "system is not partitioned.",
                       "source": "Brewer, IEEE Computer 2012"},
    "brewer2012PerOp": {"text": "the choice can change according to the operation or even the specific data or user "
                                "involved.",
                        "source": "Brewer, IEEE Computer 2012"},
    "brewer2012TimeBound": {"text": "Thus, pragmatically, a partition is a time bound on communication.",
                            "source": "Brewer, IEEE Computer 2012"},
    "brewer2012Compensate": {"text": "there must be compensation for the mistakes made during partition mode.",
                             "source": "Brewer, IEEE Computer 2012"},
    "abadiPacelcP": {"text": "if there is a partition (P), how does the system trade off availability and consistency "
                             "(A and C);",
                     "source": "Abadi, Consistency Tradeoffs in Modern Distributed Database System Design, IEEE "
                               "Computer 2012, p. 41"},
    "abadiPacelcE": {"text": "else (E), when the system is running normally in the absence of partitions, how does the "
                             "system trade off latency (L) and consistency (C)?",
                     "source": "Abadi, IEEE Computer 2012, p. 41"},
    "abadiAlways": {"text": "Ignoring the consistency/latency tradeoff of replicated systems is a major oversight, as it "
                            "is present at all times during system operation,",
                    "source": "Abadi, IEEE Computer 2012, p. 41"},
    "abadiPaEl": {"text": "The default versions of Dynamo, Cassandra, and Riak are PA/EL systems:",
                  "source": "Abadi, IEEE Computer 2012, p. 42"},
    "abadiPcEc": {"text": "BigTable and related systems such as HBase are also PC/EC.",
                  "source": "Abadi, IEEE Computer 2012, p. 42"},
    "dynamoQuorum": {"text": "Setting R and W such that R + W > N yields a quorum-like system.",
                     "source": "DeCandia et al., Dynamo, SOSP 2007, §4.5"},
    "dynamoGet": {"text": "the coordinator requests all existing versions of data for that key from the N highest-ranked "
                          "reachable nodes in the preference list for that key,",
                  "source": "DeCandia et al., Dynamo, SOSP 2007, §4.5"},
    "dynamoGetR": {"text": "and then waits for R responses before returning the result to the client.",
                   "source": "DeCandia et al., Dynamo, SOSP 2007, §4.5"},
    "dynamo322": {"text": "The common (N,R,W) configuration used by several instances of Dynamo is (3,2,2).",
                  "source": "DeCandia et al., Dynamo, SOSP 2007, §6"},
    "dynamoClocks": {"text": "Dynamo uses vector clocks [12] in order to capture causality between different versions "
                             "of the same object.",
                     "source": "DeCandia et al., Dynamo, SOSP 2007, §4.4"},
    "dynamoReconcile": {"text": "the client must perform the reconciliation in order to collapse multiple branches of "
                                "data evolution back into one (semantic reconciliation).",
                        "source": "DeCandia et al., Dynamo, SOSP 2007, §4.4"},
    "dynamoWriteable": {"text": "Dynamo targets the design space of an \"always writeable\" data store (i.e., a data "
                                "store that is highly available for writes).",
                        "source": "DeCandia et al., Dynamo, SOSP 2007, §2.3"},
    "dynamoCart": {"text": "the shopping cart service must allow customers to add and remove items from their shopping "
                           "cart even amidst network and server failures.",
                   "source": "DeCandia et al., Dynamo, SOSP 2007, §2.3"},
    "etcdLinearizable": {"text": "etcd ensures linearizability for all other operations by default.",
                         "source": "etcd v3.7 docs, API guarantees"},
    "etcdSerializable": {"text": "a serializable range request is served locally without needing to reach consensus "
                                 "with other nodes in the cluster.",
                         "source": "etcd v3.7 docs, etcd API (Range)"},
    "etcdctlConsistency": {"text": "consistency -- Linearizable(l) or Serializable(s), defaults to Linearizable(l).",
                           "source": "etcd, etcdctl/README.md (GET options)"},
    "etcdMajority": {"text": "An etcd cluster needs a majority of nodes, a quorum, to agree on updates to the cluster "
                             "state.",
                     "source": "etcd v3.7 docs, FAQ"},
    "etcdOdd": {"text": "during a network partition, an odd number of members guarantees that there will always be a "
                        "majority partition that can continue to operate",
                "source": "etcd v3.7 docs, FAQ"},
    "etcdHeartbeat": {"text": "By default, etcd uses a 100ms heartbeat interval.", "source": "etcd v3.7 docs, Tuning"},
    "etcdElection": {"text": "By default, etcd uses a 1000ms election timeout.", "source": "etcd v3.7 docs, Tuning"},
    "etcdReqTimeout": {"text": "5s for queue waiting, computation and disk IO delay",
                       "then": "+ 2 * election timeout for possible leader election",
                       "source": "etcd v3.7.5 source, server/config/config.go, ServerConfig.ReqTimeout (comments)"},
    "etcdConnTimeout": {"text": "A 5 seconds timeout is good enough for recycling bad connections.",
                        "source": "etcd v3.7.5 source, server/etcdserver/api/rafthttp/peer.go (comment on ConnReadTimeout / "
                                  "ConnWriteTimeout)"},
    "herlihyWing": {"text": "Linearizability provides the illusion that each operation applied by concurrent processes "
                            "takes effect instantaneously at some point between its invocation and its response,",
                    "source": "Herlihy & Wing, Linearizability, ACM TOPLAS 1990, abstract"},
    "vogelsEventual": {"text": "the storage system guarantees that if no new updates are made to the object, eventually "
                               "all accesses will return the last updated value.",
                       "source": "Vogels, Eventually Consistent - Revisited, 2008 (CACM 2009)"},
    "vogelsCausal": {"text": "If process A has communicated to process B that it has updated a data item,",
                     "then": "a subsequent access by process B will return the updated value,",
                     "source": "Vogels, Eventually Consistent - Revisited, 2008"},
    "vogelsRyw": {"text": "process A, after it has updated a data item, always accesses the updated value and will never "
                          "see an older value.",
                  "source": "Vogels, Eventually Consistent - Revisited, 2008"},
    "vogelsQuorum": {"text": "If W+R > N, then the write set and the read set always overlap and one can guarantee "
                             "strong consistency.",
                     "source": "Vogels, Eventually Consistent - Revisited, 2008"},
    "terryRyw": {"text": "Read Your Writes - read operations reflect previous writes.",
                 "source": "Terry et al., Session Guarantees for Weakly Consistent Replicated Data, PDIS 1994, §1"},
}


FIELDS = """
The fields (times in ms unless named S = seconds; "fastest round by p99" = of the interleaved rounds, the one with the
lowest p99, since a pause on the laptop only ever adds delay; every round is kept in `every` / `rounds`; counts are
pooled over all rounds). The partitions are real: `docker network disconnect hld17_wan <node>`; cut and heal times
are Docker's own event timestamps (`docker events`), on the same clock as the drivers' measurements.
environment       the laptop, Docker, etcd and Python versions, the store's added delay (runs/environment.txt)
setup             wanDelayMs (added one way between dc1 and dc2, our store only), replicaTimeoutMs, n (3 copies),
                  keys, writesPerSecond (from dc1), readsPerSecondPerDc, etcdClientTimeoutS
etcd.follower     etcd3 (a follower, alone in dc2) cut off for `settings.heal - settings.cut` s, `rounds` (3);
                  minorWriters (dc2's writers through etcd3); show = the fastest round by dc1's write p99 during the
                  cut (`best`): cutAtS / cutS / healAtS; majorWrite.before / .during {count, medMs, p99Ms, maxMs}
                  (dc1's writes through etcd1), failedDuring; minorWrite / minorLin (through etcd3, begun during the
                  cut): attempts, failed, ok, answeredDuringCut, failMs[], failMedMs, errors[] (etcd's own error
                  text); minorSer (serializable reads through etcd3 during the cut): reads, answered, stale (older
                  than the newest write acknowledged when the read began), stalePct, maxBehind (versions), medMs;
                  beforeCut {linMs, serMs}; minorProbe / majorProbe {attempts, failed} (fresh writes every 100 ms, 1 s
                  timeout, during the cut); afterHeal {firstWriteOkS (the first probe through etcd3 begun after the
                  heal answered OK, s after the heal), caughtUpS (first fresh serializable read after the heal),
                  writesPendingAtHeal[]}; timeline[] (0.5 s slices: majorAcked, minorWriteOk/Failed,
                  minorLinOk/Failed, serFresh, serStale, serBehind); minorWriteBars[] / minorLinBars[] ([start s,
                  answered s, ok]), serDots[] ([s, fresh, behind]), minorProbeDots[] / majorProbeDots[] ([start s,
                  ok]); rounds[] (each round without those per-event lists); pooled.* (all rounds):
                  minorWriteAttempts, minorWriteFailed, minorWriteFailMedMs / Min / Max, minorLinAttempts,
                  minorLinFailed, minorAnsweredDuringCut, minorProbes / minorProbesFailed, majorProbes /
                  majorProbesFailed, serReads, serAnswered, serStale, serMaxBehind, majorWriteFailedDuring, caughtUpS
                  / firstWriteOkS {every, min, max}, pendingAtHeal / pendingAtHealFailed (writes through etcd3 still
                  waiting when the link came back)
etcd.leader       etcd3 is the leader when it's cut off, 5 rounds: rounds[] {newLeaderS (cut → a member of dc1
                  reports a new leader), newLeader, oldLeaderSteppedDownS (etcd3 stops naming itself leader),
                  writesBackS (cut → the first fresh dc1 write, a probe begun after the cut, acknowledged),
                  probesFailed, stuckWrites[] ([s after the cut it began, ms it waited, etcd's error]: dc1's steady
                  writer's write in flight at the cut), failedWrites, errors[], writeBefore / writeAfter, rejoinedS,
                  termBefore / termAfter}; newLeaderS / writesBackS / steppedDownS / rejoinedS {every, min, max},
                  newLeaderMedS, writesBackMedS, steppedDownMedS, stuckMs[]
else              our store, no partition: `seconds` s × `rounds` per setting, interleaved; settings.w1r1 / w2r2 /
                  w3r1 / w1r3: w, r, overlap (R + W > N), write / readDc1 / readDc2 {count, medMs, p99Ms, maxMs,
                  round: the fastest round by p99 for that column}, staleDc1 / staleDc2 (pooled), readsDc1 /
                  readsDc2, refused, every[]; computed.staleDc2Pct11 (stale share of dc2's reads at 1 / 1)
cut               our store with kv-c (dc2) cut off, dc2 also writing (keys k10-k19 through kv-c), `rounds` (2);
                  "during the cut" = requests begun from the cut to 1.2 s before the heal (`countedS`; later ones
                  can get through once the link is back):
                  modes.<setting>.pooled.dc1 / .dc2 {writes, writesRefused, writesOk, writesState, reads,
                  readsRefused, readsOk, readsState, stale} (state: all = every one answered, none = every one
                  refused, some), every[] (per round, incl. latencies and refusedMedMs); computed.stalePct11 (stale
                  share of all answered reads at 1 / 1, both sides)
bookings          the change request: 120 slots, each wanted once in dc1 and once in dc2 (`gapS` apart, a slot every
                  `everyS` s), dc2 cut off ("during" = begun from the cut to 0.2 s before the heal); modes ap (our
                  store, W 1 R 1) / quorum (W 2 R 2) / cp (etcd, create only if absent):
                  conflicts {every, min, max} (rooms booked twice: two concurrent versions at the end),
                  refusedDuring, bookedDuring, refusedButStored, shownRound, show (the middle round by its headline
                  count: cutAtS, cutS, healAtS, seconds, table {side.phase.result}, cells[] {i, slot, holder,
                  dc1 / dc2: [s, result]}, booked, refused, refusedMedMs, conflicts, conflictSlots[], examples[],
                  example (one double booking: its two versions and clocks)), every[] (each round, without cells
                  and examples)
code              the real lines (versions.py, node.py, etcdapi.py, bookings.py, run_experiments.py) by name
quotes            verbatim quotes with their sources (see ../sources.md)
"""


def setting(environment: list[str], prefix: str) -> str:
    return next(l.split(": ", 1)[1] for l in environment if l.startswith(prefix))


def main() -> None:
    from quorum import KEYS, READ_EVERY_S, READERS_PER_DC, WRITE_EVERY_S
    from etcd_cut import CLIENT_TIMEOUT_S
    environment = (RUNS / "environment.txt").read_text(encoding="utf-8").strip().split("\n")
    data = {
        "environment": environment,
        "setup": {"n": 3, "wanDelayMs": int(setting(environment, "kv WAN delay").split()[0]),
                  "replicaTimeoutMs": int(setting(environment, "kv replica timeout").split()[0]),
                  "keys": len(KEYS), "writesPerSecond": round(len(KEYS) / WRITE_EVERY_S),
                  "readsPerSecondPerDc": round(READERS_PER_DC / READ_EVERY_S), "etcdClientTimeoutS": CLIENT_TIMEOUT_S},
        "etcd": etcd(), "else": quorum_else(), "cut": quorum_cut(), "bookings": bookings(),
        "code": {**functions(HERE / "kvstore" / "versions.py", "descends", "compare", "newest"),
                 **functions(HERE / "kvstore" / "node.py", "call_replica", "ask_all", "coordinate_write",
                             "coordinate_read"),
                 **functions(HERE / "load" / "etcdapi.py", "Etcd.get", "Etcd.create_if_absent"),
                 **functions(HERE / "load" / "bookings.py", "book_kv", "book_etcd"),
                 **functions(HERE / "run_experiments.py", "cut", "heal")},
        "quotes": QUOTES,
    }
    s = ["HLD17 numbers (from runs/):", ""] + environment + [f"setup: {data['setup']}", ""]
    f = data["etcd"]["follower"]
    b = f["show"]
    s.append(f"etcd follower cut ({len(f['rounds'])} rounds; shown round {f['best']}, the fastest by dc1 write p99 during the cut): "
             f"cut at {b['cutAtS']} s for {b['cutS']} s")
    s.append(f"    dc1 writes before {b['majorWrite']['before']}, during {b['majorWrite']['during']}, failed during {b['majorWrite']['failedDuring']}")
    s.append(f"    pooled: {f['pooled']}")
    for r in f["rounds"]:
        s.append(f"    round {r['round']}: cut {r['cutS']} s; dc1 write during med {r['majorWrite']['during']['medMs']} p99 "
                 f"{r['majorWrite']['during']['p99Ms']}; dc2 writes {r['minorWrite']['failed']}/{r['minorWrite']['attempts']} failed "
                 f"(med {r['minorWrite']['failMedMs']} ms, {r['minorWrite']['errors']}); lin {r['minorLin']['failed']}/{r['minorLin']['attempts']} failed; "
                 f"ser {r['minorSer']}; before {r['beforeCut']}; after heal {r['afterHeal']['firstWriteOkS']} s / caught up "
                 f"{r['afterHeal']['caughtUpS']} s")
    l = data["etcd"]["leader"]
    s.append(f"etcd leader cut: new leader after {l['newLeaderS']} s (median {l['newLeaderMedS']}), dc1 writes back {l['writesBackS']} "
             f"(median {l['writesBackMedS']}), stuck writes waited {l['stuckMs']} ms")
    for r in l["rounds"]:
        s.append(f"    round {r['round']}: new {r['newLeader']} after {r['newLeaderS']} s, old stepped down {r['oldLeaderSteppedDownS']} s, "
                 f"dc1 writes back {r['writesBackS']} s (probes failed {r['probesFailed']}), stuck {r['stuckWrites']}, "
                 f"terms {r['termBefore']} -> {r['termAfter']}, rejoined {r['rejoinedS']} s")
    s.append("")
    e = data["else"]
    for k, x in e["settings"].items():
        s.append(f"else {k}: write med {x['write']['medMs']} p99 {x['write']['p99Ms']} (round {x['write']['round']}); "
                 f"dc1 read med {x['readDc1']['medMs']} p99 {x['readDc1']['p99Ms']}; dc2 read med {x['readDc2']['medMs']} "
                 f"p99 {x['readDc2']['p99Ms']}; stale dc1 {x['staleDc1']}/{x['readsDc1']}, dc2 {x['staleDc2']}/{x['readsDc2']}; "
                 f"refused {x['refused']}")
        for v in x["every"]:
            s.append(f"    {v}")
    s.append(f"computed: {e['computed']}")
    s.append("")
    for k, m in data["cut"]["modes"].items():
        s.append(f"cut {k}: dc1 {m['pooled']['dc1']}")
        s.append(f"        dc2 {m['pooled']['dc2']}")
        for v in m["every"]:
            s.append(f"    round {v['round']}: cut {v['cutS']} s, writes refused med {v['writes']['refusedMedMs']} ms")
    s.append("")
    for k, m in data["bookings"]["modes"].items():
        sh = m["show"]
        s.append(f"bookings {k}: conflicts {m['conflicts']}, refused during {m['refusedDuring']}, booked during {m['bookedDuring']}, "
                 f"refused but stored {m['refusedButStored']}; shown round {m['shownRound']}: cut at {sh['cutAtS']} s for {sh['cutS']} s, "
                 f"booked {sh['booked']}, refused {sh['refused']} (med {sh['refusedMedMs']} ms)")
        s.append(f"    table {sh['table']}")
        if sh.get("example"):
            s.append(f"    example {sh['example']}")
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))

    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld17-cap-pacelc-and-consistency-models/code/make_hld17_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n"
        + "".join(f"// {line}\n" if line else "//\n" for line in FIELDS.strip("\n").split("\n")) + "\n"
        f"export const HLD17 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
