"""Versions: which write came after which, and which ones happened at the same time.

Every value in the store carries a version vector (a "clock"): one counter per node that coordinated a write in its
history, e.g. {"a": 7, "c": 2}. Dynamo calls these vector clocks (DeCandia et al., SOSP 2007, section 4.4).

    compare({"a": 2}, {"a": 1})          -> "after"        the first has seen everything the second has, and more
    compare({"a": 1}, {"a": 1, "c": 1})  -> "before"
    compare({"a": 2}, {"c": 1})          -> "concurrent"   neither saw the other: two writes made apart (a conflict)

A node never decides a conflict by itself: it keeps both versions ("siblings") and a reader sees them all.
"""
from typing import Any, TypedDict

Clock = dict[str, int]


class Version(TypedDict):
    value: Any
    clock: Clock


def descends(a: Clock, b: Clock) -> bool:
    """True if a has seen everything b has (every counter in a is at least b's)."""
    return all(a.get(node, 0) >= count for node, count in b.items())


def compare(a: Clock, b: Clock) -> str:
    """'same', 'after' (a is newer), 'before' (a is older) or 'concurrent' (neither saw the other)."""
    a_has_b, b_has_a = descends(a, b), descends(b, a)
    if a_has_b and b_has_a:
        return "same"
    if a_has_b:
        return "after"
    if b_has_a:
        return "before"
    return "concurrent"


def merge(*clocks: Clock) -> Clock:
    """The smallest clock that has seen all of these: the highest counter per node."""
    out: Clock = {}
    for clock in clocks:
        for node, count in clock.items():
            out[node] = max(out.get(node, 0), count)
    return out


def newest(versions: list[Version]) -> list[Version]:
    """Drop every version that another one has already seen. What's left is the latest value, or, if writes were
    concurrent, all of them (siblings)."""
    keep: list[Version] = []
    for v in versions:
        if any(compare(k["clock"], v["clock"]) in ("after", "same") for k in keep):
            continue                                      # already have it, or something newer
        keep = [k for k in keep if compare(v["clock"], k["clock"]) != "after"]
        keep.append(v)
    return keep
