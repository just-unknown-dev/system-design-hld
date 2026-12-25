"""Who uses the booking service, and how much: 1,000 companies (customers), a few big and most small.

    base   a Zipf shape (s = 0.8): customer n's share of the traffic is proportional to 1 / n^0.8
    skew   the change request: customer 1 (router.BIG) grows to 40 % of all traffic; the other 999 keep their
           shares of the remaining 60 %

The bookings already in the database follow the same shape (seed.py loads them), and the load driver picks each
request's customer from it (driver.py). Every random choice is seeded.
"""
import bisect
import random
from datetime import date, datetime, timedelta

from router import BIG

CUSTOMERS = 1000
ZIPF_S = 0.8
BIG_SHARE = 0.40
BIG_ROOMS = 2000                       # the big company has 2,000 rooms; the others 4 to a few hundred
TODAY = date(2026, 11, 2)              # "today" in the runs (a Monday): new bookings are for the next 14 days
NEW_DAYS = 14
HISTORY_FROM, HISTORY_TO = date(2026, 1, 1), date(2026, 11, 30)   # days of the bookings already made
SLOTS, SLOT_MIN, FIRST_HOUR = 24, 30, 8                           # 30-minute bookings, 08:00-20:00


def shares(traffic: str) -> list[float]:
    """Each customer's share of all traffic (index 0 = customer 1); they add up to 1."""
    w = [1 / n ** ZIPF_S for n in range(1, CUSTOMERS + 1)]
    if traffic == "skew":
        rest = sum(w) - w[BIG - 1]
        w[BIG - 1] = rest * BIG_SHARE / (1 - BIG_SHARE)
    elif traffic != "base":
        raise ValueError(traffic)
    total = sum(w)
    return [x / total for x in w]


def rooms(customer: int) -> int:
    """How many rooms a company has: about one per 0.01 % of the base traffic, at least 4."""
    if customer == BIG:
        return BIG_ROOMS
    return max(4, round(shares("base")[customer - 1] * 10_000))


ROOMS = [rooms(c) for c in range(1, CUSTOMERS + 1)]


def during(day: date, slot: int) -> tuple[datetime, datetime]:
    start = datetime.combine(day, datetime.min.time()) + timedelta(hours=FIRST_HOUR, minutes=slot * SLOT_MIN)
    return start, start + timedelta(minutes=SLOT_MIN)


class Traffic:
    """Seeded random requests in the shape of one traffic mix."""

    def __init__(self, traffic: str, seed: int):
        self.rng = random.Random(seed)
        acc, self.cum = 0.0, []
        for s in shares(traffic):
            acc += s
            self.cum.append(acc)

    def customer(self) -> int:
        return min(bisect.bisect_left(self.cum, self.rng.random() * self.cum[-1]), CUSTOMERS - 1) + 1

    def room(self, customer: int) -> int:
        return self.rng.randrange(ROOMS[customer - 1])

    def new_day(self) -> date:
        return TODAY + timedelta(self.rng.randrange(NEW_DAYS))

    def slot(self) -> int:
        return self.rng.randrange(SLOTS)

    def person(self, customer: int) -> str:
        return f"u{self.rng.randrange(10_000)}@c{customer}.example"


def history(traffic: str, count: int = 200_000, seed: int = 15) -> list[tuple]:
    """The bookings already made, the same every time: (id, customer, room, day, slot, booked_by).
    Days are spread over HISTORY_FROM..HISTORY_TO; no two bookings of one room overlap."""
    t = Traffic(traffic, seed)
    span = (HISTORY_TO - HISTORY_FROM).days
    taken, out = set(), []
    while len(out) < count:
        c = t.customer()
        r, day, slot = t.room(c), HISTORY_FROM + timedelta(t.rng.randrange(span)), t.slot()
        if (c, r, day, slot) in taken:
            continue
        taken.add((c, r, day, slot))
        out.append((len(out) + 1, c, r, day, slot, t.person(c)))
    return out
