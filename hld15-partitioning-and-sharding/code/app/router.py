"""HLD15's router: the app's code that decides which shard holds a booking. Every query goes through it.

The bookings table is the same on every shard (db/shard.sql); only the router knows who lives where.
Ways to decide (a "strategy"):
    one        everything on one database (shard 1 alone), the starting point
    range      range partitioning: each shard holds three months of bookings, by the booking's day
    hash       hash partitioning: a stable hash (MD5) of the customer, modulo the number of shards
    directory  a lookup table that names every customer's shard (the big customer gets a shard of its own)
    split      hash by customer, except the big customer, which is split by room across every shard
    booking    a hash of the booking's own ID (to compare shard keys: even, but nothing stays together)
"""
import hashlib
from datetime import date, timedelta

SHARDS = 4                  # shard numbers are 0-3 here; on screen and in compose.yaml they are shard-1 … shard-4
BIG = 1                     # the big customer (the change request: one customer is 40 % of all traffic)


def stable_hash(key: str) -> int:
    """MD5 of the key's text, as a number: the same on every app server and in every run.
    (Python's own hash() of a string changes from process to process, so it can't pick a shard.)"""
    return int.from_bytes(hashlib.md5(key.encode()).digest()[:8], "big")


def by_hash(customer: int, shards: int = SHARDS) -> int:
    return stable_hash(f"customer-{customer}") % shards


# Range partitioning by the booking's day: shard i holds the days from STARTS[i] until the next start.
STARTS = [date(2026, 1, 1), date(2026, 4, 1), date(2026, 7, 1), date(2026, 10, 1)]


def by_range(day: date) -> int:
    for shard in reversed(range(len(STARTS))):
        if day >= STARTS[shard]:
            return shard
    raise ValueError(f"no shard holds {day}")


def by_booking(booking_id: int, shards: int = SHARDS) -> int:
    return stable_hash(f"booking-{booking_id}") % shards


def by_room(customer: int, room: int) -> int:
    """The big customer split by room: its rooms spread over every shard. One room's bookings stay together."""
    if customer == BIG:
        return stable_hash(f"customer-{customer}-room-{room}") % SHARDS
    return by_hash(customer)


def isolating_directory(customers, load) -> dict[int, int]:
    """A directory (customer -> shard) that leaves the big customer where the hash put it, alone: the customers that
    shared its shard move to the other three, biggest first, each to the one with the least load so far
    (`load(customer)`: its usual share of the traffic). Everyone else stays put."""
    home = by_hash(BIG)
    table = {c: by_hash(c) for c in customers}
    room = {s: sum(load(c) for c in customers if table[c] == s) for s in range(SHARDS) if s != home}
    for c in sorted((c for c in customers if c != BIG and table[c] == home), key=load, reverse=True):
        table[c] = min(room, key=room.get)
        room[table[c]] += load(c)
    return table


class Router:
    """Where a booking is written, where one room's day is read, which shards hold a company's week."""

    def __init__(self, strategy: str, customers=range(1, 1001)):
        self.strategy = strategy
        self.directory = {}
        if strategy == "directory":
            from traffic import shares          # the directory is built from each customer's usual traffic
            usual = shares("base")
            self.directory = isolating_directory(customers, lambda c: usual[c - 1])

    def for_booking(self, customer: int, room: int, day: date, booking_id: int) -> int:
        """The one shard that stores this booking."""
        match self.strategy:
            case "one": return 0
            case "range": return by_range(day)
            case "hash": return by_hash(customer)
            case "directory": return self.directory[customer]
            case "split": return by_room(customer, room)
            case "booking": return by_booking(booking_id)
        raise ValueError(self.strategy)

    def for_room_day(self, customer: int, room: int, day: date) -> list[int]:
        """The shards to ask for one room's bookings on one day."""
        if self.strategy == "booking":
            return list(range(SHARDS))          # the booking's ID isn't known yet: ask every shard
        return [self.for_booking(customer, room, day, 0)]

    def for_week(self, customer: int, start: date) -> list[int]:
        """The shards to ask for a company's bookings in the 7 days from `start`."""
        match self.strategy:
            case "range": return sorted({by_range(start + timedelta(d)) for d in range(7)})
            case "booking": return list(range(SHARDS))
            case "split" if customer == BIG: return list(range(SHARDS))
        return [self.for_booking(customer, 0, start, 0)]
