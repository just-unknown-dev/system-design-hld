"""HLD05: the same booking data as GraphQL (graphql-core). The client sends one query that names exactly the fields
its screen needs, and gets back exactly those.

Room.bookings can be resolved two ways (POST /graphql?loader=naive or ?loader=batched):
    naive    one SQL query per room: a list of 10 rooms costs 1 + 10 queries (the "N + 1" problem)
    batched  a DataLoader: every room asks for its bookings, the loader waits until all of them have asked, then
             fetches them all in one query: 1 + 1
"""
import asyncio
from datetime import datetime

from graphql import build_schema, graphql

from db import COLUMNS, Pool

SDL = '''
type Query {
  "The rooms, by name."
  rooms(first: Int = 10): [Room!]!
  room(name: String!): Room
}

type Room {
  name: String!
  capacity: Int!
  "The room's bookings from a moment on, in time order."
  bookings(from: String!, first: Int = 3): [Booking!]!
}

type Booking {
  id: ID!
  title: String!
  start: String!
  end: String!
  bookedBy: String!
}
'''
schema = build_schema(SDL)

ONE_ROOM = f"""SELECT {COLUMNS} FROM bookings AS b
WHERE b.room_name = %s AND lower(b.during) >= %s ORDER BY lower(b.during) LIMIT %s"""

MANY_ROOMS = f"""SELECT r.name, {COLUMNS}
FROM unnest(%s::text[]) AS r(name)
CROSS JOIN LATERAL (
    SELECT * FROM bookings
    WHERE room_name = r.name AND lower(during) >= %s
    ORDER BY lower(during) LIMIT %s
) AS b"""


def as_graphql(row) -> dict:
    id_, room, title, start, end, booked_by, created_at = row
    return {"id": id_, "title": title, "start": start.isoformat(), "end": end.isoformat(), "bookedBy": booked_by}


def resolve_rooms(_, info, first: int) -> list[dict]:
    with info.context["pool"].conn() as db:
        rows = db.execute("SELECT name, capacity FROM rooms ORDER BY name LIMIT %s", (first,)).fetchall()
    return [{"name": n, "capacity": c} for n, c in rows]


def resolve_room(_, info, name: str) -> dict | None:
    with info.context["pool"].conn() as db:
        row = db.execute("SELECT name, capacity FROM rooms WHERE name = %s", (name,)).fetchone()
    return {"name": row[0], "capacity": row[1]} if row else None


def resolve_bookings(room: dict, info, first: int, **args):
    start = datetime.fromisoformat(args["from"])
    loader = info.context["loader"]
    if loader:  # batched: ask the loader, which answers every room at once
        return loader.load(room["name"], start, first)
    with info.context["pool"].conn() as db:  # naive: one query for this room, right now
        return [as_graphql(r) for r in db.execute(ONE_ROOM, (room["name"], start, first)).fetchall()]


class BookingsLoader:
    """A tiny DataLoader. load() hands back a future at once; when every resolver of this step has asked (the event
    loop's next turn), dispatch() runs ONE query for all the rooms and fills in every future."""

    def __init__(self, pool: Pool) -> None:
        self.pool = pool
        self.waiting: dict[tuple, asyncio.Future] = {}

    def load(self, room: str, start: datetime, first: int) -> asyncio.Future:
        loop = asyncio.get_running_loop()
        if not self.waiting:
            loop.call_soon(self.dispatch)  # runs after the other rooms' resolvers have asked too
        return self.waiting.setdefault((room, start, first), loop.create_future())

    def dispatch(self) -> None:
        batch, self.waiting = self.waiting, {}
        found: dict[tuple, list[dict]] = {key: [] for key in batch}
        groups: dict[tuple, list[str]] = {}
        for room, start, first in batch:
            groups.setdefault((start, first), []).append(room)
        with self.pool.conn() as db:
            for (start, first), rooms in groups.items():  # one query (all rooms ask the same `from` and `first`)
                for name, *row in db.execute(MANY_ROOMS, (rooms, start, first)).fetchall():
                    found[(name, start, first)].append(as_graphql(row))
        for key, future in batch.items():
            future.set_result(found[key])


schema.query_type.fields["rooms"].resolve = resolve_rooms
schema.query_type.fields["room"].resolve = resolve_room
schema.get_type("Room").fields["bookings"].resolve = resolve_bookings


def execute(pool: Pool, query: str, variables: dict | None, batched: bool) -> dict:
    """Run one GraphQL request; returns {"data": …} (and "errors" if any), the GraphQL response."""
    async def run():
        context = {"pool": pool, "loader": BookingsLoader(pool) if batched else None}
        return await graphql(schema, query, variable_values=variables, context_value=context)
    result = asyncio.run(run())
    out: dict = {"data": result.data}
    if result.errors:
        out["errors"] = [e.formatted for e in result.errors]
    return out
