"""HLD05: one phone screen, two API styles. The screen lists 10 rooms, each with the titles of its next 3 bookings.

REST      GET /v1/rooms?limit=10, then GET /v1/rooms/{room}/bookings?from=…&limit=3 for each room: 1 + 10 requests,
          each answer a whole resource (every field of every booking)
GraphQL   one POST /graphql with a query that names exactly the fields the screen shows
Counted: requests, bytes (bodies, and on the wire through the counting proxy, headers and all), and the SQL queries
Postgres ran (pg_stat_statements, Postgres's own count), for REST, GraphQL with naive resolvers (one query per room)
and GraphQL with a DataLoader (one query for all the rooms). All three must show the same screen.
    python screen.py
"""
import http.client
import json
import time

from common import db, now, proxy, save

FROM, ROOMS, NEXT = "2026-12-14T09:00", 10, 3
QUERY = """{
  rooms(first: 10) {
    name
    bookings(from: "2026-12-14T09:00", first: 3) {
      title
    }
  }
}"""


def sql_reset() -> None:
    with db() as d:
        d.execute("SELECT pg_stat_statements_reset()")


def sql_count() -> tuple[int, list]:
    """The SELECTs Postgres ran since the reset (not counting this question itself)."""
    with db() as d:
        rows = d.execute("SELECT calls, regexp_replace(query, '\\s+', ' ', 'g') FROM pg_stat_statements"
                         " WHERE ltrim(query, E' \t\n\r') ILIKE %s AND query NOT ILIKE %s ORDER BY calls DESC",
                         ("select%", "%pg_stat_statements%")).fetchall()
    return sum(r[0] for r in rows), [{"calls": c, "query": q} for c, q in rows]


class Metered:
    """One kept-open connection through the counting proxy, recording every request and answer."""

    def __init__(self) -> None:
        proxy("/reset?seed=0", host="meter-rest")
        self.conn = http.client.HTTPConnection("meter-rest", 8080, timeout=30)
        self.log = []

    def do(self, method: str, path: str, body: bytes | None = None) -> dict:
        headers = {"Content-Type": "application/json"} if body else {}
        self.conn.request(method, path, body=body, headers=headers)
        raw = self.conn.getresponse().read()
        self.log.append({"method": method, "path": path, "requestBodyBytes": len(body or b""), "responseBodyBytes": len(raw)})
        return json.loads(raw)

    def finish(self) -> dict:
        self.conn.close()
        time.sleep(1)  # let the proxy see the connection close
        conn = proxy("/stats", host="meter-rest")["connections"]
        return {"requests": len(self.log), "requestBodyBytes": sum(x["requestBodyBytes"] for x in self.log),
                "responseBodyBytes": sum(x["responseBodyBytes"] for x in self.log),
                "wireUpBytes": sum(c["up"] for c in conn), "wireDownBytes": sum(c["down"] for c in conn), "calls": self.log}


# REST: 1 + N
sql_reset()
m = Metered()
rooms = m.do("GET", f"/v1/rooms?limit={ROOMS}")["rooms"]
rest_screen = []
for r in rooms:
    bookings = m.do("GET", f"{r['bookings']}?from={FROM}&limit={NEXT}")["bookings"]
    rest_screen.append({"name": r["name"], "titles": [b["title"] for b in bookings]})
rest = m.finish()
rest["sqlQueries"], rest["sql"] = sql_count()
c = http.client.HTTPConnection("api", 8000)
c.request("GET", f"/v1/rooms/{rooms[0]['name']}/bookings?from={FROM}&limit={NEXT}")
rest["firstRoomAnswer"] = c.getresponse().read().decode()
c.request("GET", f"/v1/rooms?limit={ROOMS}")
rest["roomsAnswer"] = c.getresponse().read().decode()
c.close()

# GraphQL: one request, naive resolvers, then batched
gql = {}
for loader in ("naive", "batched"):
    sql_reset()
    m = Metered()
    answer = m.do("POST", f"/graphql?loader={loader}", json.dumps({"query": QUERY}).encode())
    g = m.finish()
    g["sqlQueries"], g["sql"] = sql_count()
    screen = [{"name": r["name"], "titles": [b["title"] for b in r["bookings"]]} for r in answer["data"]["rooms"]]
    assert screen == rest_screen, (loader, screen, rest_screen)
    g["answer"] = json.dumps(answer, separators=(",", ":"))
    gql[loader] = g
    print(loader, {k: v for k, v in g.items() if k not in ("calls", "answer", "sql")}, flush=True)

print("rest", {k: v for k, v in rest.items() if k not in ("calls", "sql", "firstRoomAnswer", "roomsAnswer")}, flush=True)
save("screen/rooms-screen.json", {"when": now(), "rooms": ROOMS, "next": NEXT, "from": FROM, "query": QUERY,
                                  "screen": rest_screen, "rest": rest, "graphql": gql})
