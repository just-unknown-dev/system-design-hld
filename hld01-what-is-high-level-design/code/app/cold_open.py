"""The cold open: Ana and Ben book room 4B for overlapping hours, through the load balancer.

python cold_open.py              -> the two requests, and which copy served each
python cold_open.py --trials 100 -> 100 fresh pairs on 100 different days: how many were double booked
"""
import json
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen

LB = "http://lb"


def book(person: str, day: str, start: str, end: str) -> tuple[int, str, dict]:
    body = json.dumps({"room": "4B", "person": person,
                       "start": f"{day}T{start}", "end": f"{day}T{end}"}).encode()
    req = Request(f"{LB}/bookings", body, {"Content-Type": "application/json"})
    try:
        with urlopen(req) as r:
            return r.status, r.headers["X-Served-By"], json.load(r)
    except HTTPError as e:
        return e.code, e.headers["X-Served-By"], json.load(e)


def pair(day: str):
    return (book("Ana", day, "10:00", "11:00"),
            book("Ben", day, "10:30", "11:30"))


if __name__ == "__main__":
    if "--trials" in sys.argv:
        n = int(sys.argv[sys.argv.index("--trials") + 1])
        both = same = 0
        for i in range(n):
            day = f"2027-{1 + i // 28:02d}-{1 + i % 28:02d}"
            ana, ben = pair(day)
            both += ana[0] == 201 and ben[0] == 201
            same += ana[1] == ben[1]
        print(f"{n} pairs of overlapping bookings: {both} double booked")
        print(f"both requests reached the same copy in {same} of {n} pairs")
    else:
        for status, copy, body in pair("2026-11-09"):
            print(f"{status}  served by {copy}  {json.dumps(body)}")
