"""The booking service's data, the same rows every time (seeded): the whole company uses it now.

1,000 rooms (20 buildings x 5 floors x 10 rooms), 20,000 people, and a year of bookings (every weekday of 2026,
9:00 to 18:00 in half-hour steps, 30 minutes to 2 hours each): about a million bookings. Generated as a stream, so a
loader never holds them all in memory, and in the same order every time, so every store gets exactly the same rows.
"""
import random
from datetime import datetime, timedelta

SEED = 13
YEAR = 2026
SLOT = timedelta(minutes=30)
DAY_START, DAY_SLOTS = 9, 18                       # 9:00 to 18:00 = 18 half-hour slots
DURATIONS = (1, 2, 2, 3, 4)                         # in slots: 30 min, 1 h (twice as likely), 1.5 h, 2 h
START_CHANCE = 0.30                                 # at each free slot, the chance a booking starts there
MAX_SLOTS = max(DURATIONS)                          # no booking is longer than 2 hours

BUILDINGS = ["Atlas", "Borealis", "Cedar", "Delta", "Ember", "Fjord", "Granite", "Harbor", "Indigo", "Juniper",
             "Kestrel", "Lumen", "Meridian", "Nimbus", "Orion", "Prism", "Quartz", "Ridge", "Summit", "Tundra"]
TEAMS = ["Payments", "Search", "Mobile", "Platform", "Growth", "Data", "Security", "Billing", "Checkout", "Support",
         "Design", "Infra", "Identity", "Messaging", "Maps", "Ads", "Finance", "Legal", "People", "Sales",
         "Marketing", "Research", "Reliability", "Partnerships", "Analytics"]
FIRST = ["Asha", "Ben", "Chen", "Dara", "Eli", "Farah", "Gio", "Hana", "Ivan", "Jia", "Kofi", "Lena", "Mateo",
         "Nia", "Omar", "Priya", "Quinn", "Rosa", "Sami", "Tara", "Uma", "Vik", "Wen", "Yusuf", "Zoe"]
LAST = ["Abara", "Brandt", "Costa", "Dube", "Engel", "Fischer", "Gupta", "Hale", "Ito", "Jensen", "Kaur", "Lindqvist",
        "Mensah", "Novak", "Okafor", "Perez", "Quist", "Rao", "Sato", "Tanaka", "Ueda", "Varga", "Walsh", "Xu", "Yilmaz"]
FEATURES = ["checkout flow", "search ranking", "onboarding", "dark mode", "invoices", "the mobile app", "room booking",
            "notifications", "the admin panel", "pricing page", "API limits", "audit log", "the help center",
            "data export", "sign-in", "refunds", "the status page", "calendar sync", "reports", "the design system"]
ROLES = ["backend engineer", "frontend engineer", "data analyst", "product designer", "SRE", "QA engineer",
         "product manager", "Android engineer", "iOS engineer", "security engineer"]
CUSTOMERS = ["Blue Harbor", "Kestrel Foods", "Northgate Bank", "Pinecrest Health", "Redline Logistics",
             "Silverleaf Hotels", "Tidewater Energy", "Vantage Retail", "Willow Schools", "Zenith Air"]
TOPICS = ["Postgres tips", "writing tests", "accessibility", "Kotlin", "incident drills", "public speaking",
          "Docker basics", "code review", "budgets", "time zones"]
SERVICES = ["payments-api", "search-indexer", "login", "push sender", "billing jobs", "the gateway"]


def title(rng: random.Random, team: str) -> str:
    """A meeting title. "offsite" appears in one template only, always lowercase and as a whole word, so a LIKE
    '%offsite%' and a full-text search for "offsite" find exactly the same bookings."""
    r = rng.random()
    if r < 0.16: return f"{team} standup"
    if r < 0.26: return f"{team} weekly sync"
    if r < 0.33: return f"Sprint planning: {team}"
    if r < 0.40: return f"Sprint retro: {team}"
    if r < 0.55: return f"1:1 {rng.choice(FIRST)} / {rng.choice(FIRST)}"
    if r < 0.64: return f"Design review: {rng.choice(FEATURES)}"
    if r < 0.71: return f"Interview: {rng.choice(ROLES)}"
    if r < 0.77: return f"Customer call: {rng.choice(CUSTOMERS)}"
    if r < 0.81: return f"Lunch and learn: {rng.choice(TOPICS)}"
    if r < 0.84: return f"Budget review Q{rng.randint(1, 4)}"
    if r < 0.88: return f"Hiring debrief: {rng.choice(ROLES)}"
    if r < 0.91: return f"Incident review: {rng.choice(SERVICES)}"
    if r < 0.93: return "All hands rehearsal"
    if r < 0.999: return "Quiet focus time"
    return f"{team} offsite planning"                # about 1 booking in 1,000


def rooms() -> list[dict]:
    out, n = [], 0
    for b in BUILDINGS:
        for floor in range(1, 6):
            for k in range(1, 11):
                n += 1
                out.append({"id": n, "name": f"{b} {floor}.{k:02d}", "floor": floor, "capacity": (4, 6, 8, 12, 20)[k % 5]})
    return out


def users() -> list[dict]:
    rng = random.Random(SEED)
    return [{"id": i, "name": f"{rng.choice(FIRST)} {rng.choice(LAST)}", "team": rng.choice(TEAMS)}
            for i in range(1, 20_001)]


def weekdays():
    d = datetime(YEAR, 1, 1)
    while d.year == YEAR:
        if d.isoweekday() <= 5:
            yield d
        d += timedelta(days=1)


def bookings():
    """Every booking: {id, room_id, user_id, start, end, title}, in id order (day by day, room by room). A person is
    never booked into two rooms at the same time."""
    rng = random.Random(SEED + 1)
    team_of = {u["id"]: u["team"] for u in users()}
    room_ids = [r["id"] for r in rooms()]
    n = 0
    for day in weekdays():
        first = day.replace(hour=DAY_START)
        busy = {}                                   # user -> the slots they're already booked in today
        for room in room_ids:
            s = 0
            while s < DAY_SLOTS:
                if rng.random() < START_CHANCE:
                    length = min(rng.choice(DURATIONS), DAY_SLOTS - s)
                    user = rng.randint(1, 20_000)
                    while busy.get(user, 0) & (((1 << length) - 1) << s):   # nobody is in two meetings at once
                        user = rng.randint(1, 20_000)
                    busy[user] = busy.get(user, 0) | (((1 << length) - 1) << s)
                    n += 1
                    yield {"id": n, "room_id": room, "user_id": user, "start": first + s * SLOT,
                           "end": first + (s + length) * SLOT, "title": title(rng, team_of[user])}
                    s += length
                else:
                    s += 1


def slots(start: datetime, end: datetime) -> list[str]:
    """The half-hour slots a booking covers, as Redis key parts: busy:2026-11-10T10:00 and so on."""
    out, t = [], start
    while t < end:
        out.append(t.strftime("%Y-%m-%dT%H:%M"))
        t += SLOT
    return out


if __name__ == "__main__":
    count = offsite = 0
    for b in bookings():
        count += 1
        offsite += "offsite" in b["title"]
    print(f"{len(rooms())} rooms, {len(users())} users, {count} bookings, {offsite} with 'offsite'")
