"""The documents: the office's bookings, each with a title and some notes, made up from a fixed seed.

Every run makes exactly the same bookings (same seed, same Python), so Postgres, OpenSearch and our tiny index all
see the same text. The words are the kind people really type into a booking: "Weekly payments sync", "Interview:
QA engineer, round 2", "Meeting with Oakline", and notes like "Follow-up from last week's meeting." People write the
same word in different ways ("meeting", "Meeting", "Meetings", "meets"), which is what the episode is about.

    from docs import bookings
    for id, room, starts_at, title, notes in bookings(1_000_000): ...
"""
import random
import re
from datetime import datetime, timedelta

SEED = 19
ROOMS = ["4B", "Atlas"] + [f"room-{n:03d}" for n in range(1, 99)]   # HLD01's two rooms + HLD04's 98 more

TITLES = [  # (weight, template): how often each kind of booking appears
    (14, "{Cadence} {team} sync"), (8, "{Team} team meeting"), (4, "{Team} Team Meeting"),
    (5, "Meeting with {company}"), (2, "{Cadence} {team} meetings"), (1, "{Team} Meetings"),
    (1, "MEETING: {topic}"), (6, "Standup: {team}"), (5, "Sprint planning: {team}"), (3, "{quarter} planning"),
    (5, "Code review: {feature}"), (4, "Design review: {feature}"), (2, "Design preview: {feature}"),
    (2, "Budget review {quarter}"), (6, "Interview: {role}, round {round}"), (6, "1:1 {name} / {name}"),
    (4, "Customer call: {company}"), (3, "{project} kickoff"), (3, "{project} retro"),
    (2, "Lunch and learn: {topic}"), (2, "Training: {topic}"), (2, "New hire onboarding"), (1, "Company news"),
    (2, "{Team} all-hands"), (2, "Workshop: {topic}"), (1, "Performance reviews"), (2, "Demo: {feature}"),
]
NOTES = [  # (weight, template): a booking has 0 to 3 of these sentences
    (10, "Agenda: {topic}, {topic} and {topic}."), (6, "Follow-up from last week's meeting."),
    (4, "The {team} team meets every {weekday}."), (3, "Meet in the lobby at {time}."),
    (2, "We met with {company} last month."), (2, "Meetings run long, so the room is booked for an hour."),
    (5, "Please review the {doc} before we start."), (3, "{name} will share the {doc}."),
    (2, "Preview the slides before {weekday}."), (3, "Plans for the {project} launch."),
    (2, "We planned this with {name}."), (2, "Budget for {project} is tight this quarter."),
    (4, "Dial-in link is in the invite."), (2, "Lunch provided."), (1, "Projector needed."),
    (1, "Bring the whiteboard markers."), (2, "News and updates from the {team} team."),
    (2, "{name} is interviewing for the {role} role."), (2, "Notes from {name}: {topic} first, then {topic}."),
    (3, "Booked by {name}."), (2, "Moved from {room} because of the {issue}."),
    (0.01, "Sign language interpreter booked."),                # rare: about 1 booking in 5,000
]
WORDS = {
    "cadence": ["Weekly", "Daily", "Monthly", "Quarterly", "Biweekly"],
    "team": ["payments", "search", "mobile", "platform", "design", "data", "security", "sales", "marketing",
             "support", "finance", "billing", "growth", "infra", "hiring", "legal"],
    "company": ["Brightwell", "Kestrel Labs", "Oakline", "Tidewater", "Copperleaf", "Halcyon Foods", "Bluefin",
                "Redwood Freight", "Sunmill", "Northgate", "Larkspur", "Ironbark", "Silverline", "Quarry Street",
                "Harbourview", "Fernhill", "Coldbrook", "Westmere", "Pinecrest", "Driftwood"],
    "feature": ["checkout page", "search results", "login flow", "refund API", "room calendar", "booking reminders",
                "invoice export", "dark mode", "rate limiter", "mobile sync", "price cache", "payment retries",
                "seat map", "email templates", "audit log", "admin dashboard"],
    "topic": ["hiring plan", "Q3 goals", "incident follow-ups", "the roadmap", "on-call", "customer feedback",
              "pricing", "the launch", "tech debt", "accessibility", "security training", "OKRs", "travel policy",
              "the offsite", "budgets", "vendor contracts", "release dates", "test coverage", "observability",
              "interview loops"],
    "role": ["backend engineer", "frontend engineer", "QA engineer", "data analyst", "product designer", "SRE",
             "product manager", "Android developer", "iOS developer"],
    "name": ["Asha", "Ben", "Chen", "Divya", "Elena", "Farid", "Grace", "Hiro", "Ines", "Jamal", "Kofi", "Lena",
             "Mateo", "Nadia", "Omar", "Priya", "Quinn", "Rosa", "Sam", "Tara", "Uma", "Victor", "Wen", "Yusuf",
             "Zoe", "Arjun", "Bea", "Carlos", "Dana", "Emeka", "Fatima", "Gabe", "Hana", "Ivan", "Jules", "Kai",
             "Leila", "Marco", "Noor", "Olga"],
    "project": ["Atlas", "Phoenix", "Orion", "Nova", "Apollo", "Zephyr", "Juniper", "Cobalt", "Falcon", "Meridian"],
    "doc": ["design doc", "proposal", "budget sheet", "slides", "contract", "postmortem", "test plan",
            "release notes", "spec"],
    "issue": ["broken projector", "noise", "air conditioning", "double booking", "leak"],
    "weekday": ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday"],
    "time": ["9:30", "10:00", "11:15", "13:00", "14:30", "16:00"],
    "quarter": ["Q1", "Q2", "Q3", "Q4"],
    "round": ["1", "2", "3"],
    "room": ROOMS,
}
SLOT = re.compile(r"\{(\w+)\}")
START = datetime(2025, 1, 6, 8, 0)          # a Monday; bookings run to the end of 2026
DAYS = 2 * 52 * 7


def _picker(pairs):
    weights, items = zip(*pairs)
    total, cum = 0, []
    for w in weights:
        total += w
        cum.append(total)
    return items, cum


def bookings(n: int, seed: int = SEED):
    """Yield n bookings (id, room, starts_at, title, notes), ids 1..n, always the same ones for the same seed."""
    rng = random.Random(seed)
    titles, title_cum = _picker(TITLES)
    notes, note_cum = _picker(NOTES)

    def fill(template: str) -> str:
        def one(m):
            key = m.group(1)
            word = rng.choice(WORDS[key.lower()])
            return word[0].upper() + word[1:] if key[0].isupper() else word
        return SLOT.sub(one, template)

    for i in range(1, n + 1):
        day = rng.randrange(DAYS)
        if (START + timedelta(days=day)).weekday() >= 5:
            day -= 2                          # weekends move to Thursday / Friday
        starts = START + timedelta(days=day, minutes=30 * rng.randrange(18))
        title = fill(rng.choices(titles, cum_weights=title_cum)[0])
        k = rng.choices((0, 1, 2, 3), weights=(2, 4, 3, 1))[0]
        note = " ".join(fill(t) for t in rng.choices(notes, cum_weights=note_cum, k=k))
        yield i, rng.choice(ROOMS), starts.isoformat(), title, note


if __name__ == "__main__":   # a peek: python docs.py
    for b in bookings(12):
        print(b)
