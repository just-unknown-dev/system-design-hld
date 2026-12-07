"""HLD02: the back-of-the-envelope estimate for the booking system, as a worksheet.

Every input is either an assumption (marked "assume") or a number measured in HLD01. Everything else is
arithmetic, shown twice: the exact result, and the envelope version with a day rounded to 100,000 seconds.
    python estimate.py            -> the worksheet as text
    python estimate.py --json     -> the same numbers for the video's data file
"""
import json
import sys

DAY_S = 24 * 60 * 60          # 86,400 seconds
ENVELOPE_DAY_S = 100_000      # "a day is about 100,000 seconds"
YEAR_DAYS = 365

# ── Assumptions (the requirements' numbers) ─────────────────────────────────────────────────────
PEOPLE = 50_000               # assume: the whole company (HLD01)
VIEWS_PER_PERSON = 6          # assume: booking-page views per person per working day (HLD01)
BOOKINGS_PER_PERSON = 0.5     # assume: one booking every other day
PEAK_FACTOR = 10              # assume: the 9 a.m. rush (HLD01)
FIELD_BYTES = {               # assume: the fields of one booking, before any overhead
    "id": 8,
    "room": 8,
    "start": 8,
    "end": 8,
    "booked by": 16,
}
OVERHEAD = 2                  # assume: x2 for row headers and indexes ("double it")
RESPONSE_BYTES = 200          # assume: one free-rooms answer, headers included
ATTACH_SHARE = 0.10           # assume (change request): 1 booking in 10 attaches a file
ATTACH_BYTES = 2_000_000      # assume (change request): 2 MB per file, on average
CHAT_USERS = 10_000_000       # interview corner: daily users of a chat app (given)
CHAT_MESSAGES = 40            # assume: messages each user sends a day
CHAT_MESSAGE_BYTES = 100      # assume: one message with its metadata
CHAT_PEAK = 3                 # assume: the evening peak, x3 the average

# ── Measured in HLD01 (one laptop) ──────────────────────────────────────────────────────────────
ONE_COPY_PER_S = 1462         # flat out, one copy (HLD01 runs/capacity/flat-out-1-copy)

# ── Physics: the floor under Dean's "CA -> Netherlands -> CA, 150 ms" ───────────────────────────
C_KM_S = 299_792.458          # the speed of light in a vacuum (exact: it defines the metre, BIPM)
FIBER_KM_S = 200_000          # assume: light in glass fiber, about two thirds of that
SAN_FRANCISCO = (37.7749, -122.4194)
AMSTERDAM = (52.3676, 4.9041)


def great_circle_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Shortest distance over the Earth's surface (haversine, mean radius 6,371 km)."""
    import math
    (la1, lo1), (la2, lo2) = [(math.radians(x), math.radians(y)) for x, y in (a, b)]
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(h))


def estimate() -> dict:
    views_day = PEOPLE * VIEWS_PER_PERSON
    bookings_day = PEOPLE * BOOKINGS_PER_PERSON
    reads_avg = views_day / DAY_S
    writes_avg = bookings_day / DAY_S
    reads_peak = reads_avg * PEAK_FACTOR
    writes_peak = writes_avg * PEAK_FACTOR
    raw = sum(FIELD_BYTES.values())
    row = raw * OVERHEAD
    storage_day = bookings_day * row
    storage_year = storage_day * YEAR_DAYS
    bw_peak = reads_peak * RESPONSE_BYTES
    copies_for_load = -(-(reads_peak + writes_peak) // ONE_COPY_PER_S)  # ceiling
    files_day = bookings_day * ATTACH_SHARE
    attach_day = files_day * ATTACH_BYTES
    attach_year = attach_day * YEAR_DAYS
    attach_peak_bps = attach_day / DAY_S * PEAK_FACTOR
    chat_day = CHAT_USERS * CHAT_MESSAGES
    km = great_circle_km(SAN_FRANCISCO, AMSTERDAM)
    fiber_km_s = FIBER_KM_S
    return {
        "assume": {
            "people": PEOPLE, "viewsPerPerson": VIEWS_PER_PERSON, "bookingsPerPerson": BOOKINGS_PER_PERSON,
            "peakFactor": PEAK_FACTOR, "fieldBytes": FIELD_BYTES, "overhead": OVERHEAD,
            "responseBytes": RESPONSE_BYTES, "attachShare": ATTACH_SHARE, "attachBytes": ATTACH_BYTES,
        },
        "measuredInHld01": {"oneCopyPerS": ONE_COPY_PER_S},
        "traffic": {
            "viewsPerDay": views_day, "bookingsPerDay": bookings_day,
            "readWriteRatio": views_day / bookings_day,
            "readsAvgPerS": reads_avg, "readsAvgEnvelope": views_day / ENVELOPE_DAY_S,
            "writesAvgPerS": writes_avg, "writesAvgEnvelope": bookings_day / ENVELOPE_DAY_S,
            "readsPeakPerS": reads_peak, "writesPeakPerS": writes_peak,
        },
        "storage": {"rawBytes": raw, "rowBytes": row, "perDay": storage_day, "perYear": storage_year},
        "bandwidth": {"peakBytesPerS": bw_peak},
        "servers": {"copiesForLoad": int(copies_for_load), "copiesForFailure": 3},
        "attachments": {
            "filesPerDay": files_day, "perDay": attach_day, "perYear": attach_year,
            "timesBookings": attach_day / storage_day,
            "avgBytesPerS": attach_day / DAY_S, "peakBytesPerS": attach_peak_bps,
        },
        "chat": {
            "users": CHAT_USERS, "messagesEach": CHAT_MESSAGES, "messageBytes": CHAT_MESSAGE_BYTES, "peakFactor": CHAT_PEAK,
            "messagesPerDay": chat_day, "avgPerS": chat_day / DAY_S, "avgEnvelope": chat_day / ENVELOPE_DAY_S,
            "peakPerS": chat_day / DAY_S * CHAT_PEAK, "peakEnvelope": chat_day / ENVELOPE_DAY_S * CHAT_PEAK,
            "perDay": chat_day * CHAT_MESSAGE_BYTES, "perYear": chat_day * CHAT_MESSAGE_BYTES * YEAR_DAYS,
        },
        "physics": {"km": km, "cKmPerS": C_KM_S, "fiberKmPerS": fiber_km_s, "roundTripMs": 2 * km / fiber_km_s * 1000},
    }


def human(n: float, unit: str = "B") -> str:
    """Bytes in powers of ten (KB = 1,000 B), as an envelope would write them."""
    for k, name in ((1e12, "TB"), (1e9, "GB"), (1e6, "MB"), (1e3, "KB")):
        if n >= k:
            return f"{n / k:,.1f} {name}"
    return f"{n:,.0f} {unit}"


def worksheet(e: dict) -> str:
    t, s, a = e["traffic"], e["storage"], e["attachments"]
    rows = [
        "TRAFFIC",
        f"  views a day        {PEOPLE:,} people x {VIEWS_PER_PERSON} views = {t['viewsPerDay']:,.0f}",
        f"  bookings a day     {PEOPLE:,} people x {BOOKINGS_PER_PERSON} bookings = {t['bookingsPerDay']:,.0f}",
        f"  read : write       {t['viewsPerDay']:,.0f} : {t['bookingsPerDay']:,.0f} = {t['readWriteRatio']:.0f} : 1",
        f"  reads per second   {t['viewsPerDay']:,.0f} / {DAY_S:,} s = {t['readsAvgPerS']:.2f}   (envelope: / 100,000 = {t['readsAvgEnvelope']:.0f})",
        f"  writes per second  {t['bookingsPerDay']:,.0f} / {DAY_S:,} s = {t['writesAvgPerS']:.2f}   (envelope: {t['writesAvgEnvelope']:.2f})",
        f"  at the peak (x{PEAK_FACTOR})   reads {t['readsPeakPerS']:.1f} / s, writes {t['writesPeakPerS']:.1f} / s",
        "STORAGE",
        f"  one booking        {' + '.join(f'{v}' for v in FIELD_BYTES.values())} = {s['rawBytes']} B, x{OVERHEAD} for overhead = {s['rowBytes']} B",
        f"  a day              {t['bookingsPerDay']:,.0f} x {s['rowBytes']} B = {human(s['perDay'])}",
        f"  a year             x {YEAR_DAYS} = {human(s['perYear'])}",
        "BANDWIDTH",
        f"  at the peak        {t['readsPeakPerS']:.1f} reads / s x {RESPONSE_BYTES} B = {human(e['bandwidth']['peakBytesPerS'])} / s",
        "SERVERS",
        f"  for the load       {t['readsPeakPerS'] + t['writesPeakPerS']:.1f} requests / s / {ONE_COPY_PER_S:,} per copy -> {e['servers']['copiesForLoad']} copy",
        f"  for failure        {e['servers']['copiesForFailure']} copies (HLD01)",
        "CHANGE REQUEST: attachments",
        f"  files a day        {t['bookingsPerDay']:,.0f} x {ATTACH_SHARE:.0%} = {a['filesPerDay']:,.0f}",
        f"  a day              {a['filesPerDay']:,.0f} x {human(ATTACH_BYTES)} = {human(a['perDay'])}",
        f"  a year             x {YEAR_DAYS} = {human(a['perYear'])}",
        f"  vs the bookings    {human(a['perDay'])} / {human(s['perDay'])} = {a['timesBookings']:,.0f} x",
        f"  upload bandwidth   {human(a['perDay'])} / {DAY_S:,} s = {human(a['avgBytesPerS'])} / s, x{PEAK_FACTOR} at the peak = {human(a['peakBytesPerS'])} / s",
        "INTERVIEW CORNER: a chat app",
        f"  messages a day     {CHAT_USERS:,} users x {CHAT_MESSAGES} = {e['chat']['messagesPerDay']:,}",
        f"  per second         / {DAY_S:,} s = {e['chat']['avgPerS']:,.0f}   (envelope: / 100,000 = {e['chat']['avgEnvelope']:,.0f})",
        f"  at the peak (x{CHAT_PEAK})    {e['chat']['peakPerS']:,.0f} / s   (envelope: {e['chat']['peakEnvelope']:,.0f})",
        f"  storage            {e['chat']['messagesPerDay']:,} x {CHAT_MESSAGE_BYTES} B = {human(e['chat']['perDay'])} a day, {human(e['chat']['perYear'])} a year",
        "PHYSICS: San Francisco -> Amsterdam -> San Francisco",
        f"  distance           {e['physics']['km']:,.0f} km each way (great circle)",
        f"  light in fiber     about 2/3 of {C_KM_S:,.0f} km/s = {e['physics']['fiberKmPerS']:,.0f} km/s (assume)",
        f"  fastest round trip 2 x {e['physics']['km']:,.0f} km / {e['physics']['fiberKmPerS']:,.0f} km/s = {e['physics']['roundTripMs']:.0f} ms",
    ]
    return "\n".join(rows)


if __name__ == "__main__":
    e = estimate()
    print(json.dumps(e, indent=1) if "--json" in sys.argv else worksheet(e))
