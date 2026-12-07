"""Turns HLD02's saved runs (and the two quoted latency tables) into the video's data file.

    python make_hld02_data.py
writes remotion/src/episodes/hld02/hld02Data.ts and output_data_summary.txt (the numbers the narration says).
"""
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True  # no __pycache__ beside the code
sys.path.insert(0, str(HERE))
import estimate as worksheet_py  # noqa: E402  (its constants: a day's seconds, the envelope day, a year's days)

RUNS = HERE / "runs"
HLD01_RUNS = HERE.parents[1] / "hld01-what-is-high-level-design" / "code" / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld02" / "hld02Data.ts"


def lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8").rstrip("\n").split("\n")


def load(name: str) -> dict:
    return json.loads((RUNS / name).read_text(encoding="utf-8"))


# Jeff Dean, LADIS 2009 keynote, slide "Numbers Everyone Should Know", verbatim (sources.md).
DEAN_2009 = [
    ("L1 cache reference", "0.5 ns", 0.5),
    ("Branch mispredict", "5 ns", 5),
    ("L2 cache reference", "7 ns", 7),
    ("Mutex lock/unlock", "25 ns", 25),
    ("Main memory reference", "100 ns", 100),
    ("Compress 1K bytes with Zippy", "3,000 ns", 3_000),
    ("Send 2K bytes over 1 Gbps network", "20,000 ns", 20_000),
    ("Read 1 MB sequentially from memory", "250,000 ns", 250_000),
    ("Round trip within same datacenter", "500,000 ns", 500_000),
    ("Disk seek", "10,000,000 ns", 10_000_000),
    ("Read 1 MB sequentially from disk", "20,000,000 ns", 20_000_000),
    ("Send packet CA->Netherlands->CA", "150,000,000 ns", 150_000_000),
]
# The same deck, "Back of the Envelope Calculations", verbatim.
DEAN_ENVELOPE = [
    "How long to generate image results page (30 thumbnails)?",
    "Design 1: Read serially, thumbnail 256K images on the fly",
    "30 seeks * 10 ms/seek + 30 * 256K / 30 MB/s = 560 ms",
    "Design 2: Issue reads in parallel:",
    "10 ms/seek + 256K read / 30 MB/s = 18 ms",
]
# The same slide's caveat under Design 2, verbatim.
DEAN_ENVELOPE_NOTE = "Ignores variance, so really more like 30-60 ms, probably"
# Peter Norvig, "Teach Yourself Programming in Ten Years" (Copyright 2001-2014), the timing table, verbatim.
NORVIG = [
    ("fetch from main memory", "100 nanosec"),
    ("fetch from new disk location (seek)", "8,000,000 nanosec"),
    ("read 1MB sequentially from disk", "20,000,000 nanosec"),
    ("send packet US to Europe and back", "150 milliseconds = 150,000,000 nanosec"),
]
# Which measured rung stands next to which 2009 row (none for rungs Dean's table doesn't have).
PAIRS = {
    "lock": "Mutex lock/unlock",
    "compress": "Compress 1K bytes with Zippy",
    "memory1mb": "Read 1 MB sequentially from memory",
    "container": "Round trip within same datacenter",
    "ssdRandom4k": "Disk seek",
    "ssdSeq1mb": "Read 1 MB sequentially from disk",
}
POWERS = [(10, "thousand", "KB"), (20, "million", "MB"), (30, "billion", "GB"), (40, "trillion", "TB")]

est = load("estimate.json")
storage = load("storage.json")
responses = load("responses.json")
ladder = load("ladder.json")
hld01_flat = json.loads((HLD01_RUNS / "capacity" / "flat-out-1-copy.json").read_text(encoding="utf-8"))
one_copy = hld01_flat["metrics"]["http_reqs"]["rate"]
assert round(one_copy) == est["measuredInHld01"]["oneCopyPerS"], "estimate.py's HLD01 number must match HLD01's saved run"

# What each exchange was ("GET /rooms/free"), from responses.txt's own lines.
for line in lines(RUNS / "responses.txt"):
    m = re.match(r"^(read|write)\s+(\S+ \S+): ", line)
    if m:
        responses[m.group(1)]["request"] = m.group(2)
responses["read"]["bodyRooms"] = len(json.loads(responses["read"]["body"])["rooms"])
for r in responses.values():
    r.pop("body", None)  # the 100 room names; the sizes (and the count) are what the video shows

# A day, the envelope's day and a year, from estimate.py's own constants.
day = {
    "seconds": worksheet_py.DAY_S,
    "envelopeSeconds": worksheet_py.ENVELOPE_DAY_S,
    "yearDays": worksheet_py.YEAR_DAYS,
    "yearSeconds": worksheet_py.DAY_S * worksheet_py.YEAR_DAYS,
}

# The latency budget (S16), as check_estimate.py computes it; the budget itself is its assumption (check.txt).
check_lines = lines(RUNS / "check.txt")
budget_ms = int(next(m.group(1) for m in (re.match(r"^latency budget\s+(\d+) ms \(assume\)$", l) for l in check_lines) if m))
http_ms = ladder["rungs"]["http"]["medianNs"] / 1e6
ocean_ms = est["physics"]["roundTripMs"]
dean_ocean_ms = DEAN_2009[-1][2] / 1e6
budget = {
    "ms": budget_ms,
    "requestMs": http_ms,
    "requestShare": http_ms / budget_ms,
    "oceanMs": ocean_ms,
    "oceanShare": ocean_ms / budget_ms,
    "twoOceansShare": 2 * ocean_ms / budget_ms,
    "deanOceanMs": dean_ocean_ms,
    "deanShare": dean_ocean_ms / budget_ms,
}
assert f"  our request      {http_ms:.1f} ms = {http_ms / budget_ms:.1%} of it" in check_lines, "budget: check.txt changed"
assert f"  ocean, floor     {ocean_ms:.0f} ms = {ocean_ms / budget_ms:.0%} of it; two of them {2 * ocean_ms / budget_ms:.0%}" in check_lines, "budget: check.txt changed"

# Dean's thumbnails arithmetic (S17), read from the slide's own lines: 30 seeks of 10 ms, 256K images read at 30 MB/s.
m1 = re.match(r"^(\d+) seeks \* (\d+) ms/seek \+ (\d+) \* (\d+)K / (\d+) MB/s = (\d+) ms$", DEAN_ENVELOPE[2])
m2 = re.match(r"^(\d+) ms/seek \+ (\d+)K read / (\d+) MB/s = (\d+) ms$", DEAN_ENVELOPE[4])
n_thumbs, seek_ms, _, image_kb, mb_per_s, serial_ms = (int(g) for g in m1.groups())
assert (int(m2.group(1)), int(m2.group(2)), int(m2.group(3))) == (seek_ms, image_kb, mb_per_s)
read_ms = image_kb * 1e3 / (mb_per_s * 1e6) * 1e3  # 256 KB at 30 MB/s, in ms (the slide's envelope units)
thumbnails = {
    "n": n_thumbs,
    "seekMs": seek_ms,
    "imageKB": image_kb,
    "mbPerS": mb_per_s,
    "readMs": read_ms,
    "serialMs": serial_ms,
    "parallelMs": int(m2.group(4)),
    "serialExactMs": n_thumbs * (seek_ms + read_ms),
    "parallelExactMs": seek_ms + read_ms,
}

data = {
    "estimate": est,
    "worksheet": lines(RUNS / "estimate.txt"),
    "check": lines(RUNS / "check.txt"),
    "storage": storage,
    "storageText": lines(RUNS / "storage.txt"),
    "responses": responses,
    "ladder": ladder,
    "ladderText": lines(RUNS / "ladder.txt"),
    "environment": lines(RUNS / "environment.txt"),
    "hld01OneCopyPerS": one_copy,
    "dean2009": [{"what": w, "text": t, "ns": ns} for w, t, ns in DEAN_2009],
    "deanEnvelope": DEAN_ENVELOPE,
    "deanEnvelopeNote": DEAN_ENVELOPE_NOTE,
    "thumbnails": thumbnails,
    "day": day,
    "budget": budget,
    "norvig": [{"what": w, "text": t} for w, t in NORVIG],
    "pairs": PAIRS,
    "powers": [{"exp": e, "exact": 2 ** e, "approx": 10 ** (e // 10 * 3), "word": w, "unit": u} for e, w, u in POWERS],
    "files": {"estimate": lines(HERE / "estimate.py"), "storage": lines(HERE / "bench" / "storage.py"), "ladder": lines(HERE / "bench" / "ladder.py")},
}

TS.parent.mkdir(parents=True, exist_ok=True)
TS.write_text(
    "// Generated by series/07-system-design-hld/hld02-requirements-and-back-of-the-envelope-estimation/code/make_hld02_data.py\n"
    "// from the saved runs in code/runs/ and the quoted tables in sources.md. Don't edit by hand: rerun the script.\n\n"
    f"export const HLD02 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
    encoding="utf-8",
    newline="\n",
)

t, s, a, c, ph = est["traffic"], est["storage"], est["attachments"], est["chat"], est["physics"]
rung = ladder["rungs"]
fmt_us = lambda ns: f"{ns / 1e3:.0f} us" if ns < 1e6 else f"{ns / 1e6:.1f} ms"
summary = [
    f"traffic: {t['viewsPerDay']:,} views a day, {t['readsAvgPerS']:.2f}/s (envelope {t['readsAvgEnvelope']:.0f}/s), peak {t['readsPeakPerS']:.1f}/s reads + {t['writesPeakPerS']:.1f}/s writes; read:write {t['readWriteRatio']:.0f}:1",
    f"storage estimate: {s['rowBytes']} B a booking, {s['perDay'] / 1e6:.1f} MB a day, {s['perYear'] / 1e9:.2f} GB a year",
    f"storage measured: {storage['totalBytes'] / storage['rows']:.0f} B a booking (table {storage['tableBytes'] / storage['rows']:.0f} + indexes {storage['indexBytes'] / storage['rows']:.0f}); {est['traffic']['bookingsPerDay'] * storage['totalBytes'] / storage['rows'] * 365 / 1e9:.2f} GB a year",
    f"answer size: estimate {est['assume']['responseBytes']} B, measured {responses['read']['responseBytes']} B; bandwidth at peak {t['readsPeakPerS'] * responses['read']['responseBytes'] / 1e3:.1f} KB/s",
    f"attachments: {a['filesPerDay']:,.0f} files a day, {a['perDay'] / 1e9:.1f} GB a day, {a['perYear'] / 1e12:.2f} TB a year, {a['timesBookings']:,.0f}x the bookings; upload peak {a['peakBytesPerS'] / 1e3:.0f} KB/s",
    f"servers: {t['readsPeakPerS'] + t['writesPeakPerS']:.1f}/s at the peak / {one_copy:,.0f}/s per copy -> {est['servers']['copiesForLoad']} copy; 3 for failure",
    f"chat: {c['messagesPerDay']:,} messages a day, {c['avgPerS']:,.0f}/s (envelope {c['avgEnvelope']:,.0f}), peak {c['peakPerS']:,.0f}/s, {c['perDay'] / 1e9:.0f} GB a day, {c['perYear'] / 1e12:.1f} TB a year",
    f"physics: {ph['km']:,.0f} km each way, fastest round trip {ph['roundTripMs']:.0f} ms (Dean's table: 150 ms)",
    "ladder: " + ", ".join(f"{k} {fmt_us(v['medianNs']) if v['medianNs'] >= 1000 else str(round(v['medianNs'])) + ' ns'}" for k, v in sorted(rung.items(), key=lambda kv: kv[1]["medianNs"])),
    f"vs 2009: disk seek 10 ms / SSD random 4 KB {fmt_us(rung['ssdRandom4k']['medianNs'])} = {10e6 / rung['ssdRandom4k']['medianNs']:.0f}x faster; 1 MB from disk 20 ms / from SSD {fmt_us(rung['ssdSeq1mb']['medianNs'])} = {20e6 / rung['ssdSeq1mb']['medianNs']:.0f}x",
]
(HERE / "output_data_summary.txt").write_text("\n".join(summary) + "\n", encoding="utf-8", newline="\n")
print("\n".join(summary))
print(f"wrote {TS}")
