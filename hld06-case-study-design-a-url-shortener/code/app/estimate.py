"""HLD06: the back-of-the-envelope estimate for a URL shortener, as a worksheet (HLD02's style).

Every input is an assumption (marked "assume"); everything else is arithmetic, shown exact and as the envelope
rounds it (a month is about 2.5 million seconds).
    python estimate.py            -> the worksheet as text
    python estimate.py --json     -> the same numbers for the video's data file
"""
import json
import math
import sys

MONTH_S = 30 * 24 * 60 * 60     # 2,592,000 seconds
ENVELOPE_MONTH_S = 2_500_000    # "a month is about 2.5 million seconds"

# ── Assumptions (the requirements' numbers) ─────────────────────────────────────────────────────
NEW_LINKS_A_MONTH = 100_000_000  # assume: 100 million new short links a month
READS_PER_WRITE = 100            # assume: each link is clicked 100 times (read : write = 100 : 1)
PEAK_FACTOR = 10                 # assume: a link goes viral, x10 the average
YEARS = 5                        # assume: keep every link for 5 years
FIELD_BYTES = {                  # assume: one link's fields, before any overhead
    "code": 7,
    "long URL": 100,
    "created at": 8,
    "expires at": 8,
}
OVERHEAD = 2                     # assume: x2 for row headers and the index ("double it", HLD02)
REDIRECT_BYTES = 300             # assume: one redirect answer, headers included
BASE = 62                        # the characters a code may use: 0-9, a-z, A-Z


def estimate() -> dict:
    writes_s = NEW_LINKS_A_MONTH / MONTH_S
    reads_month = NEW_LINKS_A_MONTH * READS_PER_WRITE
    reads_s = reads_month / MONTH_S
    links_total = NEW_LINKS_A_MONTH * 12 * YEARS
    raw = sum(FIELD_BYTES.values())
    row = raw * OVERHEAD
    storage = links_total * row
    k_needed = math.ceil(math.log(links_total, BASE))
    return {
        "assume": {"newLinksAMonth": NEW_LINKS_A_MONTH, "readsPerWrite": READS_PER_WRITE, "peakFactor": PEAK_FACTOR,
                   "years": YEARS, "fieldBytes": FIELD_BYTES, "overhead": OVERHEAD, "redirectBytes": REDIRECT_BYTES},
        "monthS": MONTH_S, "envelopeMonthS": ENVELOPE_MONTH_S,
        "writesPerS": round(writes_s, 2), "writesPerSEnvelope": round(NEW_LINKS_A_MONTH / ENVELOPE_MONTH_S),
        "readsAMonth": reads_month, "readsPerS": round(reads_s, 1),
        "readsPerSEnvelope": round(reads_month / ENVELOPE_MONTH_S),
        "peakReadsPerS": round(reads_s * PEAK_FACTOR), "peakReadsPerSEnvelope": round(reads_month / ENVELOPE_MONTH_S * PEAK_FACTOR),
        "linksTotal": links_total, "rawBytes": raw, "rowBytes": row, "storageBytes": storage,
        "bandwidthBytesPerS": round(reads_s * REDIRECT_BYTES),
        "codeLength": {"needed": k_needed, "space6": BASE**6, "space7": BASE**7,
                       "headroom7": round(BASE**7 / links_total)},
    }


def worksheet(e: dict) -> str:
    a = e["assume"]
    tb = lambda b: f"{b / 1e12:.1f} TB"
    lines = [
        "TRAFFIC",
        f"  new links a month    {a['newLinksAMonth']:,} (assume)",
        f"  writes per second    {a['newLinksAMonth']:,} / {e['monthS']:,} s = {e['writesPerS']}   (envelope: / 2.5 million = {e['writesPerSEnvelope']})",
        f"  read : write         {a['readsPerWrite']} : 1 (assume)",
        f"  reads per second     {e['readsPerS']:,}   (envelope: {e['readsPerSEnvelope']:,})",
        f"  at the peak (x{a['peakFactor']})    {e['peakReadsPerS']:,} reads / s   (envelope: {e['peakReadsPerSEnvelope']:,})",
        "STORAGE",
        f"  one link             {' + '.join(str(v) for v in a['fieldBytes'].values())} = {e['rawBytes']} B, x{a['overhead']} for overhead = {e['rowBytes']} B",
        f"  links in {a['years']} years     {a['newLinksAMonth']:,} x 12 x {a['years']} = {e['linksTotal']:,}",
        f"  storage              {e['linksTotal']:,} x {e['rowBytes']} B = {tb(e['storageBytes'])}",
        "BANDWIDTH",
        f"  redirects            {e['readsPerS']:,} / s x {a['redirectBytes']} B = {e['bandwidthBytesPerS'] / 1e6:.1f} MB / s",
        "CODE LENGTH",
        f"  62^6                 {e['codeLength']['space6']:,}",
        f"  62^7                 {e['codeLength']['space7']:,} = {e['codeLength']['headroom7']:,} x the links in {a['years']} years",
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    e = estimate()
    print(json.dumps(e) if "--json" in sys.argv else worksheet(e))
