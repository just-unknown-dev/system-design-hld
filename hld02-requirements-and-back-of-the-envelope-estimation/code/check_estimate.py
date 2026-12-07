"""The estimate against the measurements: how far off was the envelope, and does it change the design?"""
import json
from pathlib import Path

RUNS = Path(__file__).resolve().parent / "runs"
e = json.loads((RUNS / "estimate.json").read_text(encoding="utf-8"))
storage = json.loads((RUNS / "storage.json").read_text(encoding="utf-8"))
responses = json.loads((RUNS / "responses.json").read_text(encoding="utf-8"))

row_est = e["storage"]["rowBytes"]
row_real = storage["totalBytes"] / storage["rows"]
answer_est = e["assume"]["responseBytes"]
answer_real = responses["read"]["responseBytes"]
bookings_day = e["traffic"]["bookingsPerDay"]
reads_peak = e["traffic"]["readsPeakPerS"]

year_real = bookings_day * row_real * 365
bw_real = reads_peak * answer_real


def gb(n: float) -> str:
    return f"{n / 1e9:.1f} GB"


print(f"one booking        estimate {row_est} B   measured {row_real:.0f} B   ({row_real / row_est:.1f}x)")
print(f"bookings a year    estimate {gb(e['storage']['perYear'])}   measured {gb(year_real)}")
print(f"one read's answer  estimate {answer_est} B   measured {answer_real} B   ({answer_real / answer_est:.1f}x)")
print(f"bandwidth at peak  estimate {e['bandwidth']['peakBytesPerS'] / 1e3:.1f} KB/s   measured {bw_real / 1e3:.1f} KB/s")

# A latency budget: how much of a page's time does each thing use?
BUDGET_MS = 200  # assume: a page should answer within 200 ms
ladder = json.loads((RUNS / "ladder.json").read_text(encoding="utf-8"))["rungs"]
http_ms = ladder["http"]["medianNs"] / 1e6
ocean_ms = e["physics"]["roundTripMs"]
print(f"latency budget     {BUDGET_MS} ms (assume)")
print(f"  our request      {http_ms:.1f} ms = {http_ms / BUDGET_MS:.1%} of it")
print(f"  ocean, floor     {ocean_ms:.0f} ms = {ocean_ms / BUDGET_MS:.0%} of it; two of them {2 * ocean_ms / BUDGET_MS:.0%}")
print(f"  ocean, Dean      150 ms = {150 / BUDGET_MS:.0%} of it")
