"""Turns HLD01's saved runs into the video's data file, so no scene retypes a number.

    python make_hld01_data.py
writes remotion/src/episodes/hld01/hld01Data.ts and output_data_summary.txt (the numbers the script says).
"""
import csv
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld01" / "hld01Data.ts"


def lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8").rstrip("\n").split("\n")


def k6_numbers(name: str) -> dict:
    """The numbers from a k6 JSON summary export, plus its three key text lines, verbatim."""
    m = json.loads((RUNS / f"{name}.json").read_text(encoding="utf-8"))["metrics"]
    d = m["http_req_duration"]
    text = lines(RUNS / f"{name}.txt")
    pick = lambda key: next(l.strip() for l in text if l.strip().startswith(key))
    return {
        "requests": m["http_reqs"]["count"],
        "perSecond": m["http_reqs"]["rate"],
        "failed": m["http_req_failed"]["passes"],  # k6 counts a failed request as a "pass" of this rate
        "medMs": d["med"],
        "p95Ms": d["p(95)"],
        "p99Ms": d["p(99)"],
        "maxMs": d["max"],
        "text": {k: pick(k) for k in ("http_req_duration..", "http_req_failed", "http_reqs")},
    }


def cold(name: str) -> list[dict]:
    out = []
    for l in lines(RUNS / "cold_open" / f"{name}.txt"):
        status, copy, body = re.match(r"(\d+)  served by (\S+)  (.*)", l).groups()
        out.append({"status": int(status), "copy": copy, "body": json.loads(body), "line": l})
    return out


def outage(name: str) -> dict:
    with open(RUNS / "outage" / f"{name}-per-second.csv", newline="", encoding="utf-8") as f:
        rows = [{k: int(v) for k, v in r.items()} for r in csv.DictReader(f)]
    t0 = rows[0]["unix_second"]
    events = {}
    for l in lines(RUNS / "outage" / f"{name}-events.txt"):
        t, what = l.split(" ", 1)
        events[what.replace("app-1 ", "")] = round(float(t) - t0, 2)  # seconds after the first second
    return {
        "seconds": [r["unix_second"] - t0 for r in rows],
        "ok": [r["ok"] for r in rows],
        "slow": [r["slow"] for r in rows],
        "failed": [r["failed"] for r in rows],
        "killedAt": events["killed"],
        "startedAt": events["started"],
        "totals": {"ok": sum(r["ok"] for r in rows), "slow": sum(r["slow"] for r in rows), "failed": sum(r["failed"] for r in rows)},
        "k6": k6_numbers(f"outage/{name}"),
    }


def pytest_lines(name: str) -> dict:
    text = lines(RUNS / "tests" / f"{name}.txt")
    tests = [l for l in text if " PASSED" in l or " FAILED" in l]
    return {"tests": tests, "summary": text[-1].strip("= ")}


def events(name: str) -> list[dict]:
    """The kill / start times of an outage run, as written (`app-1 killed`), seconds after the first second."""
    with open(RUNS / "outage" / f"{name}-per-second.csv", newline="", encoding="utf-8") as f:
        t0 = int(next(csv.DictReader(f))["unix_second"])
    out = []
    for l in lines(RUNS / "outage" / f"{name}-events.txt"):
        t, what = l.split(" ", 1)
        out.append({"t": round(float(t) - t0, 2), "what": what})
    return out


def cold_requests() -> dict:
    """What cold_open.py sends: the room, the day of the single run, and each person's start and end (its pair())."""
    src = (HERE / "app" / "cold_open.py").read_text(encoding="utf-8")
    room = re.search(r'"room": "([^"]+)"', src).group(1)
    day = re.search(r'pair\("(\d{4}-\d{2}-\d{2})"\)', src).group(1)
    people = [{"person": p, "start": s, "end": e} for p, s, e in re.findall(r'book\("(\w+)", day, "([\d:]+)", "([\d:]+)"\)', src)]
    return {"room": room, "day": day, "people": people}


def k6_options(name: str) -> dict:
    """A load script's scenario settings (rate per second, duration in seconds, virtual users)."""
    src = (HERE / "load" / f"{name}.js").read_text(encoding="utf-8")
    num = lambda key: (lambda m: int(m.group(1)) if m else None)(re.search(rf"\b{key}: (\d+)", src))
    dur = re.search(r"duration: '(\d+)s'", src)
    return {k: v for k, v in {"rate": num("rate"), "vus": num("vus"), "durationS": int(dur.group(1)) if dur else None}.items() if v is not None}


def shared_test_facts() -> dict:
    """From app/test_shared.py: the back-to-back pair it books, and how the thirty-at-once test is set up."""
    src = (HERE / "app" / "test_shared.py").read_text(encoding="utf-8")
    body = lambda name: re.search(rf"def {name}\(\):\n((?:    .*\n|\n)+)", src).group(1)
    books = lambda text: [{"room": r, "start": s, "end": e, "person": p} for r, s, e, p in re.findall(r'\.book\("(\w+)", slot\("([\d:]+)", "([\d:]+)"\), "(\w+)"\)', text)]
    thirty = body("test_thirty_requests_at_once_one_booking")
    return {
        "backToBack": books(body("test_back_to_back_bookings_are_allowed")),
        "thirty": {
            "threads": int(re.search(r"max_workers=(\d+)", thirty).group(1)),
            "attempts": int(re.search(r"pool\.map\(attempt, range\((\d+)\)\)", thirty).group(1)),
            "copies": int(re.search(r"copies = \[copy\(\) for _ in range\((\d+)\)\]", thirty).group(1)),
            "winners": int(re.search(r"won\.count\(True\) == (\d+)", thirty).group(1)),
        },
    }


def view_path() -> str:
    """The request every load test sends (load/views.js), its ${…} parts as written: /rooms/free?start=…&people=4."""
    src = (HERE / "load" / "views.js").read_text(encoding="utf-8")
    return re.search(r"http\.get\(`\$\{TARGET\}([^`]+)`", src).group(1)


def nginx_settings() -> dict:
    """The failover settings in lb/nginx-3.conf that S14/S15 talk about."""
    src = (HERE / "lb" / "nginx-3.conf").read_text(encoding="utf-8")
    return {
        "maxFails": int(re.search(r"max_fails=(\d+)", src).group(1)),
        "failTimeoutS": int(re.search(r"fail_timeout=(\d+)s", src).group(1)),
        "connectTimeoutS": int(re.search(r"proxy_connect_timeout (\d+)s", src).group(1)),
        "nextUpstream": re.search(r"proxy_next_upstream ([^;]+);", src).group(1),
    }


def commands() -> dict:
    """The commands run_experiments.py ran in the tools container (pytest, the cold open), as typed there."""
    src = (HERE / "run_experiments.py").read_text(encoding="utf-8")
    found = {}
    for args, save in re.findall(r'"tools", ((?:"[^"]+", )+)(?:\w+=\w+, )*save=f?"([^"]+)"', src):
        found[save] = " ".join(re.findall(r'"([^"]+)"', args))
    return {
        "lld01Tests": found["tests/lld01_pytest.txt"],
        "sharedTests": found["tests/shared_pytest.txt"],
        "coldOpen": found["cold_open/{store}-{copies}.txt"],
        "trials": found["cold_open/{store}-{copies}-trials.txt"],
    }


def slow_ms() -> int:
    """The per-second counts' "slow" threshold (run_experiments.py per_second)."""
    src = (HERE / "run_experiments.py").read_text(encoding="utf-8")
    return int(re.search(r'float\(row\["metric_value"\]\) > (\d+)', src).group(1))


data = {
    "environment": lines(RUNS / "environment.txt")[:7],
    "sameAsLld01": lines(HERE / "output_same_as_lld01.txt"),
    "tests": {"lld01": pytest_lines("lld01_pytest"), "shared": pytest_lines("shared_pytest")},
    "coldOpen": {
        "memory1": cold("memory-1"),
        "memory3": cold("memory-3"),
        "postgres3": cold("postgres-3"),
        "trials": {n: lines(RUNS / "cold_open" / f"{n}-trials.txt") for n in ("memory-1", "memory-3", "postgres-3")},
    },
    "capacity": {
        "peak1": k6_numbers("capacity/peak-1-copy"),
        "flat1": k6_numbers("capacity/flat-out-1-copy"),
        "flat3": k6_numbers("capacity/flat-out-3-copies"),
    },
    "outage": {"copies1": outage("1-copy"), "copies3": outage("3-copies")},
    "files": {
        "schema": lines(HERE / "db" / "schema.sql"),
        "nginx3": lines(HERE / "lb" / "nginx-3.conf"),
        "server": lines(HERE / "app" / "server.py"),
        "storePg": lines(HERE / "app" / "store_pg.py"),
    },
    # Added for the kit (2026-11-05): what the runs were asked to do, read from the code that ran them.
    "requests": cold_requests(),
    "load": {"peak": k6_options("peak"), "flatOut": k6_options("flat_out"), "outage": k6_options("outage"), "viewPath": view_path()},
    "events": {"copies1": events("1-copy"), "copies3": events("3-copies")},
    "nginx": nginx_settings(),
    "slowMs": slow_ms(),
    "commands": commands(),
    "sharedTest": shared_test_facts(),
}

TS.parent.mkdir(parents=True, exist_ok=True)
TS.write_text(
    "// Generated by series/07-system-design-hld/hld01-what-is-high-level-design/code/make_hld01_data.py\n"
    "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n\n"
    f"export const HLD01 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
    encoding="utf-8",
    newline="\n",
)

# The numbers the narration says, rounded the way the script says them.
c, o = data["capacity"], data["outage"]
summary = [
    f"peak (35/s, one copy): median {c['peak1']['medMs']:.2f} ms, p99 {c['peak1']['p99Ms']:.2f} ms, failed {c['peak1']['failed']} of {c['peak1']['requests']}",
    f"flat out, one copy: {c['flat1']['perSecond']:.0f}/s ({c['flat1']['perSecond'] / 35:.0f}x the 35/s peak), p99 {c['flat1']['p99Ms']:.0f} ms, failed {c['flat1']['failed']} of {c['flat1']['requests']}",
    f"flat out, three copies: {c['flat3']['perSecond']:.0f}/s ({c['flat3']['perSecond'] / c['flat1']['perSecond']:.2f}x one copy), p99 {c['flat3']['p99Ms']:.0f} ms, failed {c['flat3']['failed']} of {c['flat3']['requests']}",
    f"outage, one copy: killed at {o['copies1']['killedAt']} s, started at {o['copies1']['startedAt']} s; failed {o['copies1']['totals']['failed']} of {o['copies1']['k6']['requests']}",
    f"outage, three copies: killed at {o['copies3']['killedAt']} s, started at {o['copies3']['startedAt']} s; failed {o['copies3']['totals']['failed']} of {o['copies3']['k6']['requests']}, slow (over 500 ms) {o['copies3']['totals']['slow']}",
    *[f"cold open {k}: {v}" for k, v in data["coldOpen"]["trials"].items()],
    f"tests: LLD01 {data['tests']['lld01']['summary']}; shared {data['tests']['shared']['summary']}",
]
(HERE / "output_data_summary.txt").write_text("\n".join(summary) + "\n", encoding="utf-8", newline="\n")
print("\n".join(summary))
print(f"wrote {TS}")
