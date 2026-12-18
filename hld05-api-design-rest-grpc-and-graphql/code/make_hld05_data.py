"""Turns HLD05's saved runs into the video's data file, so no scene retypes a number.

    python make_hld05_data.py
writes remotion/src/episodes/hld05/hld05Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder).
"""
import json
import re
from http import HTTPStatus
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld05" / "hld05Data.ts"


def load(name: str):
    return json.loads((RUNS / name).read_text(encoding="utf-8"))


def lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8").rstrip("\n").split("\n")


# ---- the API's answers, verbatim (runs/shapes) ----
SHAPE_IDS = {  # show.py's names -> the ids the scenes use
    "a room": "room", "book it": "created", "follow the Location": "follow", "the same slot again": "sameSlot",
    "end before start": "endBeforeStart", "broken JSON": "brokenJson", "a room that doesn't exist": "noRoom",
    "cancel it": "cancel", "cancel it again": "cancelAgain", "a verb the resource doesn't have": "wrongVerb",
    "version 1": "v1", "version 2": "v2", "the feed, first page": "feedFirst", "the feed, offset": "feedOffset",
    "an order with a key": "orderKey", "the same key again": "orderKeyAgain", "the same key, another order": "orderKeyOther",
    "GraphQL": "graphql",
}


def shapes() -> dict:
    s = load("shapes/exchanges.json")
    out, free = {}, []
    for e in s["exchanges"]:
        e = {**e, "reason": HTTPStatus(e["status"]).phrase,  # the reason phrase Python's http.server sends
             "pretty": json.dumps(e["json"], indent=2, ensure_ascii=False) if e["json"] is not None else ""}
        if e["name"].startswith("free plan"):
            free.append(e)
        else:
            out[SHAPE_IDS[e["name"]]] = e
    out["freePlan"] = free
    out["grpc"] = s["grpc"]
    return out


# ---- retries (runs/retry) ----
SEEDS = (1, 2, 3)
ORDER_FIELDS = ("actions", "maxTries", "tries", "dropped", "retried", "gaveUp", "replayed", "inProgress", "ordersMade", "extraOrders",
                "chargedOnce", "chargedTwice", "chargedThreePlus", "chargedMoreThanOnce", "notOrdered", "network", "seconds")
BOOKING_FIELDS = ("actions", "maxTries", "tries", "dropped", "retried", "gaveUp", "replayed", "inProgress", "bookingsMade", "told201",
                  "told409", "false409", "true409", "notBooked", "network", "seconds")


def retry() -> dict:
    out = {"seeds": list(SEEDS), "headlineSeed": SEEDS[0]}
    for kind, fields, spread_keys in (("orders", ORDER_FIELDS, ("extraOrders", "chargedMoreThanOnce", "chargedTwice", "chargedThreePlus")),
                                      ("bookings", BOOKING_FIELDS, ("false409", "told201", "bookingsMade"))):
        out[kind] = {}
        for keys in ("no-keys", "keys"):
            runs = {seed: load(f"retry/{kind}-{keys}-seed{seed}.json") for seed in SEEDS}
            head = runs[SEEDS[0]]
            k = "keys" if keys == "keys" else "noKeys"
            out[kind][k] = {f: head[f] for f in fields}
            out[kind][k]["spread"] = {f: [runs[s][f] for s in SEEDS] for f in spread_keys + ("dropped",)}
            out[kind][k]["networkSpread"] = {f: [runs[s]["network"][f] for s in SEEDS] for f in ("lose_request", "lose_answer", "ok")}
            # one cell per action (seed 1), for the 1,000-cell grid: orders made (orders) / final answer + booked (bookings)
            pa = head["perAction"]
            if kind == "orders":
                out[kind][k]["cells"] = [a[4] for a in pa]
            else:
                out[kind][k]["cells"] = [("201" if a[2] == 201 else "409" if a[2] == 409 else "x") + ("+" if a[4] else "-") for a in pa]
        n, nk = out[kind]["noKeys"]["network"], out[kind]["keys"]["network"]
        assert n == nk, f"{kind}: the network dropped different connections with and without keys"
    o = out["orders"]["noKeys"]
    out["computed"] = {  # what the network's odds predict, per action: lost answers before the success = 0.1 / 0.8
        "expectedExtraPerAction": round(0.1 / 0.8, 4), "expectedExtra": round(o["actions"] * 0.1 / 0.8),
        "loseAnswerPct": o["network"]["loseAnswerPct"], "loseRequestPct": o["network"]["loseRequestPct"]}
    return out


def race() -> dict:
    rounds = [load(f"race/round-{n}.json") for n in (1, 2, 3)]
    keep = ("round", "pairs", "requests", "ordersMade", "duplicates", "meetingsWithOneOrder", "sameOrderBothCopies",
            "answers", "pairsThatSaw409", "seconds")
    return {"rounds": [{k: r[k] for k in keep} for r in rounds], "pairs": rounds[0]["pairs"],
            "ordersMade": [r["ordersMade"] for r in rounds], "duplicates": [r["duplicates"] for r in rounds],
            "saw409": [r["answers"].get("409 in progress", 0) for r in rounds],
            "pairsThatSaw409": [r["pairsThatSaw409"] for r in rounds],
            "roundCount": len(rounds), "totalPairs": sum(r["pairs"] for r in rounds),
            "totalPairsThatSaw409": sum(r["pairsThatSaw409"] for r in rounds),
            "totalDuplicates": sum(r["duplicates"] for r in rounds),
            "everyMeetingOneOrder": all(r["meetingsWithOneOrder"] == r["pairs"] for r in rounds)}


def scroll() -> dict:
    runs = {s: load(f"scroll/seed-{s}.json") for s in SEEDS}
    keep = ("rowsShown", "uniqueRows", "duplicates", "skipped", "newBookings", "cancelled", "cancelledPassed",
            "newRowsShown", "deepestOldRow")
    out = {"seeds": list(SEEDS), "pageSize": runs[1]["pageSize"], "pages": runs[1]["pages"]}
    for mode in ("offset", "cursor"):
        out[mode] = {**{k: runs[1][mode][k] for k in keep},
                     "spread": {k: [runs[s][mode][k] for s in SEEDS] for k in ("duplicates", "skipped", "newBookings", "cancelled")},
                     "perPage": [{k: p[k] for k in ("page", "new", "cancelled", "repeats", "ids", "repeat")} | {"passed": p.get("cancelledWasPassed", False)}
                                 for p in runs[1][mode]["perPage"]]}
    return out


def deep() -> dict:
    d = load("deep/pages.json")
    points = []
    for page in d["pages"]:
        pt = {"page": page, "offsetRows": (page - 1) * d["pageSize"]}
        for m in ("offset", "cursor"):
            rs = [{"round": r["round"], **r["pages"][str(page)][m]} for r in d["rounds"]]
            best = min(rs, key=lambda r: r["medMs"])  # the fastest round's median: a pause only ever adds time
            pt[m] = {"medMs": best["medMs"], "round": best["round"], "rounds": [r["medMs"] for r in rs]}
        points.append(pt)

    def scanned(plan: list[str]) -> int:  # rows the index scan produced (Postgres's own count)
        return next(int(m[1]) for l in plan if " Scan" in l and (m := re.search(r"rows=(\d+)", l)))
    ex = d["explain"]
    return {"rows": d["rows"], "added": d["added"], "loadSeconds": d["loadSeconds"], "pageSize": d["pageSize"],
            "callsPerMeasurement": d["callsPerMeasurement"], "roundCount": len(d["rounds"]), "points": points,
            "explain": {"page": ex["page"], "offset": ex["offset"], "cursor": ex["cursor"],
                        "offsetRowsRead": scanned(ex["offset"]), "cursorRowsRead": scanned(ex["cursor"])},
            "deepest": points[-1], "first": points[0],
            "ratioDeepest": round(points[-1]["offset"]["medMs"] / points[-1]["cursor"]["medMs"])}


def wire() -> dict:
    w = load("wire/compare.json")
    time = {}
    for kind in ("json", "json-gzip", "grpc"):
        rs = [{"round": r["round"], **r[kind]} for r in w["rounds"]]
        best = min(rs, key=lambda r: r["medMs"])
        time[kind] = {"medMs": best["medMs"], "p99Ms": best["p99Ms"], "perSecond": best["perSecond"], "round": best["round"],
                      "rounds": [{"medMs": r["medMs"], "p99Ms": r["p99Ms"], "perSecond": r["perSecond"]} for r in rs]}
    b = w["bodyBytes"]
    return {"room": w["room"], "limit": w["limit"], "calls": w["calls"], "warmup": w["warmup"], "roundCount": len(w["rounds"]),
            "bodyBytes": {"json": b["json"], "jsonGzip": b["json-gzip"], "grpc": b["grpc"]}, "grpcFrameBytes": w["grpcFrameBytes"],
            "ratios": {"grpcOfJson": round(b["grpc"] / b["json"], 3), "gzipOfJson": round(b["json-gzip"] / b["json"], 3)},
            "wire": {"json": w["wire"]["json"], "jsonGzip": w["wire"]["json-gzip"], "grpc": w["wire"]["grpc"]},
            "time": {"json": time["json"], "jsonGzip": time["json-gzip"], "grpc": time["grpc"]},
            "jsonBody": w["jsonBody"], "protobufText": w["protobufText"], "protobufHex": w["protobufHex"]}


def screen() -> dict:
    s = load("screen/rooms-screen.json")
    for v in (s["rest"], s["graphql"]["naive"], s["graphql"]["batched"]):  # the count is an int; the list adds up to it
        assert isinstance(v["sqlQueries"], int) and v["sqlQueries"] == sum(q["calls"] for q in v["sql"]), "rerun screen"
    pick = ("requests", "requestBodyBytes", "responseBodyBytes", "wireUpBytes", "wireDownBytes", "sqlQueries", "sql")
    return {"rooms": s["rooms"], "next": s["next"], "from": s["from"], "query": s["query"], "screen": s["screen"],
            "rest": {**{k: s["rest"][k] for k in pick}, "calls": s["rest"]["calls"],
                     "roomsAnswer": s["rest"]["roomsAnswer"], "firstRoomAnswer": s["rest"]["firstRoomAnswer"]},
            "graphqlNaive": {k: s["graphql"]["naive"][k] for k in pick},
            "graphqlBatched": {**{k: s["graphql"]["batched"][k] for k in pick}, "answer": s["graphql"]["batched"]["answer"],
                               "answerPretty": json.dumps(json.loads(s["graphql"]["batched"]["answer"]), indent=2)}}


def code() -> dict:
    """The real files, for the code cards (scenes pick line ranges by text)."""
    app, client = HERE / "app", HERE / "client"
    return {
        "proto": lines(app / "booking.proto"), "api": lines(app / "api.py"), "idempotency": lines(app / "idempotency.py"),
        "graphql": lines(app / "graphql_api.py"), "rpcServer": lines(app / "rpc_server.py"), "db": lines(app / "db.py"),
        "netproxy": lines(app / "netproxy.py"), "retryClient": lines(client / "retry.py"), "apiSql": lines(HERE / "db" / "api.sql"),
    }


# Quoted verbatim from the primary sources in ../sources.md (read 2026-12-15).
QUOTES = {
    "rfc9110Idempotent": {"lead": "A request method is idempotent if", "text": "the intended effect on the server of multiple identical requests with that method is the same as the effect for a single such request",
                          "source": "RFC 9110, HTTP Semantics, §9.2.2 (2022)"},
    "rfc9110Which": {"text": "PUT, DELETE, and safe request methods are idempotent.", "source": "RFC 9110, §9.2.2"},
    "rfc9110Retry": {"text": "the request can be repeated automatically if a communication failure occurs before the client is able to read the server's response.",
                     "source": "RFC 9110, §9.2.2"},
    "rfc9110NoRetryPost": {"text": "A client SHOULD NOT automatically retry a request with a non-idempotent method", "source": "RFC 9110, §9.2.2"},
    "rfc9110Safe": {"text": "Request methods are considered \"safe\" if their defined semantics are essentially read-only", "source": "RFC 9110, §9.2.1"},
    "rfc9110Created": {"lead": "The created resource", "text": "is identified by either a Location header field in the response or, if no Location header field is received, by the target URI.",
                       "source": "RFC 9110, §15.3.2 201 Created"},
    "rfc9110Conflict": {"text": "the request could not be completed due to a conflict with the current state of the target resource.", "source": "RFC 9110, §15.5.10 409 Conflict"},
    "rfc9110Unprocessable": {"text": "the syntax of the request content is correct, but it was unable to process the contained instructions.",
                             "source": "RFC 9110, §15.5.21 422 Unprocessable Content"},
    "rfc6585TooMany": {"text": "The 429 status code indicates that the user has sent too many requests in a given amount of time (\"rate limiting\").",
                       "source": "RFC 6585, §4 (2012)"},
    "rfc9457": {"text": "this specification defines simple JSON [JSON] and XML [XML] document formats to describe the specifics of a problem encountered -- \"problem details\".",
                "source": "RFC 9457, Problem Details for HTTP APIs, §1 (2023)"},
    "idemDraftPurpose": {"text": "The HTTP Idempotency-Key request header field can be used to make non-idempotent HTTP methods such as POST or PATCH fault-tolerant.",
                         "source": "IETF draft-ietf-httpapi-idempotency-key-header-09, Abstract (Nov 2026)"},
    "idemDraftUuid": {"text": "It is RECOMMENDED that a UUID [RFC9562] or a similar random identifier be used as an idempotency key.",
                      "source": "draft-ietf-httpapi-idempotency-key-header-09, §2.2"},
    "idemDraft409": {"text": "If the request is retried, while the original request is still being processed, the resource SHOULD reply with an HTTP 409 status code",
                     "source": "draft-ietf-httpapi-idempotency-key-header-09, §2.7"},
    "idemDraft422": {"text": "If there is an attempt to reuse an idempotency key with a different request payload, the resource SHOULD reply with an HTTP 422 status code",
                     "source": "draft-ietf-httpapi-idempotency-key-header-09, §2.7"},
    "stripeWhat": {"text": "The API supports idempotency for safely retrying requests without accidentally performing the same operation twice.",
                   "source": "Stripe API reference, Idempotent requests"},
    "stripeConnection": {"text": "if a connection error occurs, you can safely repeat the request without risk of creating a second object or performing the update twice.",
                         "source": "Stripe API reference, Idempotent requests"},
    "stripe409": {"text": "If a 409 indicates that another request with the same key is still executing, wait and retry with that key and the same parameters.",
                  "source": "Stripe docs, Advanced error handling"},
    "stripeReplayed": {"text": "To identify a previously executed response that’s being replayed from the server, look for the header Idempotent-Replayed: true.",
                       "source": "Stripe docs, Advanced error handling"},
    "stripeKeys24h": {"lead": "Stripe (API v1) removes idempotency keys", "text": "after they're at least 24 hours old",
                      "source": "Stripe API reference, Idempotent requests"},
    "fieldingResource": {"text": "Any information that can be named can be a resource", "source": "Roy T. Fielding, Architectural Styles and the Design of Network-based Software Architectures, PhD dissertation, UC Irvine, 2000, §5.2.1.1"},
    "fieldingKey": {"text": "The key abstraction of information in REST is a resource.", "source": "Fielding, 2000, §5.2.1.1"},
    "postgresOffset": {"text": "The rows skipped by an OFFSET clause still have to be computed inside the server; therefore a large OFFSET might be inefficient.",
                       "source": "PostgreSQL 16 documentation, 7.6 LIMIT and OFFSET"},
    "grpcLaunch": {"text": "It's BSD licensed, based on the recently finalized HTTP/2 standard", "source": "Google Developers Blog, Introducing gRPC, a new open source HTTP/2 RPC Framework, 26 Feb 2015"},
    "grpcFeatures": {"text": "bidirectional streaming, flow control, header compression", "source": "Google Developers Blog, 26 Feb 2015"},
    "grpcStubby": {"text": "Google has been using a single general-purpose RPC infrastructure called Stubby", "source": "Louis Ryan, gRPC Motivation and Design Principles, grpc.io, 8 Sep 2015"},
    "protobuf": {"text": "It’s like JSON, except it’s smaller and faster, and it generates native language bindings.", "source": "protobuf.dev, Overview"},
    "graphqlOrigin": {"text": "Back in 2012, we began an effort to rebuild Facebook's native mobile applications.", "source": "Lee Byron, GraphQL: A data query language, Engineering at Meta, 14 Sep 2015"},
    "graphqlShape": {"text": "The shape of the returned data is determined entirely by the client's query.", "source": "Lee Byron, 14 Sep 2015"},
    "graphqlSpec": {"text": "GraphQL was originally created in 2012 and the development of this open standard started in 2015.", "source": "GraphQL specification, September 2026 edition, Introduction"},
    "graphqlCaching": {"text": "In an endpoint-based API, clients can use HTTP caching to avoid refetching resources and to identify when two resources are the same.",
                       "source": "graphql.org, Learn: Caching"},
    "graphqlCost": {"text": "By applying weights to the types and fields in a schema, you can estimate the cost of incoming requests",
                    "source": "graphql.org, Learn: Security"},
    "dataloader": {"text": "DataLoader will coalesce all individual loads which occur within a single frame of execution", "source": "graphql/dataloader README (GitHub)"},
}


FIELD_GUIDE = """
Fields (times in ms; bytes and counts exact for the seeds used; one laptop, see environment):
environment      the machine and the versions (runs/environment.txt)
shapes.<id>      one real answer of each kind (client/show.py): method, path, requestHeaders, requestBody, status,
                 reason (HTTP reason phrase), headers (the shown ones), body (verbatim), json, pretty;
                 ids: room created follow sameSlot endBeforeStart brokenJson noRoom cancel cancelAgain wrongVerb v1 v2
                 feedFirst feedOffset orderKey orderKeyAgain orderKeyOther graphql; freePlan[6] (the 6th is the 429);
                 grpc {request, reply, replyBytes, missingRoom}
retry.<orders|bookings>.<noKeys|keys>
                 1,000 actions through the flaky proxy, seed 1 (headline): actions, maxTries, tries, dropped, retried,
                 gaveUp, replayed, inProgress, network {connections, ok, lose_request, lose_answer, loseRequestPct,
                 loseAnswerPct}; orders: ordersMade extraOrders chargedOnce chargedTwice chargedThreePlus
                 chargedMoreThanOnce notOrdered; bookings: bookingsMade told201 told409 false409 true409 notBooked;
                 spread {field: [seed1, seed2, seed3]}, networkSpread; cells[1000], one per action in order
                 (orders: orders made for that meeting; bookings: final answer + whether the booking exists:
                 "201+" told 201 and booked, "409+" told taken but booked, "x+" / "x-" gave up)
retry.computed   what the network's odds predict (computed, not measured): 1,000 x 0.1 / 0.8
race             500 pairs of the same order + key at the same moment, 3 rounds: rounds[], ordersMade[], duplicates[],
                 saw409[], pairsThatSaw409[], roundCount, totalPairs, totalPairsThatSaw409, totalDuplicates,
                 everyMeetingOneOrder
scroll           25 pages of 20 while the office books and cancels (seed 1 shown): offset / cursor {rowsShown,
                 uniqueRows, duplicates, skipped, newBookings, cancelled, cancelledPassed, spread (seeds 1-3),
                 perPage[] {page, new, cancelled, passed, ids, repeat[], repeats}}
deep             a million rows: points[] {page, offsetRows, offset / cursor {medMs = the fastest round's median of
                 11 calls, round, rounds[] = every round's median}}, explain {offset, cursor: Postgres's plans,
                 offsetRowsRead, cursorRowsRead}, deepest, first, ratioDeepest
wire             room 4B's next 20 bookings: bodyBytes {json, jsonGzip, grpc}, grpcFrameBytes, ratios,
                 wire.<kind> {upPerCall, downPerCall, totalPerCall} (bytes on the wire, 1,000 calls),
                 time.<kind> {medMs, p99Ms, perSecond: the fastest of 5 rounds of 1,000 calls; rounds[]},
                 jsonBody, protobufText, protobufHex
screen           10 rooms x next 3 titles: rest / graphqlNaive / graphqlBatched {requests, requestBodyBytes,
                 responseBodyBytes, wireUpBytes, wireDownBytes, sqlQueries (pg_stat_statements), sql[] {calls,
                 query}}; query, screen, graphqlBatched.answerPretty
code.<name>      the real files, line by line: proto api idempotency graphql rpcServer db netproxy retryClient apiSql
quotes.<id>      verbatim quotes with their sources (sources.md)
"""


if __name__ == "__main__":
    data = {
        "environment": lines(RUNS / "environment.txt"),
        "shapes": shapes(),
        "retry": retry(),
        "race": race(),
        "scroll": scroll(),
        "deep": deep(),
        "wire": wire(),
        "screen": screen(),
        "code": code(),
        "quotes": QUOTES,
    }
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld05-api-design-rest-grpc-and-graphql/code/make_hld05_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n//\n"
        + "".join(("// " + line).rstrip() + "\n" for line in FIELD_GUIDE.strip("\n").split("\n")) + "\n"
        + f"export const HLD05 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")

    r, sc, dp, w, sn, rc = data["retry"], data["scroll"], data["deep"], data["wire"], data["screen"], data["race"]
    s = ["HLD05 numbers (from runs/):", ""]
    for kind in ("orders", "bookings"):
        for k in ("noKeys", "keys"):
            v = r[kind][k]
            s.append(f"retry {kind} {k} (seed {r['headlineSeed']}): " + ", ".join(f"{f}={v[f]}" for f in v if f not in ("cells", "spread", "networkSpread")))
            s.append(f"    spread over seeds {r['seeds']}: {v['spread']}; network {v['networkSpread']}")
    s.append(f"retry computed: {r['computed']}")
    s.append(f"race: pairs {rc['pairs']}, orders made {rc['ordersMade']}, duplicates {rc['duplicates']}, 409 in progress seen {rc['saw409']}, pairs that saw one {rc['pairsThatSaw409']}")
    s.append("")
    for mode in ("offset", "cursor"):
        v = sc[mode]
        s.append(f"scroll {mode} (seed 1, {sc['pages']} pages of {sc['pageSize']}): shown {v['rowsShown']}, duplicates {v['duplicates']}, "
                 f"skipped {v['skipped']}, new bookings {v['newBookings']}, cancelled {v['cancelled']} ({v['cancelledPassed']} already passed); spread {v['spread']}")
    s.append("")
    s.append(f"deep: {dp['rows']:,} rows ({dp['added']:,} added in {dp['loadSeconds']} s); median of {dp['callsPerMeasurement']} calls, fastest of {dp['roundCount']} rounds")
    for p in dp["points"]:
        s.append(f"    page {p['page']:>6} (offset {p['offsetRows']:>7}): offset {p['offset']['medMs']} ms {p['offset']['rounds']}, cursor {p['cursor']['medMs']} ms {p['cursor']['rounds']}")
    s.append(f"    explain page {dp['explain']['page']}: offset read {dp['explain']['offsetRowsRead']:,} rows, cursor read {dp['explain']['cursorRowsRead']:,}; ratio {dp['ratioDeepest']}x")
    s.append("")
    s.append(f"wire: body bytes {w['bodyBytes']} (grpc frame {w['grpcFrameBytes']}), ratios {w['ratios']}")
    for k, v in w["wire"].items():
        s.append(f"    on the wire {k}: {v['upPerCall']} up + {v['downPerCall']} down = {v['totalPerCall']} bytes a call")
    for k, v in w["time"].items():
        s.append(f"    time {k}: median {v['medMs']} ms (p99 {v['p99Ms']}, {v['perSecond']} / s, round {v['round']}); rounds {[x['medMs'] for x in v['rounds']]}")
    s.append("")
    for k in ("rest", "graphqlNaive", "graphqlBatched"):
        v = sn[k]
        s.append(f"screen {k}: {v['requests']} requests, request bodies {v['requestBodyBytes']} B, answers {v['responseBodyBytes']} B, "
                 f"wire {v['wireUpBytes']} up / {v['wireDownBytes']} down, SQL queries {v['sqlQueries']}")
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))
