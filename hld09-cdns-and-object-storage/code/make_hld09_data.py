"""Turns HLD09's saved runs into the video's data file, so no scene retypes a number.

    python make_hld09_data.py
writes remotion/src/episodes/hld09/hld09Data.ts and output_data_summary.txt (the numbers the script says).
Only runs inside the video project (it writes into its remotion/ folder).
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUNS = HERE / "runs"
TS = HERE.parents[3] / "remotion" / "src" / "episodes" / "hld09" / "hld09Data.ts"
MB = 1_000_000            # sizes on screen in decimal megabytes (MB) and kilobytes (KB), as file managers show them

# The interview's estimate (computed, every assumption shown in amber on screen)
EST = {"users": 50_000_000, "photoKB": 200, "dailyActivePct": 20, "photosSeenPerDay": 50, "secondsPerDay": 100_000,
       "peakX": 2, "hitPct": 99}


DOC = """//
// What's in it (sizes in bytes unless the name says MB / KB; times in ms unless it says seconds):
//   blobs      1,000 users' photos in Postgres (bytea, database "blobs") vs only their names (database "keys"):
//              photos {photos, totalBytes, totalMB, avgKB, minBytes, maxBytes}; sizes.<blobs|keys> {beforeMB, afterMB,
//              usersMB, …Bytes}; growthX (computed); dumps.<db>.<plain|custom|custom-uncompressed> {seconds, mb, bytes, round, rounds[]}
//              (pg_dump -Fp / -Fc / -Fc -Z0, the fastest of 3 rounds; busybox time, 10 ms steps); dumpVsPhotos (computed); serve.<db|url> (k6, 8 people, 20 s:
//              perSecond, medMs, p99Ms, mbPerSecond, bytesPerRequest, failed; round = the lowest p99; rounds[]); serve.x
//   uploads    50 photos through the app (proxied) vs presigned: perPhoto {bytesIn, bytesOut, bytesToStore,
//              bytesThroughApp (exact), cpuMs (the fastest of 3 rounds)}, rounds[]; rules[] {case, status, who, code, message}
//   multipart  a 64 MB file cut at 44 MB: onePut {firstTry, keptAfterCut, secondTry, bytesSentInAll, complete},
//              multipart {partsBeforeCut[], listedAfterCut[], kept[], missing[], bytesSentAfterCut, etag, complete};
//              sizeMB, partMB, cutAtMB, onePutMB {first, second, all}, multipartMB {beforeCut, afterCut, all}
//   edge       nginx edges in front of an origin 80 ms away (simulated): cold / warm (k6, one person, every photo once:
//              medMs, p99Ms, cache {MISS|HIT: count}, originTrips, rounds[]); crowd.<on|off> (the cache lock; 20 people,
//              10,000 requests: runs[] {originTrips, hitPct, mostTripsForOnePhoto, cache}); change (one photo with a 10 s
//              max-age: steps[] {t, step, cache, picture, ms}, trips[] {t, status, bytes}, staleSeconds, newNameSeconds);
//              twoEdges {prewarm, users, total: origin trips by edge; a, b}
//   s3Limits   quoted from the S3 docs;  estimate: the interview's numbers (computed)
//   code       the real files, line by line;  quotes: verbatim, with their sources (see sources.md)

"""


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def load(name: str):
    return json.loads(text(RUNS / name))


def lines(path: Path) -> list[str]:
    return text(path).rstrip("\n").split("\n")


def k6(name: str) -> dict:
    """The numbers from a k6 summary export, plus its key text lines, verbatim."""
    m = load(f"{name}.json")["metrics"]
    d = m["http_req_duration"]
    out = lines(RUNS / f"{name}.txt")
    pick = lambda key: next((l.strip() for l in out if l.strip().startswith(key)), "")
    r = {
        "requests": m["http_reqs"]["count"],
        "perSecond": round(m["http_reqs"]["rate"], 1),
        "failed": m["http_req_failed"]["passes"],     # k6 counts a failed request as a "pass" of this rate
        "avgMs": round(d["avg"], 2),
        "medMs": round(d["med"], 2),
        "p95Ms": round(d["p(95)"], 2),
        "p99Ms": round(d["p(99)"], 2),
        "maxMs": round(d["max"], 2),
        "bytesReceived": m["data_received"]["count"],
        "bytesPerSecond": round(m["data_received"]["rate"]),
        "text": {k: pick(k) for k in ("http_req_duration..", "http_reqs", "http_req_failed", "data_received")},
    }
    r["bytesPerRequest"] = round(r["bytesReceived"] / r["requests"])
    r["mbPerSecond"] = round(r["bytesPerSecond"] / MB, 1)
    cache = {k[len("edge_"):]: v["count"] for k, v in m.items() if k.startswith("edge_")}
    if cache:
        r["cache"] = cache
    return r


def fastest(rounds: list[dict]) -> dict:
    """The fastest round by p99 stands for the case: a pause on the laptop only ever adds delay (Python's timeit docs
    give the same advice for repeated timings). Every round is kept and drawn."""
    return min(rounds, key=lambda r: r["p99Ms"])


def keep(r: dict, *keys: str) -> dict:
    return {k: r[k] for k in keys if k in r}


def code_lines(path: Path) -> list[str]:
    return lines(path)


# Quoted verbatim from the primary sources in ../sources.md (read 2026-12-15).
QUOTES = {
    "s3Object": {"text": "An object is a file and any metadata that describes the file. A bucket is a container for objects.",
                 "source": "Amazon S3 User Guide, What is Amazon S3? (How Amazon S3 works)"},
    "s3Key": {"text": "Each object has a key (or key name), which is the unique identifier for the object within the bucket.",
              "source": "Amazon S3 User Guide, What is Amazon S3?"},
    "s3Launch": {"text": "Amazon S3 is storage for the Internet.",
                 "source": "AWS What's New, Announcing Amazon S3 - Simple Storage Service, 14 March 2006"},
    "s3Consistency": {"text": "Amazon S3 provides strong read-after-write consistency for PUT and DELETE requests of objects in your Amazon S3 bucket in all AWS Regions.",
                      "source": "Amazon S3 User Guide, Amazon S3 data consistency model"},
    "s3Atomic": {"text": "you will get either the old data or the new data, but never partial or corrupt data.",
                 "source": "Amazon S3 User Guide, Amazon S3 data consistency model"},
    "presignedWhat": {"text": "You can use presigned URLs to grant time-limited access to objects in Amazon S3 without updating your bucket policy.",
                      "source": "Amazon S3 User Guide, Download and upload objects with presigned URLs"},
    "presignedBearer": {"text": "presigned URLs are bearer tokens that grant access to those who possess them.",
                        "source": "Amazon S3 User Guide, Download and upload objects with presigned URLs"},
    "presignedLocal": {"text": "Creating a presigned URL happens locally, so Amazon S3 doesn't generate an issuance event.",
                       "source": "Amazon S3 User Guide, Download and upload objects with presigned URLs"},
    "presigned7days": {"text": "If you use the AWS CLI or AWS SDKs, the expiration time can be set as high as 7 days.",
                       "source": "Amazon S3 User Guide, Download and upload objects with presigned URLs"},
    "multipart100MB": {"text": "In general, when your object size reaches 100 MB, you should consider using multipart uploads instead of uploading the object in a single operation.",
                       "source": "Amazon S3 User Guide, Amazon S3 multipart upload limits"},
    "nginxLock": {"text": "only one request at a time will be allowed to populate a new cache element … by passing a request to a proxied server.",
                  "source": "nginx docs, ngx_http_proxy_module, proxy_cache_lock"},
    "nginxRevalidate": {"text": "Enables revalidation of expired cache items using conditional requests with the \"If-Modified-Since\" and \"If-None-Match\" header fields.",
                        "source": "nginx docs, ngx_http_proxy_module, proxy_cache_revalidate"},
    "nginxPurge": {"text": "This functionality is available as part of our commercial subscription.",
                   "source": "nginx docs, ngx_http_proxy_module, proxy_cache_purge"},
    "nginxStatus": {"text": "The status can be either “MISS”, “BYPASS”, “EXPIRED”, “STALE”, “UPDATING”, “REVALIDATED”, or “HIT”.",
                    "source": "nginx docs, ngx_http_upstream_module, $upstream_cache_status"},
    "rfcGoal": {"text": "The goal of HTTP caching is significantly improving performance by reusing a prior response message",
                "source": "RFC 9111, HTTP Caching (2022), section 1"},
    "rfcFresh": {"text": "A \"fresh\" response is one whose age has not yet exceeded its freshness lifetime.",
                 "source": "RFC 9111, section 4.2"},
    "rfcMaxAge": {"text": "the response is to be considered stale after its age is greater than the specified number of seconds.",
                  "source": "RFC 9111, section 5.2.2.1 (max-age)"},
    "rfc304": {"text": "A 304 (Not Modified) response status code indicates that the stored response can be updated and reused",
               "source": "RFC 9111, section 4.3.3"},
    "haystackScale": {"text": "Facebook currently stores over 260 billion images, which translates to over 20 petabytes of data.",
                      "source": "Beaver et al., Finding a needle in Haystack: Facebook's photo storage, OSDI 2010"},
    "haystackWeek": {"text": "Users upload one billion new photos (∼60 terabytes) each week and Facebook serves over one million images per second at peak.",
                     "source": "Beaver et al., Haystack, OSDI 2010"},
    "haystackOnce": {"text": "data is written once, read often, never modified, and rarely deleted.",
                     "source": "Beaver et al., Haystack, OSDI 2010, section 1"},
    "haystackCdn": {"text": "we have to rely on content delivery networks (CDNs) … to serve the majority of read traffic.",
                    "source": "Beaver et al., Haystack, OSDI 2010, section 1 (citation number left out)"},
    "seaweedHaystack": {"text": "The blob store started from Facebook's Haystack",
                        "source": "SeaweedFS README (github.com/seaweedfs/seaweedfs)"},
    "kargerHash": {"text": "Our caching protocols are based on a special kind of hashing that we call consistent hashing.",
                   "source": "Karger, Lehman, Leighton, Levine, Lewin, Panigrahy, Consistent Hashing and Random Trees, STOC 1997"},
    "kargerHotSpots": {"text": "Hot spots occur any time a large number of clients wish to simultaneously access data from a single server.",
                       "source": "Karger et al., STOC 1997, section 1"},
    "akamai1998": {"text": "on August 20, 1998, Dr. Leighton and Mr. Lewin incorporated Akamai",
                   "source": "Akamai, Company history (akamai.com)"},
    "minioArchived": {"text": "THIS REPOSITORY IS NO LONGER MAINTAINED.",
                      "source": "github.com/minio/minio README (archived by the owner on 25 April 2026)"},
}

# From the Amazon S3 User Guide (quoted · S3 docs), for the multipart scene.
S3_LIMITS = {"partMin": "5 MiB", "partMax": "5 GiB", "maxParts": 10_000, "maxObject": "48.8 TiB",
             "lastPart": "no minimum", "presignedMaxDays": 7,
             "source": "Amazon S3 User Guide, Amazon S3 multipart upload limits; presigned URLs (read 2026-12-15)"}


def blobs() -> dict:
    photos = load("blobs/photos.json")
    before, after = load("blobs/sizes.json")
    dumps = load("blobs/dumps.json")
    out = {"photos": {**photos, "avgKB": round(photos["avgBytes"] / 1000), "totalMB": round(photos["totalBytes"] / MB, 1)},
           "bookings": after["blobs"]["bookings"], "users": after["blobs"]["users"], "sizes": {}, "dumps": {}}
    for db in ("blobs", "keys"):
        out["sizes"][db] = {
            "beforeMB": round(before[db]["databaseBytes"] / MB, 1), "afterMB": round(after[db]["databaseBytes"] / MB, 1),
            "beforeBytes": before[db]["databaseBytes"], "afterBytes": after[db]["databaseBytes"],
            "usersMB": round(after[db]["usersBytes"] / MB, 2), "usersBytes": after[db]["usersBytes"]}
        out["dumps"][db] = {}
        for fmt in ("plain", "custom", "custom-uncompressed"):
            rows = [d for d in dumps if d["db"] == db and d["format"] == fmt]
            if not rows:
                continue
            best = min(rows, key=lambda d: d["seconds"])     # the fastest round, as for every timing
            out["dumps"][db][fmt] = {"seconds": best["seconds"], "round": best["round"], "bytes": best["bytes"],
                                     "mb": round(best["bytes"] / MB, 1),
                                     "rounds": [{"round": d["round"], "seconds": d["seconds"], "bytes": d["bytes"]} for d in rows]}
    s = out["sizes"]
    out["growthX"] = round(s["blobs"]["afterBytes"] / s["blobs"]["beforeBytes"], 1)      # computed
    p = out["dumps"]
    out["dumpVsPhotos"] = round(p["blobs"]["plain"]["bytes"] / photos["totalBytes"], 2)   # computed
    serve = {}
    for mode in ("db", "url"):
        rounds = [{"round": r, **k6(f"blobs/serve-{mode}-round-{r}")} for r in (1, 2, 3)]
        best = fastest(rounds)
        serve[mode] = {**best, "rounds": [keep(r, "round", "perSecond", "medMs", "p99Ms", "mbPerSecond", "failed") for r in rounds]}
    serve["x"] = round(serve["url"]["perSecond"] / serve["db"]["perSecond"], 1)   # computed
    out["serve"] = serve
    return out


def uploads() -> dict:
    u = load("uploads/uploads.json")
    out = {"rules": u["rules"], "uploadSeconds": u["uploadSeconds"], "uploadMinutes": u["uploadSeconds"] / 60,
           "maxBytes": u["maxBytes"], "maxMB": u["maxBytes"] / MB, "tooBigBytes": u["tooBigBytes"],
           "sixMB": u["tooBigBytes"] / MB}
    for way in ("proxied", "presigned"):
        rows = [r for r in u["runs"] if r["way"] == way]
        n = rows[0]["photos"]
        assert all(r[k] == rows[0][k] for r in rows for k in ("bytesIn", "bytesOut", "bytesToStore")), "bytes differ between rounds"
        best = min(rows, key=lambda r: r["cpuSeconds"])         # CPU time: the fastest round
        out[way] = {"photos": n, "photoBytes": rows[0]["photoBytes"],
                    "perPhoto": {"bytesIn": round(rows[0]["bytesIn"] / n), "bytesOut": round(rows[0]["bytesOut"] / n),
                                 "bytesToStore": round(rows[0]["bytesToStore"] / n),
                                 "bytesThroughApp": round((rows[0]["bytesIn"] + rows[0]["bytesOut"] + rows[0]["bytesToStore"]) / n),
                                 "kbThroughApp": round((rows[0]["bytesIn"] + rows[0]["bytesOut"] + rows[0]["bytesToStore"]) / n / 1000, 1),
                                 "cpuMs": round(1000 * best["cpuSeconds"] / n, 2)},
                    "round": best["round"],
                    "rounds": [{"round": r["round"], "cpuMsPerPhoto": round(1000 * r["cpuSeconds"] / n, 2),
                                "wallMsPerPhoto": round(1000 * r["wallSeconds"] / n, 2)} for r in rows]}
    out["photoAvgBytes"] = round(out["proxied"]["photoBytes"] / out["proxied"]["photos"])
    return out


def multipart() -> dict:
    m = load("multipart/multipart.json")
    mb = lambda b: round(b / MB, 2)
    return {**m, "keptCount": len(m["multipart"]["kept"]), "missingCount": len(m["multipart"]["missing"]),
            "sizeMB": mb(m["sizeBytes"]), "partMB": mb(m["partBytes"]), "cutAtMB": mb(m["cutAtBytes"]),
            "onePutMB": {"first": mb(m["onePut"]["firstTry"]["bytesSent"]), "second": mb(m["onePut"]["secondTry"]["bytesSent"]),
                         "all": mb(m["onePut"]["bytesSentInAll"])},
            "multipartMB": {"beforeCut": mb(m["multipart"]["bytesSentBeforeCut"]), "afterCut": mb(m["multipart"]["bytesSentAfterCut"]),
                            "all": mb(m["multipart"]["bytesSentInAll"])}}


def edge() -> dict:
    photos = load("edge/photos.json")
    out = {"photos": photos["photos"], "avgKB": round(photos["avgBytes"] / 1000), "delayMs": 80}
    for p in ("cold", "warm"):
        rounds = [{"round": r, **k6(f"edge/{p}-round-{r}"), "originTrips": load(f"edge/trips-round-{r}.json")[p]["count"]}
                  for r in (1, 2, 3)]
        best = fastest(rounds)
        out[p] = {**best, "rounds": [keep(r, "round", "medMs", "p99Ms", "avgMs", "originTrips", "cache") for r in rounds]}
    out["requestsColdWarm"] = out["cold"]["requests"] + out["warm"]["requests"]
    crowd = {}
    for lock in ("on", "off"):
        runs = []
        for r in (1, 2, 3):
            s = k6(f"edge/crowd-lock-{lock}-round-{r}")
            o = load(f"edge/crowd-lock-{lock}-round-{r}-origin.json")
            runs.append({"round": r, **keep(s, "requests", "perSecond", "medMs", "p99Ms", "cache", "failed"), **o,
                         "hitPct": round(100 * s.get("cache", {}).get("HIT", 0) / s["requests"], 2),
                         "servedAtEdgePct": round(100 * (1 - o["originTrips"] / s["requests"]), 2)})   # computed
        trips = [x["originTrips"] for x in runs]
        crowd[lock] = {"runs": runs, "originTripsMin": min(trips), "originTripsMax": max(trips),
                       "mostTripsForOnePhotoMax": max(x["mostTripsForOnePhoto"] for x in runs),
                       "servedAtEdgePctMin": min(x["servedAtEdgePct"] for x in runs),
                       "requests": runs[0]["requests"]}
    out["crowd"] = crowd
    change = load("edge/change.json")
    out["change"] = change
    out["change"]["revalidated"] = next(t for t in change["trips"] if t["status"] == 304)
    out["change"]["fullFetch"] = next(t for t in change["trips"] if t["status"] == 200)
    two = []
    for r in (1, 2, 3):
        t = load(f"edge/two-edges-round-{r}.json")
        a, b = k6(f"edge/users-a-round-{r}"), k6(f"edge/users-b-round-{r}")
        two.append({"round": r, **t, "a": keep(a, "medMs", "p99Ms", "cache"), "b": keep(b, "medMs", "p99Ms", "cache")})
    best = min(two, key=lambda x: max(x["a"]["p99Ms"], x["b"]["p99Ms"]))
    out["twoEdges"] = {**best, "rounds": two}
    # the photo the scenes name: user 7's object, exactly as the edge run stored it
    out["sampleKey"] = next(k for k in load("edge/keys.json") if k.startswith("avatars/7/"))
    return out


def estimate() -> dict:
    """The interview's back-of-the-envelope numbers (computed)."""
    e = dict(EST)
    e["storageTB"] = e["users"] * e["photoKB"] * 1000 / 1e12
    e["viewsPerDay"] = e["users"] * e["dailyActivePct"] // 100 * e["photosSeenPerDay"]
    e["viewsPerSecond"] = e["viewsPerDay"] // e["secondsPerDay"]
    e["peakPerSecond"] = e["viewsPerSecond"] * e["peakX"]
    e["originPerSecond"] = round(e["peakPerSecond"] * (100 - e["hitPct"]) / 100)
    return e


if __name__ == "__main__":
    import run_experiments as rx      # the experiment's settings (it only runs anything when started itself)
    data = {
        "environment": lines(RUNS / "environment.txt"),
        "design": {"users": rx.USERS, "edgePhotos": rx.EDGE_PHOTOS, "rounds": rx.ROUNDS, "serveVus": rx.SERVE_VUS,
                   "serveSeconds": rx.SERVE_SECONDS, "crowdVus": rx.CROWD_VUS, "crowdRequests": rx.CROWD_REQUESTS},
        "blobs": blobs(),
        "uploads": uploads(),
        "multipart": multipart(),
        "edge": edge(),
        "s3Limits": S3_LIMITS,
        "estimate": estimate(),
        "code": {
            "photos": code_lines(HERE / "app" / "photos.py"),
            "store": code_lines(HERE / "app" / "store.py"),
            "far": code_lines(HERE / "far" / "far.py"),
            "nginx": code_lines(HERE / "edge" / "nginx.conf"),
            "usersBlobs": code_lines(HERE / "db" / "users-blobs.sql"),
            "usersKeys": code_lines(HERE / "db" / "users-keys.sql"),
            "multipart": code_lines(HERE / "app" / "multipart_resume.py"),
        },
        "quotes": QUOTES,
    }
    TS.parent.mkdir(parents=True, exist_ok=True)
    TS.write_text(
        "// Generated by series/07-system-design-hld/hld09-cdns-and-object-storage/code/make_hld09_data.py\n"
        "// from the saved runs in code/runs/. Don't edit by hand: rerun the script.\n" + DOC +
        f"export const HLD09 = {json.dumps(data, indent=1, ensure_ascii=False)} as const;\n",
        encoding="utf-8", newline="\n")

    b, u, m, e = data["blobs"], data["uploads"], data["multipart"], data["edge"]
    s = ["HLD09 numbers (from runs/):", ""]
    s.append(f"photos: {b['photos']['photos']} users, {b['photos']['totalMB']} MB in all, average {b['photos']['avgKB']} KB "
             f"({b['photos']['minBytes']:,} to {b['photos']['maxBytes']:,} bytes)")
    for db in ("blobs", "keys"):
        z = b["sizes"][db]
        s.append(f"database {db}: {z['beforeMB']} MB before, {z['afterMB']} MB after; users table {z['usersMB']} MB")
    s.append(f"growth (blobs): x{b['growthX']}")
    for db in ("blobs", "keys"):
        for fmt in b["dumps"][db]:
            d = b["dumps"][db][fmt]
            s.append(f"pg_dump {db} {fmt}: fastest {d['seconds']} s (round {d['round']}), {d['mb']} MB; rounds "
                     + ", ".join(f"{r['seconds']} s" for r in d["rounds"]))
    s.append(f"plain dump / photos = {b['dumpVsPhotos']}")
    for mode in ("db", "url"):
        v = b["serve"][mode]
        s.append(f"serve {mode}: {v['perSecond']} / s, med {v['medMs']} p99 {v['p99Ms']} ms, {v['mbPerSecond']} MB/s, "
                 f"{v['bytesPerRequest']:,} B a request (round {v['round']}); rounds "
                 + "; ".join(f"{r['perSecond']}/s p99 {r['p99Ms']}" for r in v["rounds"]))
    s.append(f"serve url/db: x{b['serve']['x']}")
    s.append("")
    for way in ("proxied", "presigned"):
        v = u[way]
        s.append(f"upload {way}: per photo in {v['perPhoto']['bytesIn']:,} B, out {v['perPhoto']['bytesOut']:,} B, to store "
                 f"{v['perPhoto']['bytesToStore']:,} B, through the app {v['perPhoto']['bytesThroughApp']:,} B, CPU {v['perPhoto']['cpuMs']} ms "
                 f"(round {v['round']}); rounds " + ", ".join(f"{r['cpuMsPerPhoto']} ms" for r in v["rounds"]))
    for r in u["rules"]:
        s.append(f"rule: {r['case']}: {r['status']} {r['code']} ({r['message']}) [{r['who']}]")
    s.append("")
    s.append(f"multipart: {m['sizeMB']} MB in {m['parts']} parts of {m['partMB']} MB, cut at {m['cutAtMB']} MB")
    s.append(f"  one PUT: first {m['onePutMB']['first']} MB (status {m['onePut']['firstTry']['status']}), kept {m['onePut']['keptAfterCut']}, "
             f"again {m['onePutMB']['second']} MB (status {m['onePut']['secondTry']['status']}), in all {m['onePutMB']['all']} MB, complete {m['onePut']['complete']}")
    mm = m["multipart"]
    s.append(f"  multipart: before cut {m['multipartMB']['beforeCut']} MB, parts ok {[p['part'] for p in mm['partsBeforeCut']]}, listed "
             f"{[p['part'] for p in mm['listedAfterCut']]}, kept {mm['kept']}, missing {mm['missing']}, after cut {m['multipartMB']['afterCut']} MB, "
             f"in all {m['multipartMB']['all']} MB, etag {mm['etag']}, complete {mm['complete']}")
    s.append("")
    for p in ("cold", "warm"):
        v = e[p]
        s.append(f"edge {p}: med {v['medMs']} p99 {v['p99Ms']} ms (round {v['round']}), cache {v.get('cache')}, origin trips {v['originTrips']}; rounds "
                 + "; ".join(f"med {r['medMs']} p99 {r['p99Ms']} trips {r['originTrips']}" for r in v["rounds"]))
    for lock in ("on", "off"):
        c = e["crowd"][lock]
        s.append(f"crowd lock {lock}: origin trips {[r['originTrips'] for r in c['runs']]} for {c['requests']} requests; hit % "
                 f"{[r['hitPct'] for r in c['runs']]}; most for one photo {[r['mostTripsForOnePhoto'] for r in c['runs']]}")
    c = e["change"]
    s.append(f"change: TTL {c['ttlSeconds']} s, stale for {c['staleSeconds']} s after the new photo; new name: {c['newNameSeconds']} s")
    for st in c["steps"]:
        if st["step"] != "waiting":
            s.append(f"  {st['t']} s  {st['step']}: {st['cache']} {st['picture']} {st['ms']} ms")
    w = [st for st in c["steps"] if st["step"] == "waiting"]
    s.append(f"  waiting: {len(w)} requests, {[x['cache'] for x in w][:3]} ... {w[-1]['cache'] if w else ''} {w[-1]['picture'] if w else ''}")
    for t in c["trips"]:
        s.append(f"  trip {t['t']} s {t['edge']} {t['path']} -> {t['status']} {t['bytes']:,} B (If-None-Match {t['ifNoneMatch']})")
    t2 = e["twoEdges"]
    s.append(f"two edges (round {t2['round']}): pre-warm {t2['prewarm']}, users {t2['users']}, total {t2['total']}; "
             f"a med {t2['a']['medMs']} p99 {t2['a']['p99Ms']} {t2['a'].get('cache')}; b med {t2['b']['medMs']} p99 {t2['b']['p99Ms']} {t2['b'].get('cache')}")
    s.append("")
    s.append(f"estimate (computed): {data['estimate']}")
    (HERE / "output_data_summary.txt").write_text("\n".join(s) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(s))
