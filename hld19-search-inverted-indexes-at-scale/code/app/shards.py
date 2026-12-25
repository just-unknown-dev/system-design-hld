"""Shards and replicas on our one OpenSearch node.

    python shards.py setup      # the same bookings in an index of 4 primary shards (copied from the 1-shard index)
    python shards.py replicas   # ask for 1 replica of each shard: one node can't place them (the cluster turns yellow)
"""
import json
import sys
import time

from load import create_index, settle
from opensearch import OpenSearch

es = OpenSearch()


def shards(name: str) -> list[dict]:
    return es.call("GET", f"/_cat/shards/{name}?format=json&bytes=b&h=index,shard,prirep,state,docs,store,node,unassigned.reason")


def setup() -> None:
    t0 = time.perf_counter()
    create_index(es, "bookings_s4", shards=4, refresh="-1")
    es.call("POST", "/_reindex?refresh=true", {"source": {"index": "bookings", "size": 5000}, "dest": {"index": "bookings_s4"}})
    out = {"copyS": round(time.perf_counter() - t0, 2), "index": settle(es, "bookings_s4"),
           "shards": {"bookings": shards("bookings"), "bookings_s4": shards("bookings_s4")}}
    # scatter-gather, as OpenSearch reports it: every shard searched, each one's own time (profile), then merged
    r = es.search("bookings_s4", {"query": {"match": {"text": "meeting"}}, "size": 10, "track_total_hits": True,
                                  "profile": True, "_source": ["title"]})
    def shard_times(s):
        q = s["searches"][0]
        return {"id": s["id"], "queryNs": sum(x["time_in_nanos"] for x in q["query"]),
                "query": [{"type": x["type"], "description": x["description"][:80], "timeNs": x["time_in_nanos"]}
                          for x in q["query"]],
                "collectorNs": sum(c.get("time_in_nanos", 0) for c in q.get("collector", []))}
    out["profile"] = {"took": r["took"], "_shards": r["_shards"], "total": r["hits"]["total"],
                      "hits": [{"id": h["_id"], "score": h["_score"], "title": h["_source"]["title"]}
                               for h in r["hits"]["hits"]],
                      "shards": [shard_times(s) for s in r["profile"]["shards"]]}
    one = es.search("bookings", {"query": {"match": {"text": "meeting"}}, "size": 10, "track_total_hits": True,
                                 "_source": ["title"]})
    out["oneShard"] = {"_shards": one["_shards"], "hits": [{"id": h["_id"], "score": h["_score"]} for h in one["hits"]["hits"]]}
    out["warnings"] = es.warnings
    json.dump(out, open("/runs/shards/setup.json", "w"), indent=1)
    print(json.dumps({"copyS": out["copyS"], "shards": out["shards"]}))


def replicas() -> None:
    es.call("PUT", "/bookings_s4/_settings", {"index": {"number_of_replicas": 1}})
    time.sleep(3)
    out = {"health": es.call("GET", "/_cluster/health/bookings_s4"), "shards": shards("bookings_s4"),
           "allocation": es.call("POST", "/_cluster/allocation/explain",
                                 {"index": "bookings_s4", "shard": 0, "primary": False}),
           "catText": es.call("GET", "/_cat/shards/bookings_s4?v&h=index,shard,prirep,state,docs,node")}
    es.call("PUT", "/bookings_s4/_settings", {"index": {"number_of_replicas": 0}})
    out["after"] = es.call("GET", "/_cluster/health/bookings_s4?wait_for_status=green&timeout=30s")
    json.dump(out, open("/runs/shards/replicas.json", "w"), indent=1)
    print(json.dumps({"health": out["health"], "after": out["after"]["status"]}))


if __name__ == "__main__":
    {"setup": setup, "replicas": replicas}[sys.argv[1]]()
