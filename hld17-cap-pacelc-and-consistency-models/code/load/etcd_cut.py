"""etcd during a partition: what each side can still do while etcd3 (data center 2) is cut off.

    python etcd_cut.py --mode follower --name etcd/follower-1 --seconds 35
    python etcd_cut.py --mode leader   --name etcd/leader-1   --seconds 22

It arranges the leader first (follower mode: the leader is in dc1; leader mode: etcd3 is the leader, by moving
leadership), writes a starting value, prints READY, and then probes the cluster for --seconds while run_experiments.py
cuts etcd3 off (`docker network disconnect hld17_wan hld17-etcd3-1`) and later heals it. The cut and heal times come
from Docker's own event log, on the same clock as these probes (both run in Docker's Linux VM).
Probes (every one timed, on one clock):
    major-write   dc1 writes `counter` = 1, 2, 3 ... through etcd1, one every 50 ms (each waits for the previous)
    minor-write   4 writers in dc2 write `from-dc2-<n>` through etcd3, each waiting 200 ms after every answer (each
                  write waits up to 15 s for an answer)
    minor-lin     2 readers in dc2 read `counter` through etcd3, linearizable (the default: it checks with the leader)
    minor-ser     dc2 reads `counter` through etcd3, serializable (etcd3 answers from its own copy), every 100 ms
    major-lin     dc1 reads `counter` through etcd2, linearizable, every 100 ms
    major-probe   a fresh write through etcd1 every 100 ms, each in its own thread, giving up after 1 s: when
    minor-probe   the same through etcd3; together they show when each side can write again
    status        every member's own view (its leader, raft term), every 50 ms
Saves /runs/<name>.json.
"""
import argparse
import json
import threading
import time

from etcdapi import Etcd

NAMES = ("etcd1", "etcd2", "etcd3")
CLIENT_TIMEOUT_S = 15.0
MINOR_WRITERS = 4                                          # dc2's writers through etcd3, each on its own key
PROBE_EVERY_S, PROBE_TIMEOUT_S = 0.1, 1.0


def wait_for_cluster() -> dict:
    """Until every member answers and agrees on one leader. Returns {name: status}."""
    for _ in range(300):
        st = {n: Etcd(n, 2).status() for n in NAMES}
        if all(ok for ok, _, _ in st.values()):
            leaders = {s["leader"] for _, s, _ in st.values()}
            if len(leaders) == 1 and "0" not in leaders and 0 not in leaders:
                return {n: s for n, (_, s, _) in st.items()}
        time.sleep(0.2)
    raise SystemExit("the cluster has no leader")


def arrange_leader(mode: str) -> dict:
    """follower mode: etcd3 must not lead; leader mode: etcd3 must lead. Moves leadership if needed."""
    for _ in range(20):
        st = wait_for_cluster()
        ids = {n: s["header"]["member_id"] for n, s in st.items()}
        leader = next(n for n, i in ids.items() if i == st["etcd1"]["leader"])
        if (mode == "leader") == (leader == "etcd3"):
            return {"ids": ids, "leader": leader, "term": st["etcd1"]["raftTerm"]}
        target = "etcd3" if mode == "leader" else "etcd1"
        Etcd(leader, 5).move_leader(ids[target])
        time.sleep(1.0)
    raise SystemExit("couldn't arrange the leader")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=("follower", "leader"), required=True)
    ap.add_argument("--name", required=True)
    ap.add_argument("--seconds", type=float, default=35)
    args = ap.parse_args()

    setup = arrange_leader(args.mode)
    first = Etcd("etcd1", 5)
    for _ in range(50):
        ok, ans, _ = first.put("counter", "0")
        if ok:
            break
        time.sleep(0.2)
    time.sleep(0.5)                                        # let etcd3 apply it too
    events: dict[str, list] = {k: [] for k in ("major-write", "minor-write", "minor-lin", "minor-ser", "major-lin",
                                               "major-probe", "minor-probe", "status")}
    acked = {"seq": 0, "at": time.time()}                  # the newest value dc1's writes have been told is stored
    acked_lock = threading.Lock()
    t0 = time.time()
    stop = t0 + args.seconds
    print(f"READY {t0:.6f}", flush=True)

    def major_write() -> None:
        c, seq = Etcd("etcd1", CLIENT_TIMEOUT_S), 0
        while time.time() < stop:
            seq += 1
            start = time.time()
            ok, ans, ms = c.put("counter", str(seq))
            if ok:
                with acked_lock:
                    acked["seq"], acked["at"] = seq, start + ms / 1000
            else:
                seq -= 1                                   # retry the same number
            events["major-write"].append([start, round(ms, 3), ok, seq, ans.get("error") or ans.get("message")])
            time.sleep(max(0.0, 0.05 - ms / 1000))

    def minor_write(writer: int) -> None:
        c, i = Etcd("etcd3", CLIENT_TIMEOUT_S), 0
        time.sleep(writer * 0.05)
        while time.time() < stop:
            i += 1
            start = time.time()
            ok, ans, ms = c.put(f"from-dc2-{writer}", str(i))
            events["minor-write"].append([start, round(ms, 3), ok, i, ans.get("error") or ans.get("message"), writer])
            time.sleep(0.2)

    def reader(kind: str, node: str, serializable: bool, every: float) -> None:
        c = Etcd(node, CLIENT_TIMEOUT_S)
        while time.time() < stop:
            with acked_lock:
                newest, newest_at = acked["seq"], acked["at"]
            start = time.time()
            ok, value, ms, ans = c.get("counter", serializable=serializable)
            events[kind].append([start, round(ms, 3), ok, int(value) if ok and value is not None else None, newest,
                                 newest_at, ans.get("error") or ans.get("message")])
            time.sleep(max(0.0, every - ms / 1000))

    def probe(kind: str, node: str) -> None:
        def one(i: int) -> None:
            start = time.time()
            ok, ans, ms = Etcd(node, PROBE_TIMEOUT_S).put(f"{kind}-{i % 20}", str(i))
            events[kind].append([start, round(ms, 3), ok, ans.get("error") or ans.get("message")])
        i, nxt = 0, time.time()
        while nxt < stop:
            time.sleep(max(0.0, nxt - time.time()))
            i += 1
            threading.Thread(target=one, args=(i,), daemon=True).start()
            nxt += PROBE_EVERY_S

    def status(node: str) -> None:
        c = Etcd(node, 2)
        while time.time() < stop:
            start = time.time()
            ok, ans, ms = c.status()
            events["status"].append([start, round(ms, 3), node, ok, ans.get("leader") if ok else None,
                                     ans.get("raftTerm") if ok else None])
            time.sleep(0.05)

    threads = [threading.Thread(target=major_write)]
    threads += [threading.Thread(target=minor_write, args=(i,)) for i in range(MINOR_WRITERS)]
    threads += [threading.Thread(target=reader, args=("minor-lin", "etcd3", False, 0.2)),
               threading.Thread(target=reader, args=("minor-lin", "etcd3", False, 0.2)),
               threading.Thread(target=reader, args=("minor-ser", "etcd3", True, 0.1)),
               threading.Thread(target=reader, args=("major-lin", "etcd2", False, 0.1))]
    threads += [threading.Thread(target=probe, args=("major-probe", "etcd1")),
                threading.Thread(target=probe, args=("minor-probe", "etcd3"))]
    threads += [threading.Thread(target=status, args=(n,)) for n in NAMES]
    for t in threads:
        t.daemon = True
        t.start()
    for t in threads:
        t.join(timeout=max(0.0, stop - time.time()) + CLIENT_TIMEOUT_S + 2)
    time.sleep(PROBE_TIMEOUT_S + 0.5)                      # the last probes finish
    for k in events:
        events[k].sort(key=lambda x: x[0])
    out = {"mode": args.mode, "t0": t0, "seconds": args.seconds, "clientTimeoutS": CLIENT_TIMEOUT_S,
           "probeEveryS": PROBE_EVERY_S, "probeTimeoutS": PROBE_TIMEOUT_S,
           "setup": setup, "events": events}
    with open(f"/runs/{args.name}.json", "w", encoding="utf-8") as f:
        json.dump(out, f)
    print(f"DONE {sum(len(v) for v in events.values())} probes", flush=True)


if __name__ == "__main__":
    main()
