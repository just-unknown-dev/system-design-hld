"""HLD16: which cache node holds a key? Two answers, side by side:

    ModN   hash % N: the node at index (the key's hash mod the number of nodes)
    Ring   a consistent-hash ring: every node is hashed onto a circle at `vnodes` points (its virtual nodes), and a
           key belongs to the first point clockwise from the key's own hash

The service (service.py) routes every cache read and write with one of these, and load/keys.py measures both on a
million keys. Standard library only.
"""
import bisect
import hashlib

SPACE = 2 ** 64  # the hash space: 0 … 2^64 − 1. On the ring, the largest value wraps round to 0.


def h(text: str) -> int:
    """A key's (or a point's) place in the hash space: the first 8 bytes of its MD5, as a 64-bit number.
    MD5 because ketama (memcached clients, nginx's `hash … consistent`) and Dynamo use it; any well-mixed hash works."""
    return int.from_bytes(hashlib.md5(text.encode()).digest()[:8], "big")


class ModN:
    """hash % N: simple and perfectly even, until N changes."""

    def __init__(self, nodes: list[str]) -> None:
        self.nodes = list(nodes)

    def node_for(self, key: str) -> str:
        return self.nodes[h(key) % len(self.nodes)]

    def nodes_for(self, key: str, n: int) -> list[str]:
        """Replicas the simple way: this node and the ones after it in the list."""
        i = h(key) % len(self.nodes)
        return [self.nodes[(i + k) % len(self.nodes)] for k in range(min(n, len(self.nodes)))]


class Ring:
    """A consistent-hash ring. Node `n` sits on the ring at the points h("n#0"), h("n#1"), … (its virtual nodes);
    a node with weight 2 gets twice as many points, so about twice the keys. `salt` places the same nodes elsewhere
    (load/keys.py uses it to build many different rings)."""

    def __init__(self, nodes: list[str], vnodes: int = 100, weights: dict[str, int] | None = None,
                 salt: str = "") -> None:
        weights = weights or {}
        placed = sorted((h(f"{node}{salt}#{i}"), node) for node in nodes for i in range(vnodes * weights.get(node, 1)))
        self.points = [p for p, _ in placed]   # the points' positions, sorted: the ring
        self.owners = [n for _, n in placed]   # the node each point belongs to
        self.nodes = list(nodes)

    def node_for(self, key: str) -> str:
        i = bisect.bisect_left(self.points, h(key))   # binary search: the first point at or after the key
        return self.owners[i % len(self.points)]      # past the last point, wrap round to the first

    def nodes_for(self, key: str, n: int) -> list[str]:
        """Replicas: keep walking clockwise until n distinct nodes are found (another point of a node already
        chosen is skipped), as Dynamo builds its preference list."""
        found, i = [], bisect.bisect_left(self.points, h(key))
        while len(found) < min(n, len(self.nodes)):
            node = self.owners[i % len(self.points)]
            if node not in found:
                found.append(node)
            i += 1
        return found


def router(kind: str, nodes: list[str], vnodes: int = 100) -> ModN | Ring:
    """ROUTING=mod or ROUTING=ring, as the service and the experiments name them."""
    return ModN(nodes) if kind == "mod" else Ring(nodes, vnodes)
