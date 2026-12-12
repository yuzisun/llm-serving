"""Consistent-hash ring with virtual nodes."""
from bisect import bisect_left, insort
from typing import Callable

from .hashing import hash64


class VirtualNodeRouter:
    def __init__(self, vnodes: int = 100, hash_fn: Callable[[str], int] = hash64):
        self.vnodes = vnodes
        self.hash_fn = hash_fn
        self._ring: list[tuple[int, str]] = []  # sorted (position, node)
        self._pos: list[int] = []  # positions only, for bisect
        self._weights: dict[str, int] = {}
        self._load: dict[str, int] = {}
        self._epoch: dict[str, int] = {}  # bumped on every add_node
        self._assigned: dict[object, tuple[str, int]] = {}  # request_id -> (node, epoch)

    # ---- membership ----
    @property
    def nodes(self) -> list[str]:
        return list(self._weights)

    def add_node(self, node: str, weight: int = 1) -> None:
        if node in self._weights:
            self.remove_node(node)
        self._weights[node] = weight
        self._load[node] = 0
        self._epoch[node] = self._epoch.get(node, 0) + 1
        for i in range(self.vnodes * weight):
            insort(self._ring, (self.hash_fn(f"{node}#{i}"), node))
        self._pos = [p for p, _ in self._ring]

    def remove_node(self, node: str) -> None:
        """In-flight requests stop counting toward any load; release() stays safe."""
        if node not in self._weights:
            return
        del self._weights[node]
        del self._load[node]
        self._ring = [e for e in self._ring if e[1] != node]
        self._pos = [p for p, _ in self._ring]

    # ---- routing ----
    def _start(self, key: str) -> int:
        return bisect_left(self._pos, self.hash_fn(key)) % len(self._ring)

    def route(self, key: str) -> str:
        """The key's home node."""
        if not self._ring:
            raise RuntimeError("no nodes")
        return self._ring[self._start(key)][1]

    def _place(self, request_id, node: str) -> str:
        self._load[node] += 1
        self._assigned[request_id] = (node, self._epoch[node])
        return node

    def acquire(self, request_id, key: str) -> str:
        return self._place(request_id, self.route(key))

    def release(self, request_id) -> None:
        node, epoch = self._assigned.pop(request_id)
        # Only decrement if the node is still a member of the same incarnation.
        if node in self._load and self._epoch[node] == epoch:
            self._load[node] -= 1

    def load(self, node: str) -> int:
        return self._load.get(node, 0)
