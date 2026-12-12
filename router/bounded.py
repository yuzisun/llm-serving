"""Consistent hashing with bounded loads: overflow spills clockwise."""
import math

from .ring import VirtualNodeRouter


class BoundedLoadRouter(VirtualNodeRouter):
    def __init__(self, vnodes: int = 100, load_factor: float = 1.25, **kw):
        if load_factor < 1:
            raise ValueError("load_factor must be >= 1")
        super().__init__(vnodes=vnodes, **kw)
        self.load_factor = load_factor

    def capacity(self) -> int:
        """Per-node cap for a new request: ceil(lf * active / N), active includes it."""
        active = sum(self._load.values()) + 1
        return math.ceil(self.load_factor * active / len(self._weights))

    def acquire(self, request_id, key: str) -> str:
        if not self._ring:
            raise RuntimeError("no nodes")
        cap = self.capacity()
        start = self._start(key)
        seen: set[str] = set()
        n = len(self._ring)
        for step in range(n):
            node = self._ring[(start + step) % n][1]
            if node in seen:
                continue
            seen.add(node)
            if self._load[node] < cap:
                return self._place(request_id, node)
        # Unreachable: total load < N*cap, so some node is below cap.
        raise AssertionError("no node under capacity")
