"""Bounded-load ring with deterministic copies for hot keys (docs/GOODPUT-PLAN.md step 4.2).

A key's popularity is its share of recent requests, tracked with an exponential decay counted in requests rather than
seconds, so it needs no clock. A key gets r = clamp(ceil(alpha * share * N), 1, N) homes: its ring home plus the next
r-1 distinct nodes clockwise. A request goes to the least-loaded of those homes (ties: closest to the ring home); if
that one is at the cap, the normal bounded clockwise walk takes over.

Placement depends only on the ring and the share estimate. The share is a fraction, so EPP replicas that each see part
of the traffic estimate about the same value and pick the same homes.
"""
import math

from .bounded import BoundedLoadRouter


class HotKeyRouter(BoundedLoadRouter):
    def __init__(self, vnodes: int = 100, load_factor: float = 2.0, alpha: float = 2.0, half_life: float = 2000.0,
                 min_requests: float = 20.0, **kw):
        super().__init__(vnodes=vnodes, load_factor=load_factor, **kw)
        if alpha <= 0 or half_life <= 0:
            raise ValueError("alpha and half_life must be > 0")
        self.alpha, self.min_requests = alpha, min_requests
        self._decay = 0.5 ** (1.0 / half_life)
        self._tick = 0
        self._total = 0.0
        self._counts: dict[str, tuple[float, int]] = {}   # key -> (decayed count, tick of last update)
        self.copied = 0                                   # requests placed on a copy rather than the ring home

    def observe(self, key: str) -> float:
        """Count this request and return the key's decayed share of traffic."""
        self._tick += 1
        self._total = self._total * self._decay + 1.0
        c, t = self._counts.get(key, (0.0, self._tick))
        c = c * self._decay ** (self._tick - t) + 1.0
        self._counts[key] = (c, self._tick)
        if len(self._counts) > 100_000:          # forget keys whose count has decayed away
            self._counts = {k: v for k, v in self._counts.items() if v[0] * self._decay ** (self._tick - v[1]) > 0.5}
        return c / self._total if self._total >= self.min_requests else 0.0

    def copies(self, share: float) -> int:
        n = len(self._weights)
        return max(1, min(n, math.ceil(self.alpha * share * n - 1e-9)))

    def _walk(self, key: str):
        """Distinct nodes clockwise from the key's home."""
        start, n, seen = self._start(key), len(self._ring), set()
        for step in range(n):
            node = self._ring[(start + step) % n][1]
            if node not in seen:
                seen.add(node)
                yield node
                if len(seen) == len(self._weights):
                    return

    def acquire(self, request_id, key: str) -> str:
        if not self._ring:
            raise RuntimeError("no nodes")
        r = self.copies(self.observe(key))
        cap = self.capacity()
        order = list(self._walk(key))
        homes = order[:r]
        best = min(range(len(homes)), key=lambda i: (self._load[homes[i]], i))
        if self._load[homes[best]] < cap:
            if best:
                self.copied += 1
            return self._place(request_id, homes[best])
        for node in order:
            if self._load[node] < cap:
                return self._place(request_id, node)
        raise AssertionError("no node under capacity")
