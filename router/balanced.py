"""Popularity-balanced placement: a load-aware placement that every EPP replica computes the same way.

The ring places keys by hash, so a few popular keys can land on the same pod (the layout problem). The llm-d default
avoids that by putting a new key on the least-loaded pod and sticking to it, but that decision depends on when each
replica first sees the key, so two replicas place the same key differently and caches split.

Here a key's home comes from its estimated share of traffic instead of from timing. Each replica keeps decayed request
counts (HotKeyRouter.observe) and every `rebalance_every` requests reassigns the popular keys (share >= min_share):
largest share first, each key goes to the pod with the least assigned share so far (ties: the key's ring order).
A key whose share needs more than one pod gets r = ceil(alpha * share * N) homes, as in HotKeyRouter. Shares are
fractions, so replicas that each see part of the traffic estimate about the same values and build about the same
assignment. To keep caches warm, a key keeps its previous home while that pod's assigned share stays within
(1 + slack) of the mean. Keys below min_share follow the ring. A request goes to the least-loaded of its homes; if all
are at the cap (the replica's own in-flight counts, as in BoundedLoadRouter), the bounded clockwise walk takes over.
"""
import math

from .hotkey import HotKeyRouter


class BalancedRouter(HotKeyRouter):
    def __init__(self, vnodes: int = 100, load_factor: float = 2.0, alpha: float = 2.0, min_share: float = 0.002,
                 rebalance_every: int = 100, slack: float = 0.1, sticky: bool = True,
                 choices: int | None = None, key_cost: float = 0.0, **kw):
        super().__init__(vnodes=vnodes, load_factor=load_factor, alpha=alpha, **kw)
        if min_share <= 0 or rebalance_every < 1 or slack < 0:
            raise ValueError("min_share > 0, rebalance_every >= 1 and slack >= 0 required")
        self.min_share, self.rebalance_every, self.slack, self.sticky = min_share, rebalance_every, slack, sticky
        self.key_cost = key_cost                           # fixed per-key charge (cold prefills) on top of share
        self.choices = choices                             # None: ring-first walk; d: least-assigned of first d
        self.assigned: dict[str, list[str]] = {}
        self.moves = 0                                     # keys whose primary home changed at a rebalance

    def shares(self) -> dict[str, float]:
        """Current decayed share of every key at or above min_share."""
        if self._total < self.min_requests:
            return {}
        out = {}
        for k, (c, t) in self._counts.items():
            s = c * self._decay ** (self._tick - t) / self._total
            if s >= self.min_share:
                out[k] = s
        return out

    def rebalance(self) -> None:
        shares = self.shares()
        nodes = list(self._weights)
        if not shares or not nodes:
            self.assigned = {}
            return
        cost = {k: v + self.key_cost for k, v in shares.items()}
        mean = sum(cost.values()) / len(nodes)
        bins = {n: 0.0 for n in nodes}
        new = {}
        for key in sorted(shares, key=lambda k: (-shares[k], k)):
            r = self.copies(shares[key])
            w = cost[key] / r
            order = list(self._walk(key))
            rank = {n: i for i, n in enumerate(order)}
            prev = self.assigned.get(key, []) if self.sticky else []
            bound = (1 + self.slack) * mean
            homes = [n for n in prev[:r] if n in bins and bins[n] + w <= bound]
            if self.choices:   # power of d choices: least-assigned of the key's first d ring pods
                for n in sorted(order[:max(self.choices, r)], key=lambda n: (bins[n], rank[n])):
                    if len(homes) == r:
                        break
                    if n not in homes:
                        homes.append(n)
            # ring order first: a key stays at its ring home unless that pod's assigned share would pass the bound
            for n in order:
                if len(homes) == r:
                    break
                if n not in homes and bins[n] + w <= bound:
                    homes.append(n)
            for n in sorted(order, key=lambda n: (bins[n], rank[n])):
                if len(homes) == r:
                    break
                if n not in homes:
                    homes.append(n)
            for n in homes:
                bins[n] += w
            if prev and prev[0] != homes[0]:
                self.moves += 1
            new[key] = homes
        self.assigned = new

    def homes(self, key: str, r: int) -> list[str]:
        if key in self.assigned:
            return self.assigned[key]
        return list(self._walk(key))[:r]

    def acquire(self, request_id, key: str) -> str:
        if not self._ring:
            raise RuntimeError("no nodes")
        r = self.copies(self.observe(key))
        if self._tick % self.rebalance_every == 0:
            self.rebalance()
        cap = self.capacity()
        homes = [n for n in self.homes(key, r) if n in self._weights]
        if homes:
            best = min(range(len(homes)), key=lambda i: (self._load[homes[i]], i))
            if self._load[homes[best]] < cap:
                if best:
                    self.copied += 1
                return self._place(request_id, homes[best])
        for node in self._walk(key):
            if self._load[node] < cap:
                return self._place(request_id, node)
        raise AssertionError("no node under capacity")
