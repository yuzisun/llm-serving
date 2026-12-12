"""Discrete-event simulator: router -> per-replica slots, FIFO queue, LRU key cache."""
import heapq
from collections import OrderedDict, deque
from dataclasses import dataclass, field

HIT_TIME, MISS_TIME, DEADLINE = 2.0, 8.0, 12.0
SLOTS_PER_WEIGHT, CACHE_PER_WEIGHT = 4, 25


@dataclass
class Req:
    id: int
    key: str
    arrive: float
    node: str = ""
    spilled: bool = False
    hit: bool = False
    finish: float = 0.0


@dataclass
class Replica:
    name: str
    weight: int
    joined: float
    removed: float | None = None
    busy: int = 0
    busy_time: float = 0.0
    max_queue: int = 0
    last_finish: float = 0.0
    end: float = 0.0
    queue: deque = field(default_factory=deque)
    cache: OrderedDict = field(default_factory=OrderedDict)
    done: list = field(default_factory=list)

    @property
    def slots(self) -> int:
        return SLOTS_PER_WEIGHT * self.weight

    @property
    def cache_cap(self) -> int:
        return CACHE_PER_WEIGHT * self.weight


def _home_map(router, keys):
    return {k: router.route(k) for k in keys}


def simulate(router, arrivals, initial, events, keys=()):
    """initial: [(name, weight)]. events: {arrival_index: ("remove"|"add", name[, weight])}.

    Returns (replicas, reqs, moves) where moves lists the fraction of `keys` whose
    home replica changed at each topology event.
    """
    reps: dict[str, Replica] = {}
    for name, w in initial:
        reps[name] = Replica(name, w, 0.0)
        router.add_node(name, w)
    fin: list = []  # heap of (time, seq, req)
    seq = 0
    reqs: list[Req] = []
    moves: list[tuple[str, str, float]] = []

    def start(rep: Replica, now: float):
        nonlocal seq
        while rep.busy < rep.slots and rep.queue:
            r = rep.queue.popleft()
            if r.key in rep.cache:
                rep.cache.move_to_end(r.key)
                r.hit, dur = True, HIT_TIME
            else:
                rep.cache[r.key] = True
                if len(rep.cache) > rep.cache_cap:
                    rep.cache.popitem(last=False)
                dur = MISS_TIME
            rep.busy += 1
            rep.busy_time += dur
            seq += 1
            heapq.heappush(fin, (now + dur, seq, r))

    def drain(until: float):
        while fin and fin[0][0] <= until:
            t, _, r = heapq.heappop(fin)
            rep = reps[r.node]
            rep.busy -= 1
            rep.last_finish = t
            r.finish = t
            router.release(r.id)
            rep.done.append(r)
            start(rep, t)

    for i, a in enumerate(arrivals):
        drain(a.time)
        ev = events.get(i)
        if ev:
            before = _home_map(router, keys) if keys else {}
            if ev[0] == "remove":
                router.remove_node(ev[1])
                reps[ev[1]].removed = a.time
            else:
                reps[ev[1]] = Replica(ev[1], ev[2], a.time)
                router.add_node(ev[1], ev[2])
            if keys:
                after = _home_map(router, keys)
                moved = sum(before[k] != after[k] for k in keys) / len(keys)
                moves.append((ev[0], ev[1], moved))
        home = router.route(a.key)
        node = router.acquire(i, a.key)
        r = Req(i, a.key, a.time, node, spilled=node != home)
        reqs.append(r)
        rep = reps[node]
        rep.queue.append(r)
        start(rep, a.time)
        rep.max_queue = max(rep.max_queue, len(rep.queue))  # waiting only
    drain(float("inf"))
    end = max((r.finish for r in reqs), default=0.0)
    for rep in reps.values():
        rep.end = max(rep.removed, rep.last_finish) if rep.removed is not None else end
    return reps, reqs, moves
