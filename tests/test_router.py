import random

import pytest

from router.bounded import BoundedLoadRouter
from router.hashing import hash64
from router.ring import VirtualNodeRouter

KEYS = [f"k{i}" for i in range(2000)]


def ring_router(cls=VirtualNodeRouter, n=4, **kw):
    r = cls(**kw)
    for i in range(1, n + 1):
        r.add_node(f"r{i}")
    return r


def test_hash_is_deterministic_and_stable():
    assert hash64("a") == hash64("a")
    assert hash64("r1#0") != hash64("r1#1")
    assert 0 <= hash64("r1#0") < 2**64


def test_vnode_positions_follow_spec():
    r = VirtualNodeRouter(vnodes=7)
    r.add_node("n", weight=3)
    assert len(r._ring) == 21
    assert sorted(p for p, _ in r._ring) == sorted(hash64(f"n#{i}") for i in range(21))


def test_route_is_deterministic_across_instances():
    a, b = ring_router(), ring_router()
    assert [a.route(k) for k in KEYS] == [b.route(k) for k in KEYS]


def test_remove_only_moves_keys_of_removed_node():
    r = ring_router()
    before = {k: r.route(k) for k in KEYS}
    r.remove_node("r2")
    after = {k: r.route(k) for k in KEYS}
    moved = [k for k in KEYS if before[k] != after[k]]
    assert moved and all(before[k] == "r2" for k in moved)
    assert 0.10 < len(moved) / len(KEYS) < 0.40  # about 1/4


def test_add_only_moves_keys_to_new_node():
    r = ring_router()
    before = {k: r.route(k) for k in KEYS}
    r.add_node("r5")
    after = {k: r.route(k) for k in KEYS}
    moved = [k for k in KEYS if before[k] != after[k]]
    assert moved and all(after[k] == "r5" for k in moved)
    assert 0.08 < len(moved) / len(KEYS) < 0.35  # about 1/5


def test_weight_scales_share():
    r = VirtualNodeRouter(vnodes=200)
    r.add_node("small", 1)
    r.add_node("big", 3)
    share = sum(r.route(k) == "big" for k in KEYS) / len(KEYS)
    assert 0.6 < share < 0.9


def test_plain_acquire_goes_home_and_tracks_load():
    r = ring_router()
    n = r.acquire("q1", "k1")
    assert n == r.route("k1") and r.load(n) == 1
    r.release("q1")
    assert r.load(n) == 0


def test_load_factor_below_one_rejected():
    with pytest.raises(ValueError):
        BoundedLoadRouter(load_factor=0.99)


def test_bounded_respects_capacity_under_random_traffic():
    rng = random.Random(1)
    r = ring_router(BoundedLoadRouter, load_factor=1.25)
    live = []
    for i in range(5000):
        if live and rng.random() < 0.45:
            r.release(live.pop(rng.randrange(len(live))))
        cap = r.capacity()
        node = r.acquire(i, rng.choice(KEYS[:50]))
        assert r.load(node) <= cap
        live.append(i)


def test_spill_walks_clockwise_in_ring_order():
    r = ring_router(BoundedLoadRouter, n=4, load_factor=1.0)
    key = "hotkey"
    h = hash64(key)
    ring = sorted(r._ring)
    start = next((i for i, (p, _) in enumerate(ring) if p >= h), 0)
    order = []
    for step in range(len(ring)):
        n = ring[(start + step) % len(ring)][1]
        if n not in order:
            order.append(n)
    # lf=1, nothing released: each request fills one node, then spills to the next.
    got = [r.acquire(i, key) for i in range(4)]
    assert got == order
    assert r.route(key) == order[0]


def test_bounded_never_exceeds_cap_with_single_hot_key():
    r = ring_router(BoundedLoadRouter, load_factor=1.25)
    for i in range(400):
        r.acquire(i, "k0")
    loads = [r.load(n) for n in r.nodes]
    assert sum(loads) == 400
    assert max(loads) <= -(-125 * 400 // (100 * 4))  # ceil(1.25 * 400 / 4) = 125
    assert sum(1 for x in loads if x > 0) == 4  # one key still spread over every node


def test_remove_node_drops_its_load_from_active():
    r = ring_router(BoundedLoadRouter, load_factor=1.25)
    for i in range(40):
        r.acquire(i, KEYS[i])
    gone = r.nodes[1]
    removed_load = r.load(gone)
    total = sum(r.load(n) for n in r.nodes)
    r.remove_node(gone)
    assert sum(r.load(n) for n in r.nodes) == total - removed_load
    assert r.load(gone) == 0


def test_release_after_remove_is_safe_and_does_not_corrupt_loads():
    r = ring_router(BoundedLoadRouter, load_factor=1.25)
    ids = {}
    for i in range(40):
        ids[i] = r.acquire(i, KEYS[i])
    victim = "r2"
    victims = [i for i, n in ids.items() if n == victim]
    assert victims
    snapshot = {n: r.load(n) for n in r.nodes if n != victim}
    r.remove_node(victim)
    for i in victims:
        r.release(i)  # must not raise or touch other nodes
    assert {n: r.load(n) for n in r.nodes} == snapshot


def test_release_of_old_incarnation_does_not_decrement_readded_node():
    r = ring_router(BoundedLoadRouter, load_factor=2.0)
    old = [i for i in range(60) if r.acquire(i, KEYS[i]) == "r2"]
    assert old
    r.remove_node("r2")
    r.add_node("r2")
    fresh = r.acquire("new", "k1")
    for i in old:
        r.release(i)
    assert r.load("r2") == (1 if fresh == "r2" else 0)


def test_all_released_returns_loads_to_zero():
    r = ring_router(BoundedLoadRouter)
    for i in range(100):
        r.acquire(i, KEYS[i])
    for i in range(100):
        r.release(i)
    assert all(r.load(n) == 0 for n in r.nodes)
