import pytest

from router.hotkey import HotKeyRouter

NODES = ["n0", "n1", "n2", "n3"]


def make(**kw):
    r = HotKeyRouter(vnodes=50, min_requests=0, **kw)
    for n in NODES:
        r.add_node(n)
    return r


def test_cold_key_stays_on_its_home_and_hot_key_spreads_to_clockwise_successors():
    r = make(alpha=2.0, load_factor=1e6)
    order = list(r._walk("hot"))
    placed = []
    for i in range(2000):                      # hot key ~20% of traffic -> ceil(2 * 0.2 * 4) = 2 homes
        if i % 5 == 0:
            placed.append(r.acquire(f"h{i}", "hot"))   # never released: in-flight load builds up on its homes
        else:
            r.acquire(f"c{i}", f"cold{i}")
            r.release(f"c{i}")
    late = placed[100:]                        # after the share estimate has settled
    assert set(late) == set(order[:2])
    assert abs(late.count(order[0]) - late.count(order[1])) <= 2   # least-loaded alternation
    assert r.copied > 0
    assert r.acquire("c", "cold-x") == r.route("cold-x")


def test_share_decays_and_copies_are_bounded_by_node_count():
    r = make(alpha=4.0, half_life=10)
    assert r.copies(1.0) == 4 and r.copies(0.0) == 1
    for _ in range(50):
        r.observe("a")
    s_hot = r.observe("a")
    for i in range(100):
        r.observe(f"x{i}")
    assert r.observe("a") < s_hot / 10


def test_falls_back_to_bounded_walk_when_all_homes_are_at_cap():
    r = make(alpha=0.01, load_factor=1.0)      # one home only, tight cap
    nodes = {r.acquire(f"q{i}", "k") for i in range(8)}
    assert nodes == set(NODES)                 # the cap forces spill around the ring


def test_rejects_bad_parameters():
    with pytest.raises(ValueError):
        HotKeyRouter(alpha=0)
