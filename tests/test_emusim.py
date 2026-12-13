from bench import analyze as A
from sim import emusim as E

PODS = ["emu-t-0", "emu-t-1", "emu-t-2", "emu-t-3"]


def small(policy, **kw):
    return E.Sim(PODS, E.base_params(), policy, rate=8, duration=12, **kw).run()


def test_conserves_requests_and_is_deterministic():
    a, b = small("ring-plain"), small("ring-plain")
    reqs = a["loadgen"]["requests"]
    assert len(reqs) == len(E.schedule(300, 0.25, 1.1, 8, 12, 0))
    assert all(r["complete"] and r["tokens"] == 32 for r in reqs)
    assert reqs == b["loadgen"]["requests"]


def test_unbounded_ring_places_every_request_on_its_home_pod():
    d = small("ring-plain")
    att = A.summarize(d, warm=0)["attribution"]
    assert att["off_home"] == 0.0


def test_bounded_ring_spills_and_default_uses_prefix_affinity():
    tight = small("ring-lf1.1")
    assert A.summarize(tight, warm=0)["attribution"]["off_home"] > 0
    d = small("llmd-default")
    hits = sum(r["cached_tokens"] > 0 for r in d["loadgen"]["requests"])
    assert hits > len(d["loadgen"]["requests"]) * 0.3


def test_prefill_scale_slows_cache_misses():
    slow = E.Sim(PODS, E.base_params(2.0), "random", rate=8, duration=12).run()
    fast = E.Sim(PODS, E.base_params(0.5), "random", rate=8, duration=12).run()
    ttft = lambda d: sum(r["ttft"] for r in d["loadgen"]["requests"])
    assert ttft(slow) > ttft(fast)


class FakeEngine:
    def __init__(self, waiting, running):
        self.waiting, self.running, self.kv_usage = [None] * waiting, running, 0.0


class FakeSim:
    def __init__(self, loads):
        self.engines = {p: FakeEngine(w, r) for p, (w, r) in loads.items()}


def test_policy_names_parse():
    for name in ("score-r5", "scraped-lf2.0", "sticky-lf1.5", "sticky-d2-lf2.0", "sticky-lf1000000"):
        assert E.known(name), name
    assert E.parse_sticky("sticky-d2-lf2.0") == (2, 2.0)
    assert E.parse_sticky("sticky-lf1.5") == (None, 1.5)
    assert not E.known("sticky-lf")


def test_sticky_places_new_key_on_least_loaded_then_sticks_until_cap():
    pol = E.Sticky(PODS, 1.5, n_epp=2)
    req = {"rkey": "k"}
    busy = FakeSim({PODS[0]: (3, 4), PODS[1]: (0, 1), PODS[2]: (2, 2), PODS[3]: (1, 4)})
    first = pol.choose(0, req, 0, 0.0, busy)
    assert first == PODS[1]
    # load moves around but the home stays below the cap: the key sticks
    moved = FakeSim({PODS[0]: (0, 0), PODS[1]: (0, 2), PODS[2]: (0, 2), PODS[3]: (0, 1)})   # cap = ceil(1.5*6/4) = 3
    assert pol.choose(1, req, 0, 1.0, moved) == PODS[1]
    # home at the cap (ceil(1.5 * 9 / 4) = 4): this request goes to the least-loaded pod, the table keeps the home
    hot = FakeSim({PODS[0]: (0, 0), PODS[1]: (2, 2), PODS[2]: (0, 2), PODS[3]: (0, 2)})
    assert pol.choose(2, req, 0, 2.0, hot) == PODS[0]
    assert pol.table[0]["k"] == PODS[1]
    # the other EPP replica has its own table
    assert "k" not in pol.table[1]


def test_sticky_d_limits_first_placement_to_ring_candidates():
    pol = E.Sticky(PODS, 2.0, n_epp=1, d=2)
    req = {"rkey": "k"}
    first_two = pol.order("k")[:2]
    loads = {p: (0, 5) for p in PODS}
    for p in PODS:
        if p not in first_two:
            loads[p] = (0, 0)           # idle pods outside the candidate set are not chosen
    loads[first_two[1]] = (0, 3)
    assert pol.choose(0, req, 0, 0.0, FakeSim(loads)) == first_two[1]


def test_scraped_bounded_walks_past_pods_at_cap():
    pol = E.ScrapedBounded(PODS, 1.0)
    order = pol.order("k")
    loads = {p: (0, 0) for p in PODS}
    loads[order[0]] = (2, 3)            # cap = ceil(1.0 * 6 / 4) = 2
    assert pol.choose(0, {"rkey": "k"}, 0, 0.0, FakeSim(loads)) == order[1]


def test_new_policies_run_end_to_end():
    for name in ("score-r5", "scraped-lf2.0", "sticky-d2-lf2.0"):
        for mode in ("one", "split"):
            d = small(name, epp_mode=mode)
            assert all(r["complete"] for r in d["loadgen"]["requests"])


class FakeCacheEngine(FakeEngine):
    def __init__(self, waiting, running, cache=()):
        super().__init__(waiting, running)
        self.cache = {h: 0 for h in cache}


def test_kv_view_is_delayed_and_shared():
    sim = FakeSim({p: (0, 0) for p in PODS})
    sim.engines = {p: FakeCacheEngine(0, 0) for p in PODS}
    view = E.KVView(PODS, event_s=0.05, delay_s=0.1)
    assert view.get(0.0, sim)[PODS[0]] == frozenset()
    sim.engines[PODS[0]].cache = {7: 0}
    assert 7 not in view.get(0.06, sim)[PODS[0]]       # published at 0.06, visible from 0.16
    assert 7 in view.get(0.17, sim)[PODS[0]]


def test_kv_sticky_prefers_least_loaded_holder_and_spills_at_cap():
    pol = E.KVSticky(PODS, 1.5, n_epp=2, delay_s=0.0)
    req = {"rkey": "k", "eblocks": [1, 2, 3, 4]}
    sim = FakeSim({})
    sim.engines = {PODS[0]: FakeCacheEngine(0, 3, [1, 2, 3, 4]), PODS[1]: FakeCacheEngine(0, 1, [1, 2]),
                   PODS[2]: FakeCacheEngine(0, 0), PODS[3]: FakeCacheEngine(0, 2)}
    # holders: pod0 (4/4 blocks) and pod1 (2/4 >= half); pod1 is less loaded; idle pod2 holds nothing
    assert pol.choose(0, req, 0, 0.0, sim) == PODS[1]
    # the other replica sees the same holders from the shared view
    assert pol.choose(1, req, 1, 0.0, sim) == PODS[1]
    pol2 = E.KVSticky(PODS, 1.0, n_epp=1, delay_s=0.0)
    sim.engines[PODS[1]].running = 3       # cap = ceil(1.0 * 9 / 4) = 3: both holders at cap -> least-loaded pod
    assert pol2.choose(2, req, 0, 0.0, sim) == PODS[2]


def test_kv_sticky_remembers_own_placements_until_events_arrive():
    pol = E.KVSticky(PODS, 1e6, n_epp=1, delay_s=10.0)
    req = {"rkey": "k", "eblocks": [1, 2]}
    sim = FakeSim({})
    sim.engines = {p: FakeCacheEngine(0, 0) for p in PODS}
    first = pol.choose(0, req, 0, 0.0, sim)
    sim.engines[first].running = 2         # busier now, but the key sticks via the pending record
    assert pol.choose(1, req, 0, 0.5, sim) == first


def test_balanced_router_spreads_popular_keys_and_replicas_agree():
    from router.balanced import BalancedRouter
    rs = [BalancedRouter(vnodes=50, alpha=1.0, load_factor=1e6, rebalance_every=50, slack=0.3) for _ in range(2)]
    nodes = [f"n{i}" for i in range(4)]
    for r in rs:
        for n in nodes:
            r.add_node(n)
    import random
    rng = random.Random(0)
    keys = [f"k{i}" for i in range(8)]
    for i in range(4000):
        k = rng.choice(keys)
        r = rs[i % 2]
        r.acquire(i, k)
        r.release(i)
    a, b = rs[0].assigned, rs[1].assigned
    assert a and set(a) == set(b)
    assert sum(a[k][0] == b[k][0] for k in a) >= len(a) - 1
    assert len({a[k][0] for k in a}) == 4  # 8 equal keys over 4 nodes use every node


def test_kv_policies_run_end_to_end():
    for name in ("precise", "kvs-lf2.0", "bal-a3-lf2.0-s0.3"):
        for mode in ("one", "split"):
            d = small(name, epp_mode=mode)
            assert all(r["complete"] for r in d["loadgen"]["requests"])


def test_beating_precise_policies_parse_and_run():
    names = ("cost", "cost-h0.5-w2-c2", "kvh", "kvh-s0.3", "kvs-lf1e6-d2", "kvs-lf1e6-l", "kvs-lf1e6-l-k32",
             "kvs-lf1e6-l-k32-e1", "precise-q16", "precise-q16-e2")
    for name in names:
        assert E.known(name), name
        d = small(name, epp_mode="split", prompt_mix="400:4,3200:1")
        assert all(r["complete"] for r in d["loadgen"]["requests"]), name
    assert not E.known("kvs-lf1e6-k")


def test_prompt_mix_gives_each_key_a_fixed_size():
    from bench.loadgen import key_chars
    mix = "400:4,1600:3,3200:2,8000:1"
    sizes = [key_chars(k, 12800, mix) for k in range(300)]
    assert set(sizes) == {1600, 6400, 12800, 32000}
    assert sizes == [key_chars(k, 999, mix) for k in range(300)]        # independent of the default size
    assert key_chars(7, 12800, "") == 12800
    d = small("precise", prompt_mix=mix)
    by_key = {}
    for r in d["loadgen"]["requests"]:
        by_key.setdefault(r["key"], set()).add(r["prompt_tokens"] // 100)
    assert all(len(v) == 1 for v in by_key.values())                    # one prompt length per key (± question)
    assert len({next(iter(v)) for v in by_key.values()}) > 1


def test_local_accounting_spreads_simultaneous_new_keys():
    sim = E.Sim(PODS, E.base_params(), "kvs-lf1e6-l", rate=8, duration=12)
    sim.engines = {p: FakeCacheEngine(0, 0) for p in PODS}
    picks = [sim.policy.choose(f"r{i}", sim.key(1000 + i), 0, 0.0, sim) for i in range(4)]
    assert len(set(picks)) == 4          # all looked idle at the scrape; local counts spread them
