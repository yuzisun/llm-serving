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
