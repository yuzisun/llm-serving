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
