import itertools

from bench import lanes, run_parallel as P


def test_schedule_never_reuses_a_lane_in_a_round_and_rotates_across_repeats():
    exps = list(itertools.product(["d", "p", "b"], [1.0, 0.5, 2.0]))   # 9 experiments, 4 lanes
    plan = P.schedule(exps, list("abcd"), repeats=4)
    assert len(plan) == 9                            # 36 jobs on 4 lanes: fully packed
    for _, slots in plan:
        ls = [l for l, _, _ in slots]
        assert len(ls) == len(set(ls))
    runs = [(e, l) for _, slots in plan for l, _, e in slots]
    assert len(runs) == 9 * 4
    for e in exps:                                   # each experiment visits all 4 lanes over 4 repeats
        assert sorted(l for x, l in runs if x == e) == list("abcd")


def test_tags_match_earlier_run_names():
    assert [P.tag_for(s) for s in (1.0, 0.5, 2.0)] == ["p1x", "p05x", "p2x"]


def test_lane_manifest_is_isolated_from_the_original_pool():
    y = lanes.render("b")
    assert "app: vllm-emulator" not in y and "name: emu-pool" not in y
    assert 'headers: [{name: x-bench-lane, value: "b"}]' in y and "--pool-name, pool-b" in y


def test_schedule_rotates_even_when_experiments_equal_lanes():
    plan = P.schedule(["w", "x", "y", "z"], list("abcd"), repeats=2)
    assert len(plan) == 2
    lanes_of_w = [l for _, slots in plan for l, _, e in slots if e == "w"]
    assert lanes_of_w == ["a", "b"]
