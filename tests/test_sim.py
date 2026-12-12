import json

from sim.sim1 import N_REQUESTS, run


def test_conservation_and_per_replica_sums():
    s = run()
    assert s["total"]["requests"] == N_REQUESTS
    assert sum(r["requests"] for r in s["rows"]) == N_REQUESTS
    assert sum(r["spilled"] for r in s["rows"]) == s["total"]["spilled"]
    assert 0 <= s["goodput"] <= 1


def test_deterministic_for_same_seed():
    # json.dumps: the TOTAL row's util% is NaN, and NaN != NaN
    assert json.dumps(run(seed=3)) == json.dumps(run(seed=3))


def test_removed_and_added_replicas_serve_fewer_requests():
    rows = {r["replica"]: r for r in run()["rows"]}
    others = [rows["r1"]["requests"], rows["r3"]["requests"], rows["r4"]["requests"]]
    assert rows["r2"]["requests"] < min(others)
    assert rows["r5"]["requests"] < min(others)


def test_plain_router_never_spills():
    s = run(kind="plain")
    assert s["total"]["spilled"] == 0


def test_key_moves_reported_for_both_events():
    moves = run()["key_moves"]
    assert [m["event"] for m in moves] == ["remove", "add"]
