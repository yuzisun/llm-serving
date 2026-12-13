import json
import subprocess
import sys

from sim.demo import run, run_json


def test_no_event_matches_the_simulator():
    from sim.emusim import simulate
    d = run("ring-lf2.0", rate=12, duration=30)
    ref = simulate("ring-lf2.0", d["pods"], rate=12, duration=30, n_epp=2, epp_mode="split")
    ttft = [r.get("ttft") for r in ref["loadgen"]["requests"]]
    assert [None if t is None else round(t, 4) for t in ttft] == d["requests"]["ttft"]
    assert len(d["samples"]["t"]) == 31 and len(d["samples"]["load"][0]) == 4


def test_worker_restart_fails_in_flight_requests_and_empties_the_cache():
    d = run("llmd-precise", rate=16, duration=30, events=[{"kind": "worker-restart", "t": 15, "pod": 1}])
    r = d["requests"]
    failed = [i for i in range(len(r["at"])) if r["ttft"][i] is None]
    assert failed and all(r["pod"][i] == 1 for i in failed)
    assert all(abs(r["at"][i] + r["done"][i] - 15) < 1e-3 for i in failed)


def test_epp_restart_keeps_every_arm_running():
    for arm in ("ring-lf2.0", "llmd-default", "kv-sticky", "llmd-precise"):
        d = run(arm, rate=12, duration=25, events=[{"kind": "epp-restart", "t": 12}])
        assert all(t is not None for t in d["requests"]["ttft"]), arm


def test_burst_adds_traffic_only_inside_the_window():
    base = run("random", rate=8, duration=30)
    burst = run("random", rate=8, duration=30, events=[{"kind": "burst", "t": 10, "until": 20, "rate": 10}])
    count = lambda d, lo, hi: sum(1 for at in d["requests"]["at"] if lo <= at < hi)
    assert count(burst, 0, 10) == count(base, 0, 10) and count(burst, 20, 30) == count(base, 20, 30)
    assert count(burst, 10, 20) > count(base, 10, 20) + 50


def test_run_json_round_trips():
    out = json.loads(run_json(json.dumps({"arm": "kv-sticky", "rate": 6, "duration": 12, "kv_delay": 2})))
    assert out["arm"] == "kv-sticky" and len(out["requests"]["at"]) > 20


def test_demo_bundle_is_current():
    r = subprocess.run([sys.executable, "scripts/build_demo.py", "--check"], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
