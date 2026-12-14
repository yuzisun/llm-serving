import json

from bench.autoscale import ready_series, scaledobject_yaml, score
from bench.lane_metrics import parse, totals
from bench.loadgen import parse_ramp, schedule_ramp, window_stats


def test_ramp_rates_follow_the_steps():
    steps = parse_ramp("0:10,100:30,200:10")
    s = schedule_ramp(300, 0.25, 1.1, steps, 300, 0)
    n = lambda lo, hi: sum(1 for t, _ in s if lo <= t < hi)
    assert 800 < n(0, 100) < 1200 and 2600 < n(100, 200) < 3400 and 800 < n(200, 300) < 1200
    assert all(0 <= t < 300 for t, _ in s) and s == sorted(s)


def test_window_stats_counts_only_finished_requests_in_the_window():
    recs = [{"t_end": 5, "complete": True, "ttft": 0.5, "tpot": 0.05},
            {"t_end": 8, "complete": True, "ttft": 3.0, "tpot": 0.05},
            {"t_end": 9, "error": "X"},
            {"t_end": 1, "complete": True, "ttft": 0.1, "tpot": 0.01},
            {}]
    w = window_stats(recs, 10, 6)
    assert w["done"] == 3 and w["goodput"] == round(1 / 3, 4) and w["errors"] == 1 and w["in_flight"] == 1


def test_lane_metrics_totals():
    text = ('# TYPE vllm:num_requests_running gauge\nvllm:num_requests_running{model_name="m"} 3\n'
            'vllm:num_requests_waiting{model_name="m"} 2\nvllm:kv_cache_usage_perc{model_name="m"} 0.5\nother 9\n')
    t = totals([parse(text), parse(text)])
    assert t == {"pods": 2, "running": 6.0, "waiting": 4.0, "kv_usage": 1.0, "in_flight": 10.0}


def test_scaledobject_targets_the_lane():
    y = scaledobject_yaml("b", 4, 8, 4, "in_flight", 120)
    assert "name: emu-b" in y and "minReplicaCount: 4" in y and 'valueLocation: "in_flight"' in y


def test_score_phases_and_scale_up_lag():
    t0 = 1000.0
    ev = [{"t": t0 - 5, "pod": f"emu-b-{i}", "ready": True, "deleting": False} for i in range(4)]
    ev += [{"t": t0 + 130, "pod": "emu-b-4", "ready": True, "deleting": False}]
    reqs = [{"at": t, "complete": True, "ttft": 0.2 if t < 100 else 3.0, "tpot": 0.02} for t in range(0, 200)]
    doc = {"lane": "b", "autoscaled": True, "arm": "kv-sticky2", "repeat": 0, "ramp": [[0, 10], [100, 30]],
           "duration": 200, "pod_events": ev, "loadgen": {"t0_wall": t0, "requests": reqs}}
    assert ready_series(doc) == [(0.0, 4), (130.0, 5)]
    s = score(doc)
    assert s["phases"][0]["goodput"] == 1.0 and s["phases"][1]["goodput"] == 0.0
    assert s["first_new_pod_ready_s"] == 30 and s["peak_workers"] == 5 and s["windows_below_95"] == 10
    assert s["pod_seconds"] == 4 * 130 + 5 * 70
