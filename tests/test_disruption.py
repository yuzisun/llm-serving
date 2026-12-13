from bench import disruption as D


def r(at, ok=True, pod="a", status=200, cached=100, **kw):
    d = {"at": at, "ttft": 0.5, "tpot": 0.03, "complete": ok, "status": status, "served_by": pod,
         "prompt_tokens": 100, "cached_tokens": cached}
    d.update(kw)
    return d


def doc(reqs, events, t_inject=1060.0):
    return {"scenario": "crash", "arm": "x", "t_inject": t_inject, "pod_events": events,
            "loadgen": {"t0_wall": 1000.0, "requests": reqs}}


def test_intervals_handle_crash_and_return_and_deletion():
    ev = [{"t": 1000, "pod": "a", "ready": True}, {"t": 1061, "pod": "a", "ready": False},
          {"t": 1070, "pod": "a", "ready": True}, {"t": 1000, "pod": "b", "ready": True},
          {"t": 1080, "pod": "b", "ready": False, "deleting": True}, {"t": 1090, "pod": "b", "ready": False, "gone": True},
          {"t": 1005, "pod": "c", "ready": False}]     # new pod starting up: not "leaving"
    iv = D.unready_intervals(doc([], ev), 1000.0)
    assert iv == {"a": [(61, 70)], "b": [(80, None)]}


def test_score_dip_recovery_errors_and_late_routing():
    reqs = [r(t) for t in range(30, 60)]                                    # baseline: all good
    reqs += [r(60.5, ok=False, status=None, error="ConnectionRefusedError"),
             r(62, ok=False, status=200),                                  # cut mid-stream, served while down
             r(63, ok=False, status=503, pod=None)]
    reqs += [r(t, cached=0, tpot=0.3) for t in range(64, 70)]               # cold cache, slow
    reqs += [r(t) for t in range(70, 120)]
    ev = [{"t": 1000, "pod": "a", "ready": True}, {"t": 1061, "pod": "a", "ready": False},
          {"t": 1068, "pod": "a", "ready": True}]
    s = D.score(doc(reqs, ev))
    assert s["baseline"] == 1.0 and s["dip"] == 0.0
    assert s["recovery_s"] == 10.0                                          # windows [60,65) and [65,70) degraded
    assert s["errors_after"] == 3 and s["errors_no_byte"] == 1 and s["errors_mid_stream"] == 1
    assert s["errors_status"] == [503]
    assert s["late_routed"] == 5 and s["late_routed_failed"] == 1           # 62 and 64..67 (down 61-68)
    assert s["hit_before"] == 1.0 and s["hit_after_60s"] < 1.0
