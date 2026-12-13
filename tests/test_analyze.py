from bench import analyze


def req(at, ttft, tpot=0.03, complete=True, status=200, **kw):
    r = {"at": at, "ttft": ttft, "tpot": tpot, "e2e": ttft + 1, "complete": complete, "status": status, "tokens": 32}
    r.update(kw)
    return r


def doc(reqs, **kw):
    d = {"arm": "a", "repeat": 0, "rate": 10, "duration": 60,
         "pods": {"p0": {"success": 30, "prefix_hits": 60, "prefix_queries": 100},
                  "p1": {"success": 10, "prefix_hits": 20, "prefix_queries": 100}},
         "epp_before": {"e": {"router_acquire_total": 5, "router_spill_total": 1}},
         "epp_after": {"e": {"router_acquire_total": 45, "router_spill_total": 11}},
         "loadgen": {"requests": reqs}}
    d.update(kw)
    return d


def test_goodput_applies_slos_window_and_error_counting():
    reqs = [req(1, 9.0),                       # before warm-up: ignored
            req(31, 0.5), req(32, 1.9), req(33, 2.1),            # last one misses TTFT
            req(34, 0.5, tpot=0.2),                              # misses TPOT
            req(35, 0.5, complete=False, error="X"),             # error
            req(36, 0.5, status=503, complete=False)]
    s = analyze.summarize(doc(reqs))
    assert s["n"] == 6 and s["errors"] == 2
    assert abs(s["goodput"] - 2 / 6) < 1e-9


def test_counters_and_imbalance_and_spill_rate():
    s = analyze.summarize(doc([req(40, 0.1)]))
    assert abs(s["hit_rate"] - 0.4) < 1e-9
    assert s["imbalance"] == 30 / 20 and s["pod_requests"] == [30, 10]
    assert s["spilled"] == 10 and abs(s["spill_rate"] - 0.25) < 1e-9


def test_no_plugin_metrics_means_none_not_zero():
    d = doc([req(40, 0.1)], epp_before={"e": {}}, epp_after={"e": {}})
    s = analyze.summarize(d)
    assert s["spill_rate"] is None and s["spilled"] is None


def test_percentiles_and_timeline():
    reqs = [req(31 + i * 0.1, 0.1 * (i + 1)) for i in range(100)]
    s = analyze.summarize(doc(reqs))
    assert abs(s["ttft"]["p50"] - 5.1) < 0.2 and s["ttft"]["p99"] > s["ttft"]["p95"] > s["ttft"]["p50"]
    assert [t for t, _ in s["timeline"]] == [0, 10, 20, 30, 40, 50]


def test_load_dir_reads_plain_and_gzipped(tmp_path):
    import gzip, json
    d = doc([req(40, 0.1)])
    (tmp_path / "a-r0.json").write_text(json.dumps(d))
    with gzip.open(tmp_path / "b-r0.json.gz", "wt") as f:
        json.dump(dict(d, arm="b"), f)
    assert sorted(s["arm"] for s in analyze.load_dir(tmp_path)) == ["a", "b"]


def test_epp_split_prefers_framework_counter_and_handles_missing():
    d = doc([req(40, 0.1)], epp_before={"a": {"llm_d_epp_fairness_id_resolved_total": 10}, "b": {}},
            epp_after={"a": {"llm_d_epp_fairness_id_resolved_total": 30}, "b": {"llm_d_epp_fairness_id_resolved_total": 50}})
    assert analyze.summarize(d)["epp_split"] == [50, 20]
    assert analyze.summarize(doc([req(40, 0.1)]))["epp_split"] == [40]      # falls back to router_acquire_total
    assert analyze.summarize(doc([req(40, 0.1)], epp_before={}, epp_after={"e": {}}))["epp_split"] is None


def test_attribution_uses_ring_home_and_emulator_ground_truth():
    from bench.loadgen import key_prefix
    pods = {"emu-a": {"success": 1, "prefix_hits": 0, "prefix_queries": 1},
            "emu-b": {"success": 1, "prefix_hits": 0, "prefix_queries": 1}}
    ring = analyze.ring_for(("emu-a", "emu-b"))
    home = {k: analyze.home_pod(ring, analyze.router_key(key_prefix(k, 12800))) for k in range(2)}
    assert set(home.values()) <= {"emu-a", "emu-b"}
    other = {p: ({"emu-a", "emu-b"} - {p}).pop() for p in ("emu-a", "emu-b")}
    reqs = [req(31, 0.5, key=0, served_by=home[0], prompt_tokens=100, cached_tokens=96, co_prefill_tokens=0),
            req(32, 0.5, key=1, served_by=home[1], prompt_tokens=100, cached_tokens=96, co_prefill_tokens=0),
            req(33, 0.5, tpot=0.3, key=1, served_by=other[home[1]], prompt_tokens=100, cached_tokens=0,
                co_prefill_tokens=4000)]
    a = analyze.summarize(doc(reqs, pods=pods))["attribution"]
    assert a["n"] == 3 and abs(a["off_home"] - 1 / 3) < 1e-9
    assert a["off_home_hit"] == 0 and a["home_hit"] == 1
    assert a["co_prefill_bad_tpot"] == 4000 and a["co_prefill_ok_tpot"] == 0


def test_router_key_matches_plugin_derivation():
    assert analyze.router_key("abc") == "\x00user:abc\n"
    assert len(analyze.router_key("x" * 9000)) == 513
    assert analyze.summarize(doc([req(31, 0.5)]))["attribution"] is None
