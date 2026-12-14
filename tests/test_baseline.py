from bench.baseline import run_metrics


def doc(reqs, duration=100.0):
    return {"duration": duration, "pods": {"p0": {}, "p1": {}}, "emu_params": {"p0": {"max_num_seqs": 4}},
            "loadgen": {"requests": reqs}}


def req(at, e2e=2.0, ttft=0.5, tpot=0.05, tokens=10, ok=True):
    return {"at": at, "e2e": e2e, "ttft": ttft, "tpot": tpot, "tokens": tokens, "complete": ok,
            "status": 200 if ok else None, "queue_s": 0.1, "prompt_tokens": 100, "cached_tokens": 75}


def test_window_throughput_and_littles_law():
    m = run_metrics(doc([req(t) for t in range(0, 100)]), warm=50)
    # throughput counts completions inside [50, 100): arrivals at 48..97 finish at 50..99, so 50 x 10 tokens / 50 s
    assert m["out_tps"] == 10.0
    assert m["tps_worker"] == m["out_tps"] / 2
    assert m["inflight"] == 50 / 50 * 2.0          # rate 1/s x 2 s
    assert m["occupancy"] == 2.0 / (2 * 4)
    assert m["tps_user"] == 20.0 and m["hit"] == 0.75 and m["err"] == 0.0 and m["goodput"] == 1.0


def test_errors_count_against_goodput():
    m = run_metrics(doc([req(60), req(70, ok=False)]), warm=50)
    assert m["err"] == 0.5 and m["goodput"] == 0.5
