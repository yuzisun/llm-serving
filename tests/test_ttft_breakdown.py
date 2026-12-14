

def test_ttft_breakdown_histogram_delta_and_quantile():
    from bench.ttft_breakdown import hist_delta, hist_quantile
    m = "llm_d_epp_request_processing_duration_seconds"
    before = {f'{m}_bucket{{api_surface="chat",le="0.001"}}': 1.0, f'{m}_bucket{{api_surface="chat",le="0.01"}}': 2.0,
              f'{m}_bucket{{api_surface="chat",le="+Inf"}}': 2.0, f'{m}_sum{{api_surface="chat"}}': 0.01,
              f'{m}_count{{api_surface="chat"}}': 2.0}
    after = {k: v + d for (k, v), d in zip(before.items(), (5.0, 9.0, 10.0, 0.05, 10.0))}
    doc = {"epp_before": {"e1": before}, "epp_after": {"e1": after}}
    b, s, c = hist_delta(doc, m)
    assert c == 10 and abs(s - 0.05) < 1e-12 and b[0.001] == 5 and b[0.01] == 9
    assert hist_quantile(b, 0.5) == 0.001 and hist_quantile(b, 0.9) == 0.01 and hist_quantile(b, 0.95) == float("inf")
