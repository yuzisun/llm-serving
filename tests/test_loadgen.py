import asyncio
import json

from bench import loadgen
from emulator.model import Params
from emulator.server import serve


def test_schedule_is_seeded_and_hot_share_roughly_right():
    a = loadgen.schedule(300, 0.25, 1.1, rate=50, duration=100, seed=1)
    assert a == loadgen.schedule(300, 0.25, 1.1, rate=50, duration=100, seed=1)
    assert abs(sum(1 for _, k in a if k == 0) / len(a) - 0.25) < 0.03
    assert abs(len(a) - 5000) < 300 and all(0 <= k < 300 for _, k in a)


def test_prefix_is_stable_per_key_and_distinct_across_keys():
    assert loadgen.key_prefix(3, 2000) == loadgen.key_prefix(3, 2000) and len(loadgen.key_prefix(3, 2000)) == 2000
    assert loadgen.key_prefix(3, 2000)[:512] != loadgen.key_prefix(4, 2000)[:512]


def test_end_to_end_against_emulator_records_ttft_tpot_and_hits():
    async def t():
        fast = Params(kv_blocks=2048, step_base_s=0.001, step_per_seq_s=0.0001, prefill_per_token_s=0.000005)
        s, srv, drv = await serve(fast, 0.0, port=0)
        port = srv.sockets[0].getsockname()[1]
        ns = type("A", (), dict(url=f"http://127.0.0.1:{port}/v1/chat/completions", rate=40, duration=1.5, drain=10,
                                seed=0, keys=5, hot_share=0.5, zipf=1.1, prompt_chars=2000, max_tokens=6))
        recs = await loadgen.run(ns)
        drv.cancel(); srv.close()
        return recs, s
    recs, s = asyncio.run(t())
    assert len(recs) > 30 and all(r["complete"] for r in recs)
    assert all(r["ttft"] > 0 and r["tpot"] > 0 and r["tokens"] == 6 for r in recs)
    assert s.engine.prefix_hits > 0   # repeated keys reuse the prefix cache
    assert all(r["served_by"] == s.served_by and r["prompt_tokens"] > 0 for r in recs)
    assert any(r["cached_tokens"] > 0 for r in recs) and any(r["cached_tokens"] == 0 for r in recs)
    assert all(r["co_prefill_tokens"] >= 0 for r in recs)
    # the worker's share of TTFT: parts are non-negative, add up to at most the server TTFT, which the client sees
    for r in recs:
        assert min(r["recv_s"], r["queue_s"], r["prefill_s"]) >= 0
        assert r["recv_s"] + r["queue_s"] + r["prefill_s"] <= r["server_ttft_s"] + 1e-3
        assert r["server_ttft_s"] <= r["ttft"] + 1e-3
    json.dumps(recs)
