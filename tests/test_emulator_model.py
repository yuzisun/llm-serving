import zlib

from emulator.model import Engine, Params, block_hashes, tokenize


def drain(e, t=0.0, limit=100000):
    evs = []
    while e.has_work and limit:
        dt, ev = e.step(t)
        t += dt
        evs += ev
        limit -= 1
    return t, evs


def toks(n, tag="a"):
    return [zlib.crc32(f"{tag}{i}".encode()) for i in range(n)]


def test_tokenize_equal_prefixes_share_tokens():
    a, b = tokenize("hello world, shared prefix then A"), tokenize("hello world, shared prefix then B")
    assert a[:7] == b[:7] and a != b


def test_chain_hash_covers_whole_prefix():
    x = block_hashes([1] * 16 + [2] * 16, 16)
    y = block_hashes([9] * 16 + [2] * 16, 16)
    assert x[0] != y[0] and x[1] != y[1]


def test_emits_max_tokens_then_finishes_and_frees():
    e = Engine(Params(kv_blocks=64))
    s = e.add("r", toks(40), 5, 0.0)
    _, evs = drain(e)
    assert [v.token_index for v in evs] == [1, 2, 3, 4, 5] and evs[-1].done
    assert s.first_token < s.finished and e.private_total == 0
    assert all(r == 0 for r in e.cache.values())  # nothing pinned after finish


def test_second_request_hits_prefix_and_gets_lower_ttft():
    e = Engine(Params(kv_blocks=256))
    shared = toks(160)
    a = e.add("a", shared + [1, 2, 3], 2, 0.0)
    t, _ = drain(e)
    b = e.add("b", shared + [7, 8, 9], 2, t)
    drain(e, t)
    assert a.cached_tokens == 0 and b.cached_tokens == 160  # 10 full blocks reused
    assert (b.first_token - b.arrived) < (a.first_token - a.arrived)
    assert 0 < e.prefix_hits / e.prefix_queries < 1


def test_nested_prefix_partial_reuse():
    e = Engine(Params(kv_blocks=256))
    base = toks(64)
    e.add("a", base + toks(64, "x"), 1, 0.0)
    t, _ = drain(e)
    b = e.add("b", base + toks(64, "y"), 1, t)   # shares only the first 4 blocks
    drain(e, t)
    assert b.cached_tokens == 64


def test_kv_capacity_blocks_admission_and_head_of_line_waits():
    e = Engine(Params(kv_blocks=20, max_num_seqs=8))
    a = e.add("a", toks(160), 16, 0.0)        # 11 blocks
    b = e.add("b", toks(160, "b"), 16, 0.0)   # 11 blocks: does not fit alongside a
    e.step(0.0)
    assert a in e.decoding and b in e.waiting
    drain(e)
    assert b.finished is not None and b.scheduled > a.scheduled


def test_max_num_seqs_limits_running():
    e = Engine(Params(max_num_seqs=3))
    for i in range(10):
        e.add(str(i), toks(20, str(i)), 50, 0.0)
    e.step(0.0)
    assert e.running == 3 and len(e.waiting) == 7


def test_eviction_frees_unreferenced_cache_for_new_request():
    e = Engine(Params(kv_blocks=24))
    t = 0.0
    for i in range(6):                         # each leaves ~8 cached blocks; 6*8 > 24
        e.add(str(i), toks(128, str(i)), 1, t)
        t, _ = drain(e, t)
    assert len(e.cache) <= 24 and all(s.finished for s in e.finished) and len(e.finished) == 6


def test_abort_releases_blocks_everywhere():
    e = Engine(Params(kv_blocks=64))
    s = e.add("a", toks(64), 100, 0.0)
    e.step(0.0); e.step(0.1)                   # now decoding
    assert e.private_total > 0 or e.cache
    e.abort(s)
    assert e.private_total == 0 and all(r == 0 for r in e.cache.values()) and not e.has_work


def test_step_time_grows_with_batch_and_prefill():
    p = Params()
    e1 = Engine(p); e1.add("a", toks(16), 10, 0.0)
    e8 = Engine(p)
    for i in range(8):
        e8.add(str(i), toks(16, str(i)), 10, 0.0)
    for e in (e1, e8):
        e.step(0.0)                           # finish prefill
    d1, _ = e1.step(1.0)
    d8, _ = e8.step(1.0)
    assert d8 > d1


def test_deterministic():
    def run():
        e = Engine(Params(kv_blocks=128))
        for i in range(12):
            e.add(str(i), toks(48 + i, str(i % 3)), 6, i * 0.01)
        return drain(e)[0], e.prefix_hits
    assert run() == run()


def test_prefill_counters_and_co_prefill_attribution():
    p = Params(kv_blocks=512)
    e = Engine(p)
    a = e.add("a", toks(40, "a"), 50, 0.0)       # long decode
    t, _ = e.step(0.0)                            # a prefills
    t2, _ = e.step(t)                             # a decoding
    b = e.add("b", toks(1000, "b"), 2, t + t2)    # a miss arrives while a decodes
    drain(e, t + t2)
    assert e.prefill_tokens == 40 + 1000
    assert abs(e.prefill_seconds - p.prefill_per_token_s * 1040) < 1e-9
    assert a.co_prefill_tokens == 1000 and b.co_prefill_tokens == 0
