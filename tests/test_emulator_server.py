import asyncio
import json

from emulator.model import Params
from emulator.server import serve

FAST = Params(kv_blocks=256, step_base_s=0.002, step_per_seq_s=0.0001, prefill_per_token_s=0.00001)


async def http(port, method, path, body=None, read_all=True):
    r, w = await asyncio.open_connection("127.0.0.1", port)
    data = json.dumps(body).encode() if body is not None else b""
    w.write(f"{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {len(data)}\r\n\r\n".encode() + data)
    await w.drain()
    return r, w


async def get(port, path):
    r, w = await http(port, "GET", path)
    raw = await r.read()
    w.close()
    head, _, body = raw.partition(b"\r\n\r\n")
    return int(head.split()[1]), body.decode()


async def with_server(fn, startup=0.0):
    s, srv, drv = await serve(FAST, startup, port=0)
    s._srv = srv
    port = srv.sockets[0].getsockname()[1]
    try:
        await fn(s, port)
    finally:
        drv.cancel()
        srv.close()


def decode_chunks(body: bytes) -> str:
    out = b""
    while body:
        n, _, rest = body.partition(b"\r\n")
        size = int(n, 16)
        if size == 0:
            break
        out, body = out + rest[:size], rest[size + 2:]
    return out.decode()


def run(fn, **kw):
    asyncio.run(with_server(fn, **kw))


def test_streaming_chat_returns_max_tokens_chunks_and_done():
    async def t(s, port):
        r, w = await http(port, "POST", "/v1/chat/completions",
                          {"messages": [{"role": "user", "content": "hello there " * 20}], "max_tokens": 5, "stream": True})
        raw = await r.read()
        w.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        assert b"text/event-stream" in head
        events = [l for l in decode_chunks(body).split("\n\n") if l]
        assert events[-1] == "data: [DONE]"
        chunks = [json.loads(e[6:]) for e in events[:-1]]
        usage = chunks.pop()["usage"]
        assert len(chunks) == 5 and chunks[-1]["choices"][0]["finish_reason"] == "length"
        assert usage["completion_tokens"] == 5 and usage["prompt_tokens_details"]["cached_tokens"] == 0
        assert b"x-served-by: " in head
    run(t)


def test_non_stream_completion_and_usage():
    async def t(s, port):
        r, w = await http(port, "POST", "/v1/completions", {"prompt": "abcd" * 10, "max_tokens": 3})
        raw = await r.read()
        body = json.loads(raw.partition(b"\r\n\r\n")[2])
        assert body["usage"]["completion_tokens"] == 3 and body["usage"]["prompt_tokens"] == 10
    run(t)


def test_metrics_reflect_traffic_and_prefix_cache():
    async def t(s, port):
        for _ in range(2):   # identical prompt twice: second request hits the prefix cache
            r, w = await http(port, "POST", "/v1/completions", {"prompt": "z" * 400, "max_tokens": 2})
            await r.read()
        code, text = await get(port, "/metrics")
        m = {l.split("{")[0]: float(l.rsplit(" ", 1)[1]) for l in text.splitlines() if l and not l.startswith("#") and "_bucket" not in l}
        assert code == 200
        assert m["vllm:request_success_total"] == 2
        assert m["vllm:prefix_cache_hits_total"] > 0
        assert m["vllm:prefix_cache_hits_total"] < m["vllm:prefix_cache_queries_total"]
        assert m["vllm:num_requests_running"] == 0 and m["vllm:num_requests_waiting"] == 0
        assert 'vllm:time_to_first_token_seconds_bucket{model_name="emulated-qwen3-8b",engine="0",le="+Inf"} 2' in text
    run(t)


def test_ready_is_503_until_startup_elapsed_but_health_is_ok():
    async def t(s, port):
        assert (await get(port, "/health"))[0] == 200
        assert (await get(port, "/ready"))[0] == 503
        r, w = await http(port, "POST", "/v1/completions", {"prompt": "x", "max_tokens": 1})
        assert b" 503 " in (await r.read()).split(b"\r\n")[0]
        await asyncio.sleep(0.35)
        assert (await get(port, "/ready"))[0] == 200
    run(t, startup=0.3)


def test_client_disconnect_aborts_and_frees_capacity():
    async def t(s, port):
        r, w = await http(port, "POST", "/v1/completions", {"prompt": "q" * 200, "max_tokens": 2000, "stream": True})
        await r.readuntil(b"\r\n\r\n")
        await asyncio.sleep(0.05)
        assert s.engine.running == 1
        w.close()
        for _ in range(100):
            if s.engine.running == 0:
                break
            await asyncio.sleep(0.02)
        assert s.engine.running == 0 and s.engine.aborted == 1 and s.engine.private_total == 0
    run(t)


def test_oversized_request_rejected_not_hung():
    async def t(s, port):
        r, w = await http(port, "POST", "/v1/completions", {"prompt": "x", "max_tokens": 10**6})
        assert b" 400 " in (await asyncio.wait_for(r.read(), 2)).split(b"\r\n")[0]
    run(t)


def test_concurrent_requests_all_complete_and_queue_visible():
    async def t(s, port):
        async def one(i):
            r, w = await http(port, "POST", "/v1/completions", {"prompt": f"p{i}" * 30, "max_tokens": 20})
            return json.loads((await r.read()).partition(b"\r\n\r\n")[2])["usage"]["completion_tokens"]
        res = await asyncio.gather(*(one(i) for i in range(60)))   # 60 > max_num_seqs=32 -> queueing
        assert res == [20] * 60
        assert s.metrics.queue.n == 60 and s.metrics.queue.sum > 0
    run(t)


def test_chunked_request_body_is_accepted():
    async def t(s, port):
        r, w = await asyncio.open_connection("127.0.0.1", port)
        body = json.dumps({"prompt": "hi there", "max_tokens": 2}).encode()
        mid = len(body) // 2
        w.write(b"POST /v1/completions HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
        for part in (body[:mid], body[mid:]):
            w.write(f"{len(part):x}\r\n".encode() + part + b"\r\n")
        w.write(b"0\r\n\r\n")
        await w.drain()
        raw = await asyncio.wait_for(r.read(), 5)
        assert json.loads(raw.partition(b"\r\n\r\n")[2])["usage"]["completion_tokens"] == 2
    run(t)


def test_admin_reset_clears_cache_and_counters_but_refuses_when_busy():
    async def t(s, port):
        for _ in range(2):
            r, w = await http(port, "POST", "/v1/completions", {"prompt": "z" * 400, "max_tokens": 2})
            await r.read()
        assert s.engine.prefix_hits > 0 and s.metrics.success == 2
        r, w = await http(port, "POST", "/admin/reset")
        assert b" 200 " in (await r.read()).split(b"\r\n")[0]
        assert s.engine.prefix_hits == 0 and s.metrics.success == 0 and not s.engine.cache
        r, w = await http(port, "POST", "/v1/completions", {"prompt": "q" * 200, "max_tokens": 2000, "stream": True})
        await r.readuntil(b"\r\n\r\n")
        await asyncio.sleep(0.05)
        r2, w2 = await http(port, "POST", "/admin/reset")
        assert b" 409 " in (await r2.read()).split(b"\r\n")[0]
        w.close()
    run(t)


def test_usage_reports_cached_tokens_and_served_by():
    async def t(s, port):
        s.served_by = "emu-0"
        bodies = []
        for _ in range(2):
            r, w = await http(port, "POST", "/v1/completions", {"prompt": "z" * 400, "max_tokens": 2})
            bodies.append(json.loads((await r.read()).partition(b"\r\n\r\n")[2]))
        u0, u1 = (b["usage"] for b in bodies)
        assert u0["prompt_tokens_details"]["cached_tokens"] == 0
        assert u1["prompt_tokens_details"]["cached_tokens"] == 96   # 100 tokens -> 6 full blocks of 16
        assert u1["emulator"]["served_by"] == "emu-0"
    run(t)


def test_reset_applies_prefill_scale_and_cache_config_info():
    async def t(s, port):
        code, text = await get(port, "/metrics")
        assert "vllm:cache_config_info" not in text
        r, w = await http(port, "POST", "/admin/reset", {"prefill_scale": 2, "cache_config_info": True})
        out = json.loads((await r.read()).partition(b"\r\n\r\n")[2])
        assert out["params"]["prefill_per_token_s"] == FAST.prefill_per_token_s * 2
        assert s.engine.p.prefill_per_token_s == FAST.prefill_per_token_s * 2
        code, text = await get(port, "/metrics")
        assert 'vllm:cache_config_info{block_size="16",num_gpu_blocks="256"' in text
        assert "emulator:prefill_tokens_total" in text
        r, w = await http(port, "POST", "/admin/reset", {})   # scale is relative to the base, not cumulative
        await r.read()
        assert s.engine.p.prefill_per_token_s == FAST.prefill_per_token_s
    run(t)


def test_shutdown_finishes_in_flight_and_refuses_new_connections():
    async def t(s, port):
        srv = s._srv
        r, w = await http(port, "POST", "/v1/completions", {"prompt": "q" * 200, "max_tokens": 40, "stream": True})
        await r.readuntil(b"\r\n\r\n")
        await asyncio.sleep(0.02)
        drain = asyncio.create_task(s.shutdown(srv, 5))
        await asyncio.sleep(0.02)
        assert not s.ready
        try:
            await asyncio.open_connection("127.0.0.1", port)
            refused = False
        except OSError:
            refused = True
        assert refused
        body = await r.read()
        assert b"[DONE]" in decode_chunks(body).encode()   # in-flight stream ran to completion
        assert await drain is True
    run(t)
