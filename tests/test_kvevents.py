import asyncio
import json
import socket
import struct

import msgpack
import zmq
import zmq.asyncio

from emulator.kvevents import NO_ZERO, Publisher, encode_events
from emulator.model import Engine, Params, block_hashes, tokenize
from emulator.server import serve
from tests.test_emulator_server import FAST, decode_chunks, http


def test_encode_groups_chains_and_remaps_zero_hash():
    raw = [("stored", 5, None, [1] * 4), ("stored", 0, 5, [2] * 4), ("stored", 9, 7, [3] * 4),
           ("removed", 5), ("removed", 0), ("cleared",)]
    ev = encode_events(raw, 4)
    assert ev[0] == ["BlockStored", [5, NO_ZERO], None, [1] * 4 + [2] * 4, 4, None, "GPU", None]
    assert ev[1] == ["BlockStored", [9], 7, [3] * 4, 4, None, "GPU", None]       # different parent: new event
    assert ev[2] == ["BlockRemoved", [5, NO_ZERO], "GPU"]
    assert ev[3] == ["AllBlocksCleared"]
    for e in ev:
        if e[0] == "BlockStored":
            assert len(e[3]) == e[4] * len(e[1])


def drain(e, now=0.0):
    t = now
    while e.has_work:
        dt, _ = e.step(t)
        t += dt or 0.001
    return t


def test_engine_records_stored_in_chain_order_and_evictions():
    p = Params(block_size=4, kv_blocks=12, step_base_s=0.001, step_per_seq_s=0.0, prefill_per_token_s=0.0)
    e = Engine(p)
    e.kv_events = []
    a = list(range(16))
    e.add("a", a, 1, 0.0)
    t = drain(e)
    hs = block_hashes(a, 4)
    stored = [x for x in e.kv_events if x[0] == "stored"]
    assert [x[1] for x in stored] == hs
    assert [x[2] for x in stored] == [None] + hs[:-1]
    assert all(x[3] == a[i * 4:(i + 1) * 4] for i, x in enumerate(stored))
    e.kv_events.clear()
    e.add("b", list(range(100, 132)), 1, t)       # needs 9 blocks: evicts a's unreferenced blocks
    drain(e, t)
    assert {x[1] for x in e.kv_events if x[0] == "removed"} <= set(hs)
    assert any(x[0] == "removed" for x in e.kv_events)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_server_publishes_vllm_events_and_render_matches_served_tokens():
    async def main():
        port = free_port()
        kv = Publisher(port, "emu-x-0", "m", FAST.block_size)
        ctx = zmq.asyncio.Context()
        sub = ctx.socket(zmq.SUB)
        sub.connect(f"tcp://127.0.0.1:{port}")
        sub.setsockopt(zmq.SUBSCRIBE, b"kv@")
        await asyncio.sleep(0.3)                  # ZMQ slow joiner
        s, srv, drv = await serve(FAST, 0.0, port=0, kv=kv)
        hport = srv.sockets[0].getsockname()[1]
        try:
            prompt = "You are a careful assistant. " * 30
            body = {"model": "m", "messages": [{"role": "user", "content": prompt}], "max_tokens": 3, "stream": True}
            r, w = await http(hport, "POST", "/v1/chat/completions/render", body)
            raw = await r.read()
            w.close()
            toks = json.loads(raw.partition(b"\r\n\r\n")[2])["token_ids"]
            assert toks == tokenize(prompt)
            r, w = await http(hport, "POST", "/v1/completions/render", {"model": "m", "prompt": prompt})
            raw = await r.read()
            w.close()
            assert json.loads(raw.partition(b"\r\n\r\n")[2]) == [{"token_ids": toks}]
            for _ in range(2):
                r, w = await http(hport, "POST", "/v1/chat/completions", body)
                out = decode_chunks((await r.read()).partition(b"\r\n\r\n")[2])
                w.close()
                usage = [json.loads(l[5:]) for l in out.split("\n\n") if l.startswith("data: {") and '"usage"' in l]
                assert usage[0]["usage"]["prompt_tokens"] == len(toks)
            frames = await asyncio.wait_for(sub.recv_multipart(), 2)
            assert len(frames) == 3 and frames[0] == b"kv@emu-x-0@m"
            assert struct.unpack(">Q", frames[1])[0] == 0
            ts, events, dp = msgpack.unpackb(frames[2])
            assert isinstance(ts, float) and dp is None
            stored = [e for e in events if e[0] == "BlockStored"]
            got = [t for e in stored for t in e[3]]
            n = len(toks) // FAST.block_size * FAST.block_size
            assert got == toks[:n]                 # the prompt's full blocks, in order
            assert stored[0][2] is None
            # second identical request is a cache hit: no new BlockStored for its prefix
            more = []
            try:
                while True:
                    more.append(await asyncio.wait_for(sub.recv_multipart(), 0.3))
            except asyncio.TimeoutError:
                pass
            assert not any(e[0] == "BlockStored" for f in more for e in msgpack.unpackb(f[2])[1])
            r, w = await http(hport, "POST", "/admin/reset", {})
            await r.read()
            w.close()
            frames = await asyncio.wait_for(sub.recv_multipart(), 2)
            assert msgpack.unpackb(frames[2])[1] == [["AllBlocksCleared"]]
            assert struct.unpack(">Q", frames[1])[0] == 1 + len(more)
        finally:
            drv.cancel()
            srv.close()
            sub.close(linger=0)
            kv.close()
    asyncio.run(main())


def test_reset_can_delay_and_drop_events():
    async def main():
        port = free_port()
        kv = Publisher(port, "emu-x-0", "m", FAST.block_size)
        ctx = zmq.asyncio.Context()
        sub = ctx.socket(zmq.SUB)
        sub.connect(f"tcp://127.0.0.1:{port}")
        sub.setsockopt(zmq.SUBSCRIBE, b"kv@")
        await asyncio.sleep(0.3)
        s, srv, drv = await serve(FAST, 0.0, port=0, kv=kv)
        hport = srv.sockets[0].getsockname()[1]

        async def call(path, body):
            r, w = await http(hport, "POST", path, body)
            raw = await r.read()
            w.close()
            return raw.partition(b"\r\n\r\n")[2]

        async def request(prompt):
            await call("/v1/completions", {"model": "m", "prompt": prompt, "max_tokens": 2})

        try:
            out = json.loads(await call("/admin/reset", {"kv_delay_s": 0.5}))
            assert out["kv_delay_s"] == 0.5
            await asyncio.wait_for(sub.recv_multipart(), 1)            # AllBlocksCleared, sent at once
            loop = asyncio.get_running_loop()
            t0 = loop.time()
            await request("delayed prompt " * 40)
            await asyncio.wait_for(sub.recv_multipart(), 2)
            assert loop.time() - t0 >= 0.45
            await call("/admin/reset", {"kv_drop": 1.0})
            f = await asyncio.wait_for(sub.recv_multipart(), 1)        # cleared
            seq_after_reset = struct.unpack(">Q", f[1])[0]
            await request("dropped prompt " * 40)
            try:
                await asyncio.wait_for(sub.recv_multipart(), 0.5)
                raise AssertionError("dropped batch was delivered")
            except asyncio.TimeoutError:
                pass
            assert kv.seq > seq_after_reset + 1                         # sequence advanced: subscriber sees a gap
        finally:
            drv.cancel()
            srv.close()
            sub.close(linger=0)
            kv.close()
    asyncio.run(main())
