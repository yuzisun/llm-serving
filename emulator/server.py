"""vLLM emulator: OpenAI-compatible streaming API + /metrics, driven by emulator.model.Engine.

    uv run python -m emulator.server --port 8000 [--calibration emulator/calibration.json]

Stdlib only (asyncio streams, HTTP/1.1, chunked SSE). OTel spans are not implemented yet.
With --kv-events-port, publishes vLLM-format KV-cache events over ZMQ (emulator/kvevents.py; needs pyzmq + msgpack) and
serves /v1/completions/render and /v1/chat/completions/render (token ids, for llm-d's token-producer).
"""
import argparse
import asyncio
import dataclasses
import json
import os
import pathlib
import random
import signal
import socket
import time
import traceback
import uuid

from .metrics import Metrics
from .model import Engine, Params, tokenize

MODEL = "emulated-qwen3-8b"
CAL = pathlib.Path(__file__).with_name("calibration.json")


def load_params(path):
    cal = json.loads(pathlib.Path(path).read_text())
    keys = Params.__dataclass_fields__.keys()
    return Params(**{k: v for k, v in cal.items() if k in keys}), cal.get("startup_s", [0])


def prompt_text(req, chat):
    """The text the emulator tokenizes for a request (chat: message contents concatenated, no template)."""
    if chat:
        return "".join(m.get("content", "") if isinstance(m.get("content", ""), str) else
                       "".join(c.get("text", "") for c in m["content"] if isinstance(c, dict))
                       for m in req.get("messages", []))
    return str(req.get("prompt", ""))


def override(base, req):
    """Params for a reset: any Params field replaces the base value; prefill_scale multiplies the base prefill cost."""
    fields = {k: v for k, v in req.items() if k in Params.__dataclass_fields__}
    if "prefill_scale" in req:
        fields["prefill_per_token_s"] = base.prefill_per_token_s * float(req["prefill_scale"])
    return dataclasses.replace(base, **fields)


class Server:
    def __init__(self, params, startup_s=0.0, cache_config_info=False, kv=None):
        self.base = self.params = params
        self.cache_config_info = cache_config_info
        self.kv = kv                                   # kvevents.Publisher or None
        self.kv_delay_s, self.kv_drop = 0.0, 0.0       # fault injection for event lag / loss (set at reset)
        self.kv_rng = random.Random(0)
        self.engine, self.metrics = self.new_engine(params), Metrics(MODEL, cache_config_info)
        self.t0, self.startup_s = time.monotonic(), startup_s
        self.wake, self.streams = asyncio.Event(), {}   # seq id -> asyncio.Queue
        self.served_by = os.environ.get("POD_NAME") or socket.gethostname()
        self.draining = False

    def new_engine(self, params):
        e = Engine(params)
        if self.kv:
            e.kv_events = []
        return e

    def flush_kv(self):
        if not (self.kv and self.engine.kv_events):
            return
        raw = list(self.engine.kv_events)
        self.engine.kv_events.clear()
        if self.kv_drop and self.kv_rng.random() < self.kv_drop:
            self.kv.skip()                 # lost batch: the subscriber sees a sequence gap
        elif self.kv_delay_s > 0:
            asyncio.get_running_loop().call_later(self.kv_delay_s, self.kv.publish, raw)
        else:
            self.kv.publish(raw)

    async def shutdown(self, srv, timeout):
        """SIGTERM, like vLLM's uvicorn: stop accepting connections, let in-flight requests finish (up to `timeout`)."""
        self.draining = True
        srv.close()
        deadline = self.now() + timeout
        while (self.streams or self.engine.has_work) and self.now() < deadline:
            await asyncio.sleep(0.05)
        return not (self.streams or self.engine.has_work)

    def now(self):
        return time.monotonic()

    @property
    def ready(self):
        return not self.draining and self.now() - self.t0 >= self.startup_s

    async def drive(self):
        while True:
            if not self.engine.has_work:
                self.wake.clear()
                await self.wake.wait()
                continue
            dt, events = self.engine.step(self.now())
            if dt == 0.0:
                self.wake.clear()
                try:
                    await asyncio.wait_for(self.wake.wait(), 0.05)
                except asyncio.TimeoutError:
                    pass
                continue
            await asyncio.sleep(dt)
            self.flush_kv()          # blocks stored/evicted in this step are visible once it ends
            for ev in events:
                if ev.done:
                    self.metrics.on_finish(ev.seq)
                q = self.streams.get(ev.seq.id)
                if q:
                    q.put_nowait(ev)

    # ---- HTTP -----------------------------------------------------------------------
    async def handle(self, reader, writer):
        try:
            line = await reader.readline()
            if not line:
                return
            t0 = self.now()                   # request line received: start of the worker's share of TTFT
            method, path, _ = line.decode().split(" ", 2)
            headers = {}
            while (h := await reader.readline()) not in (b"\r\n", b"\n", b""):
                k, _, v = h.decode().partition(":")
                headers[k.strip().lower()] = v.strip()
            body = await self.read_body(reader, headers)
            path = path.split("?")[0]
            if method == "GET" and path == "/health":
                await self.reply(writer, 200, "ok\n")
            elif method == "GET" and path == "/ready":
                await self.reply(writer, 200 if self.ready else 503, "ready\n" if self.ready else "starting\n")
            elif method == "GET" and path == "/metrics":
                await self.reply(writer, 200, self.metrics.render(self.engine), "text/plain; version=0.0.4")
            elif method == "POST" and path == "/admin/crash":   # E2: abrupt process death (container restarts)
                await self.reply(writer, 200, '{"crash":true}', "application/json")
                asyncio.get_running_loop().call_later(0.05, os._exit, 1)
            elif method == "POST" and path == "/admin/reset":
                if self.engine.has_work:
                    await self.reply(writer, 409, '{"error":"requests in flight"}', "application/json")
                else:   # fresh cache and counters, e.g. between benchmark arms; optional JSON overrides
                    req = json.loads(body or b"{}")
                    self.params = override(self.base, req)
                    self.cache_config_info = bool(req.get("cache_config_info", self.cache_config_info))
                    self.kv_delay_s = float(req.get("kv_delay_s", 0.0))
                    self.kv_drop = float(req.get("kv_drop", 0.0))
                    self.engine, self.metrics = self.new_engine(self.params), Metrics(MODEL, self.cache_config_info)
                    if self.kv:
                        self.kv.publish([("cleared",)])
                    out = {"reset": True, "params": dataclasses.asdict(self.params),
                           "cache_config_info": self.cache_config_info,
                           "kv_delay_s": self.kv_delay_s, "kv_drop": self.kv_drop}
                    await self.reply(writer, 200, json.dumps(out), "application/json")
            elif method == "POST" and path in ("/v1/chat/completions/render", "/v1/completions/render"):
                chat = path.startswith("/v1/chat")
                toks = tokenize(prompt_text(json.loads(body or b"{}"), chat))
                out = {"token_ids": toks} if chat else [{"token_ids": toks}]
                await self.reply(writer, 200, json.dumps(out), "application/json")
            elif method == "POST" and path in ("/v1/chat/completions", "/v1/completions"):
                if not self.ready:
                    await self.reply(writer, 503, '{"error":"starting"}', "application/json")
                else:
                    await self.completion(reader, writer, path, json.loads(body or b"{}"), t0)
            else:
                await self.reply(writer, 404, "not found\n")
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception:
            traceback.print_exc()   # never swallow a handler bug silently
            try:
                await self.reply(writer, 500, '{"error":"internal"}', "application/json")
            except ConnectionError:
                pass
        finally:
            writer.close()

    async def read_body(self, reader, headers):
        """Content-Length or chunked request body (Envoy sends chunked when the EPP rewrites it)."""
        if "chunked" in headers.get("transfer-encoding", "").lower():
            body = b""
            while True:
                size = int((await reader.readline()).split(b";")[0].strip() or b"0", 16)
                if size == 0:
                    while (await reader.readline()) not in (b"\r\n", b"\n", b""):
                        pass       # trailers
                    return body
                body += await reader.readexactly(size)
                await reader.readexactly(2)
        return await reader.readexactly(int(headers.get("content-length", 0)))

    async def reply(self, w, code, text, ctype="text/plain"):
        data = text.encode()
        w.write(f"HTTP/1.1 {code} X\r\nContent-Type: {ctype}\r\nContent-Length: {len(data)}\r\n"
                f"x-served-by: {self.served_by}\r\nConnection: close\r\n\r\n".encode() + data)
        await w.drain()

    async def completion(self, reader, writer, path, req, t0=None):
        chat = path.endswith("chat/completions")
        text = prompt_text(req, chat)
        max_tokens = int(req.get("max_tokens") or req.get("max_completion_tokens") or 16)
        tokens = tokenize(text)
        bs = self.params.block_size
        if -(-(len(tokens) + max_tokens) // bs) > self.params.kv_blocks:
            return await self.reply(writer, 400, '{"error":"request exceeds KV capacity"}', "application/json")
        sid = "cmpl-" + uuid.uuid4().hex[:12]
        q = self.streams[sid] = asyncio.Queue()
        seq = self.engine.add(sid, tokens, max_tokens, self.now())
        seq.t_recv = self.now() if t0 is None else t0
        seq.t_first_write = None
        self.wake.set()
        gone = asyncio.create_task(reader.read(1))   # EOF => client disconnected
        stream = bool(req.get("stream"))
        try:
            if stream:
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n"
                             b"x-served-by: " + self.served_by.encode() + b"\r\nConnection: close\r\n\r\n")
            n = 0
            while n < max_tokens:
                get = asyncio.ensure_future(q.get())
                await asyncio.wait({get, gone}, return_when=asyncio.FIRST_COMPLETED)
                if gone.done() and not get.done():
                    get.cancel()
                    raise ConnectionError("client disconnected")
                ev = get.result()
                n = ev.token_index
                if stream:
                    await self.chunk(writer, self.sse(sid, chat, " tok", ev.done))
                    if seq.t_first_write is None:
                        seq.t_first_write = self.now()
            if stream:   # usage chunk (OpenAI include_usage shape) carries the cache and stall attribution
                obj = {"id": sid, "object": "chat.completion.chunk" if chat else "text_completion", "model": MODEL,
                       "choices": [], "usage": self.usage(seq, n)}
                await self.chunk(writer, f"data: {json.dumps(obj)}\n\n")
                await self.chunk(writer, "data: [DONE]\n\n")
                writer.write(b"0\r\n\r\n")
                await writer.drain()
            else:
                body = json.dumps(self.full(sid, chat, n, seq))
                await self.reply(writer, 200, body, "application/json")
        except ConnectionError:
            pass
        finally:
            gone.cancel()
            if seq.finished is None:
                self.engine.abort(seq)
            self.streams.pop(sid, None)
            self.wake.set()

    async def chunk(self, w, s):
        b = s.encode()
        w.write(f"{len(b):x}\r\n".encode() + b + b"\r\n")
        await w.drain()

    def sse(self, sid, chat, tok, done):
        delta = {"delta": {"content": tok}} if chat else {"text": tok}
        obj = {"id": sid, "object": "chat.completion.chunk" if chat else "text_completion", "model": MODEL,
               "choices": [{"index": 0, **delta, "finish_reason": "length" if done else None}]}
        return f"data: {json.dumps(obj)}\n\n"

    def usage(self, seq, n):
        pt = len(seq.tokens)
        return {"prompt_tokens": pt, "completion_tokens": n, "total_tokens": pt + n,
                "prompt_tokens_details": {"cached_tokens": seq.cached_tokens},
                "emulator": {"served_by": self.served_by, "co_prefill_tokens": seq.co_prefill_tokens,
                             "queue_s": round(seq.scheduled - seq.arrived, 4), **self.timings(seq)}}

    @staticmethod
    def timings(seq):
        """The worker's share of TTFT: request line -> engine (read body, parse, tokenize), engine queue, prefill
        (scheduled -> first token), and first-token write. server_ttft_s is the sum, measured directly."""
        t = {}
        if getattr(seq, "t_recv", None) is not None:
            t["recv_s"] = round(seq.arrived - seq.t_recv, 5)
        if seq.scheduled is not None and seq.first_token is not None:
            t["prefill_s"] = round(seq.first_token - seq.scheduled, 5)
        if getattr(seq, "t_first_write", None) is not None and getattr(seq, "t_recv", None) is not None:
            t["server_ttft_s"] = round(seq.t_first_write - seq.t_recv, 5)
        return t

    def full(self, sid, chat, n, seq):
        c = {"index": 0, "finish_reason": "length"}
        c.update({"message": {"role": "assistant", "content": " tok" * n}} if chat else {"text": " tok" * n})
        return {"id": sid, "object": "chat.completion" if chat else "text_completion", "model": MODEL, "choices": [c],
                "usage": self.usage(seq, n)}


async def serve(params, startup_s, host="127.0.0.1", port=8000, cache_config_info=False, kv=None):
    s = Server(params, startup_s, cache_config_info, kv)
    driver = asyncio.create_task(s.drive())
    srv = await asyncio.start_server(s.handle, host, port)
    return s, srv, driver


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--calibration", default=str(CAL))
    ap.add_argument("--startup-s", type=float, help="override; default samples calibration startup_s")
    ap.add_argument("--seed", type=int)
    ap.add_argument("--prefill-scale", type=float, default=float(os.environ.get("EMU_PREFILL_SCALE", 1.0)),
                    help="multiply calibrated prefill cost per token (sensitivity runs)")
    ap.add_argument("--drain-timeout", type=float, default=float(os.environ.get("EMU_DRAIN_TIMEOUT", 45)),
                    help="on SIGTERM, seconds to let in-flight requests finish (keep below terminationGracePeriodSeconds)")
    ap.add_argument("--cache-config-info", action="store_true", default=os.environ.get("EMU_CACHE_CONFIG_INFO") == "1",
                    help="expose vllm:cache_config_info (changes llm-d prefix-index auto-tuning)")
    ap.add_argument("--kv-events-port", type=int, default=int(os.environ.get("EMU_KV_EVENTS_PORT", 0)),
                    help="publish vLLM KV-cache events on this ZMQ PUB port (0 = off; vLLM/llm-d default 5557)")
    ap.add_argument("--kv-events-model", default=os.environ.get("EMU_KV_EVENTS_MODEL", "m"),
                    help="model name in the event topic; must equal the requests' `model` (block keys are seeded with it)")
    a = ap.parse_args()
    params, startups = load_params(a.calibration)
    params = override(params, {"prefill_scale": a.prefill_scale})
    startup = a.startup_s if a.startup_s is not None else random.Random(a.seed).choice(startups)

    async def run():
        kv = None
        if a.kv_events_port:
            from .kvevents import Publisher
            pod = os.environ.get("POD_NAME") or socket.gethostname()
            kv = Publisher(a.kv_events_port, pod, a.kv_events_model, params.block_size)
            print(f"KV events on tcp://*:{a.kv_events_port} topic {kv.topic.decode()}", flush=True)
        s, srv, _ = await serve(params, startup, a.host, a.port, a.cache_config_info, kv)
        print(f"emulator on {a.host}:{a.port}, ready in {startup}s", flush=True)
        term = asyncio.Event()
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, term.set)   # PID 1 ignores SIGTERM otherwise
        await term.wait()
        print(f"SIGTERM: draining {len(s.streams)} in-flight", flush=True)
        clean = await s.shutdown(srv, a.drain_timeout)
        print(f"drained={clean}, exiting", flush=True)
    asyncio.run(run())


if __name__ == "__main__":
    main()
