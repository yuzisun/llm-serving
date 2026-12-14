"""Open-loop streaming load generator for OpenAI-style endpoints (stdlib only).

Workload mirrors sim/workload.py: `hot_share` of requests use key 0, the rest follow Zipf(s) over the other keys.
Each key has a fixed long shared prefix; every request adds a short unique suffix. Arrivals are Poisson, so
load does not back off when the system slows down. Prints one JSON document on the last line of stdout.

    python -m bench.loadgen --url http://llm-gateway/v1/chat/completions --rate 12 --duration 120 --seed 0
"""
import argparse
import asyncio
import json
import random
import sys
import time
import zlib
from bisect import bisect_left
from itertools import accumulate
from urllib.parse import urlparse


def key_prefix(k: int, chars: int) -> str:
    head = f"[document {k}] "
    filler = zlib.crc32(f"doc{k}".encode())
    words, i, out = [], 0, len(head)
    while out < chars:
        w = f"w{(filler * (i + 7)) % 9973:04d} "
        words.append(w)
        out += len(w)
        i += 1
    return (head + "".join(words))[:chars]


def key_chars(k: int, chars: int, mix: str = "") -> int:
    """Prompt length for key k. Empty mix: every key gets `chars`. Otherwise mix = "tokens:weight,..." (e.g.
    "400:4,1600:3,3200:2,8000:1"): each key gets one size, picked by a hash of the key (fixed across runs and seeds),
    at ~4 chars per token."""
    if not mix:
        return chars
    sizes = [(int(t), float(w)) for t, w in (x.split(":") for x in mix.split(","))]
    u = (zlib.crc32(f"size{k}".encode()) % 100000) / 100000 * sum(w for _, w in sizes)
    for t, w in sizes:
        u -= w
        if u < 0:
            return 4 * t
    return 4 * sizes[-1][0]


def schedule(n_keys, hot_share, zipf_s, rate, duration, seed):
    rng = random.Random(seed)
    cum = list(accumulate(1.0 / (r ** zipf_s) for r in range(1, n_keys)))
    t, out = 0.0, []
    while True:
        t += rng.expovariate(rate)
        if t >= duration:
            return out
        key = 0 if rng.random() < hot_share else 1 + bisect_left(cum, rng.random() * cum[-1])
        out.append((t, key))


def parse_ramp(spec):
    """'0:12,180:28,480:12' -> [(0, 12.0), (180, 28.0), (480, 12.0)]: rate (req/s) from each start time on."""
    steps = sorted((float(t), float(r)) for t, r in (x.split(":") for x in spec.split(",") if x.strip()))
    if not steps or steps[0][0] != 0:
        raise ValueError("ramp must start at t=0")
    return steps


def schedule_ramp(n_keys, hot_share, zipf_s, steps, duration, seed):
    """Piecewise-constant Poisson arrivals: like schedule(), with the rate changing at each step."""
    rng = random.Random(seed)
    cum = list(accumulate(1.0 / (r ** zipf_s) for r in range(1, n_keys)))
    out = []
    for i, (t0, rate) in enumerate(steps):
        t1 = min(steps[i + 1][0] if i + 1 < len(steps) else duration, duration)
        t = t0
        while rate > 0:
            t += rng.expovariate(rate)
            if t >= t1:
                break
            key = 0 if rng.random() < hot_share else 1 + bisect_left(cum, rng.random() * cum[-1])
            out.append((t, key))
    return out


def window_stats(recs, now, window, slo_ttft=2.0, slo_tpot=0.1):
    """Requests that finished in (now - window, now]: count, goodput, TTFT p95, errors; plus requests in flight."""
    fin = [r for r in recs if r.get("t_end") is not None and now - window < r["t_end"] <= now]
    good = sum(1 for r in fin if r.get("complete") and r["ttft"] <= slo_ttft and r.get("tpot", 0.0) <= slo_tpot)
    ttfts = sorted(r["ttft"] for r in fin if r.get("ttft") is not None)
    return {"t": round(now, 1), "done": len(fin), "goodput": round(good / len(fin), 4) if fin else None,
            "ttft_p95": round(ttfts[int(0.95 * (len(ttfts) - 1))], 3) if ttfts else None,
            "errors": sum(1 for r in fin if not r.get("complete")),
            "in_flight": sum(1 for r in recs if r.get("t_end") is None)}


def record_usage(rec, line):
    """Copy the emulator's per-request attribution (cache hit tokens, prefill it decoded alongside) into rec."""
    try:
        u = json.loads(line[5:])["usage"]
    except (ValueError, KeyError, TypeError):
        return
    if not u:
        return
    rec["prompt_tokens"] = u.get("prompt_tokens")
    rec["cached_tokens"] = (u.get("prompt_tokens_details") or {}).get("cached_tokens")
    emu = u.get("emulator") or {}
    for k in ("served_by", "co_prefill_tokens", "queue_s", "recv_s", "prefill_s", "server_ttft_s"):
        if k in emu:
            rec.setdefault(k, emu[k])


async def one(host, port, path, body, rec, headers="", t_begin=None):
    try:
        await _one(host, port, path, body, rec, headers)
    finally:
        if t_begin is not None:
            rec["t_end"] = round(time.monotonic() - t_begin, 4)


async def _one(host, port, path, body, rec, headers=""):
    t0 = time.monotonic()
    rec["start"] = t0
    try:
        r, w = await asyncio.open_connection(host, port)
        w.write((f"POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n{headers}"
                 f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n").encode() + body)
        await w.drain()
        status = int((await r.readline()).split()[1])
        rec["status"] = status
        while (h := await r.readline()) not in (b"\r\n", b""):
            k, _, v = h.decode(errors="replace").partition(":")
            if k.strip().lower() == "x-served-by":
                rec["served_by"] = v.strip()
        n, last, done = 0, t0, False
        while True:
            line = await r.readline()
            if not line:
                break
            if line.startswith(b"data:"):
                if b"[DONE]" in line:
                    done = True
                    continue
                if b'"usage"' in line:   # final usage chunk: not a token
                    record_usage(rec, line)
                    continue
                n += 1
                last = time.monotonic()
                if n == 1:
                    rec["ttft"] = last - t0
        rec["tokens"], rec["e2e"], rec["complete"] = n, last - t0, done and status == 200
        if n > 1:
            rec["tpot"] = (last - t0 - rec["ttft"]) / (n - 1)
        w.close()
    except Exception as e:
        rec["error"] = type(e).__name__


async def run(a):
    u = urlparse(a.url)
    ramp = getattr(a, "ramp", "")
    sched = (schedule_ramp(a.keys, a.hot_share, a.zipf, parse_ramp(ramp), a.duration, a.seed) if ramp
             else schedule(a.keys, a.hot_share, a.zipf, a.rate, a.duration, a.seed))
    prefixes = {}
    recs, tasks = [], []
    headers = "".join(f"{h.split(':', 1)[0].strip()}: {h.split(':', 1)[1].strip()}\r\n" for h in (getattr(a, "header", None) or []))
    t_begin = time.monotonic()
    a.t0_wall = time.time()   # wall clock at t=0, to line requests up with injected faults and pod events
    progress = getattr(a, "progress", 0)

    async def report():      # live SLO monitor on stderr: one JSON line per window, finished requests only
        while True:
            await asyncio.sleep(progress)
            print("progress " + json.dumps(window_stats(recs, time.monotonic() - t_begin, progress)), file=sys.stderr, flush=True)

    reporter = asyncio.create_task(report()) if progress else None
    for i, (at, key) in enumerate(sched):
        await asyncio.sleep(max(0.0, t_begin + at - time.monotonic()))
        prefix = prefixes.setdefault(key, key_prefix(key, key_chars(key, a.prompt_chars, getattr(a, "prompt_mix", ""))))
        body = json.dumps({"model": "m", "stream": True, "max_tokens": a.max_tokens,
                           "messages": [{"role": "user", "content": f"{prefix}\nQuestion {i}: summarise."}]}).encode()
        rec = {"i": i, "key": key, "at": at}
        recs.append(rec)
        tasks.append(asyncio.create_task(one(u.hostname, u.port or 80, u.path, body, rec, headers, t_begin)))
    try:
        await asyncio.wait_for(asyncio.gather(*tasks), a.duration + a.drain)
    finally:
        if reporter:
            reporter.cancel()
    return recs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--rate", type=float, required=True, help="mean requests/s (Poisson)")
    ap.add_argument("--duration", type=float, default=120)
    ap.add_argument("--drain", type=float, default=60, help="extra seconds to let in-flight requests finish")
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--keys", type=int, default=300)
    ap.add_argument("--hot-share", type=float, default=0.25)
    ap.add_argument("--zipf", type=float, default=1.1)
    ap.add_argument("--prompt-chars", type=int, default=12800, help="~4 chars per token")
    ap.add_argument("--prompt-mix", default="", help='per-key prompt sizes "tokens:weight,..." (overrides --prompt-chars)')
    ap.add_argument("--max-tokens", type=int, default=32)
    ap.add_argument("--ramp", default="", help='rate steps "t:rate,..." from t=0, e.g. "0:12,180:28,480:12" (overrides --rate)')
    ap.add_argument("--progress", type=float, default=0, help="print a live SLO window to stderr every N seconds")
    ap.add_argument("--header", action="append", default=[], help="extra request header 'Name: value' (repeatable)")
    a = ap.parse_args()
    recs = asyncio.run(run(a))
    print(json.dumps({"args": vars(a), "t0_wall": a.t0_wall, "requests": recs}))


if __name__ == "__main__":
    main()
