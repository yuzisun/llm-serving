"""Steady-state baseline table: throughput, per-user speed, latency percentiles, queueing, occupancy, errors.

    uv run python -m bench.baseline results/bench/spec-uni/r24 results/bench/long-uni/r26 --warm 90
    uv run python -m bench.baseline results/bench/kv-ab/* results/bench/kv-rep/* --warm 30

Per run, only requests that arrive at t >= warm are scored (bench/PREREGISTERED.md uses 30 s; long runs use 90 s).
Cells are means over the runs (repeats x lanes) of each (rate, arm). Definitions:
    out tok/s        output tokens of requests completing inside the scored window / window length
    tok/s/worker     out tok/s / worker pods (the emulated stand-in for tokens/s/GPU)
    tok/s/user       median over requests of 1 / TPOT (decode speed one user sees)
    in flight        Little's law: arrival rate x mean end-to-end time
    occupancy        in flight / (workers x max_num_seqs): share of decode slots in use, including queued requests
    queue            time from arrival at the worker to first scheduling (emulator's queue_s)
    hit              cached prompt tokens / prompt tokens
"""
import argparse
import glob
import pathlib
import statistics
from collections import defaultdict

from .analyze import is_good, pct, read


def run_metrics(doc, warm):
    reqs = doc["loadgen"]["requests"]
    win = [r for r in reqs if r["at"] >= warm]
    span = doc["duration"] - warm
    done = [r for r in win if r.get("complete")]
    pods = len(doc["pods"]) or 1
    seqs = next(iter(doc["emu_params"].values()), {}).get("max_num_seqs", 32)
    srt = lambda k: sorted(r[k] for r in done if r.get(k) is not None)
    ttft, tpot, queue, e2e = srt("ttft"), srt("tpot"), srt("queue_s"), srt("e2e")
    # achieved throughput: requests that finish inside the window (arrival offset + end-to-end time), so an
    # overloaded router that is still draining its backlog at the end does not get credit for it
    fin = [r for r in reqs if r.get("complete") and warm <= r["at"] + r["e2e"] < doc["duration"]]
    out_tok = sum(r.get("tokens", 0) for r in fin)
    inflight = len(win) / span * (statistics.mean(e2e) if e2e else 0.0)
    ptok = sum(r.get("prompt_tokens") or 0 for r in done)
    return {
        "out_tps": out_tok / span,
        "tps_worker": out_tok / span / pods,
        "tps_user": statistics.median(1 / t for t in tpot if t > 0) if tpot else None,
        "inflight": inflight,
        "occupancy": inflight / (pods * seqs),
        **{f"ttft_{k}": pct(ttft, p) for k, p in (("p50", .5), ("p95", .95), ("p99", .99))},
        **{f"tpot_{k}": pct(tpot, p) for k, p in (("p50", .5), ("p95", .95), ("p99", .99))},
        **{f"queue_{k}": pct(queue, p) for k, p in (("p50", .5), ("p95", .95))},
        "hit": sum(r.get("cached_tokens") or 0 for r in done) / ptok if ptok else None,
        "err": sum(1 for r in win if "error" in r or r.get("status") != 200 or not r.get("complete")) / len(win),
        "goodput": sum(is_good(r) for r in win) / len(win),
    }


def table(paths, warm):
    cells = defaultdict(list)
    for p in paths:
        for f in sorted(glob.glob(str(pathlib.Path(p) / "*.json")) + glob.glob(str(pathlib.Path(p) / "*.json.gz"))):
            doc = read(f)
            cells[(doc["rate"], doc["arm"])].append(run_metrics(doc, warm))
    out = []
    for (rate, arm), runs in sorted(cells.items()):
        avg = {k: statistics.mean(r[k] for r in runs if r[k] is not None) for k in runs[0]}
        out.append({"rate": rate, "arm": arm, "runs": len(runs), **avg})
    return out


def markdown(rows):
    ms = lambda v: f"{v * 1000:.0f}"
    s = lambda v: f"{v:.2f}"
    head = ("| req/s | router | runs | goodput | out tok/s | tok/s/worker | tok/s/user | in flight | occupancy "
            "| TTFT p50/p95/p99 (s) | TPOT p50/p95/p99 (ms) | queue p50/p95 (s) | hit | errors |")
    lines = [head, "|" + "---|" * (head.count("|") - 1)]
    for r in rows:
        lines.append(
            f"| {r['rate']:g} | {r['arm']} | {r['runs']} | {r['goodput']:.1%} | {r['out_tps']:.0f} | {r['tps_worker']:.0f} "
            f"| {r['tps_user']:.1f} | {r['inflight']:.0f} | {r['occupancy']:.0%} "
            f"| {s(r['ttft_p50'])} / {s(r['ttft_p95'])} / {s(r['ttft_p99'])} "
            f"| {ms(r['tpot_p50'])} / {ms(r['tpot_p95'])} / {ms(r['tpot_p99'])} "
            f"| {s(r['queue_p50'])} / {s(r['queue_p95'])} | {r['hit']:.0%} | {r['err']:.2%} |")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dirs", nargs="+")
    ap.add_argument("--warm", type=float, default=30.0, help="score requests arriving at t >= warm seconds")
    a = ap.parse_args()
    print(markdown(table(a.dirs, a.warm)))


if __name__ == "__main__":
    main()
