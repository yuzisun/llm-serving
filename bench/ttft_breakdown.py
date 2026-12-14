"""Where TTFT goes: split each request's time to first token across the serving path.

    uv run python -m bench.ttft_breakdown results/bench/profile/* --warm 90

Per request (from the load generator's record, which carries the worker's own timings):
    outside worker = client TTFT - worker TTFT          Envoy + EPP (ext_proc) + network, request path and first byte
    worker TTFT    = recv + queue + prefill + write      measured inside the emulator from its request line
        recv       request line -> engine: read body, parse JSON, tokenize
        queue      engine queue until first scheduled
        prefill    scheduled -> first token (chunked prefill, batched with other requests' decode)
Per run (EPP Prometheus histograms, after - before, summed over both EPP replicas):
    EPP request processing   ext_proc receipt -> request body handled, including scheduling (mean, p50, p95)
    tokenizer render         the token producer's HTTP call to a worker's /render endpoint
    plugins                  mean time per call, per plugin
    KV-event lag             event creation on the worker -> applied to the EPP's index
Cells are means over runs of per-run means / percentiles.
"""
import argparse
import glob
import pathlib
import re
import statistics
from collections import defaultdict

from .analyze import pct, read

LABELS = re.compile(r'(\w+)="([^"]*)"')


def hist_delta(doc, metric, match=None):
    """Bucket counts (le -> count), sum and count of one histogram's increase, summed over EPP pods.
    match: optional {label: value} the series must carry."""
    buckets, total, count = defaultdict(float), 0.0, 0.0
    for pod, after in doc.get("epp_after", {}).items():
        before = doc.get("epp_before", {}).get(pod, {})
        for key, v in after.items():
            if not key.startswith(metric):
                continue
            labels = dict(LABELS.findall(key))
            if match and any(labels.get(k) != val for k, val in match.items()):
                continue
            d = v - before.get(key, 0.0)
            name = key.split("{", 1)[0]
            if name == metric + "_bucket":
                buckets[float(labels["le"])] += d
            elif name == metric + "_sum":
                total += d
            elif name == metric + "_count":
                count += d
    return dict(buckets), total, count


def hist_quantile(buckets, q):
    """Upper bound of the bucket holding quantile q (Prometheus-style, no interpolation)."""
    if not buckets:
        return None
    les = sorted(buckets)
    n = buckets[les[-1]]
    if n <= 0:
        return None
    for le in les:
        if buckets[le] >= q * n:
            return le
    return les[-1]


def plugin_series(doc):
    """(extension_point, plugin_type) pairs seen in the plugin-duration histogram."""
    out = set()
    for after in doc.get("epp_after", {}).values():
        for key in after:
            if key.startswith("llm_d_epp_plugin_duration_seconds_count"):
                lb = dict(LABELS.findall(key))
                out.add((lb.get("extension_point", "?"), lb.get("plugin_type", "?")))
    return sorted(out)


def run_breakdown(doc, warm):
    reqs = [r for r in doc["loadgen"]["requests"] if r["at"] >= warm and r.get("complete")
            and r.get("server_ttft_s") is not None]
    col = lambda f: sorted(v for v in (f(r) for r in reqs) if v is not None)
    series = {
        "ttft": col(lambda r: r["ttft"]),
        "outside": col(lambda r: r["ttft"] - r["server_ttft_s"]),
        "worker": col(lambda r: r["server_ttft_s"]),
        "recv": col(lambda r: r.get("recv_s")),
        "queue": col(lambda r: r.get("queue_s")),
        "prefill": col(lambda r: r.get("prefill_s")),
    }
    out = {"n": len(reqs)}
    for k, v in series.items():
        out[f"{k}_mean"] = statistics.mean(v) if v else None
        out[f"{k}_p50"] = pct(v, .5)
        out[f"{k}_p95"] = pct(v, .95)
    b, s, c = hist_delta(doc, "llm_d_epp_request_processing_duration_seconds")
    out.update(epp_mean=s / c if c else None, epp_p50=hist_quantile(b, .5), epp_p95=hist_quantile(b, .95))
    b, s, c = hist_delta(doc, "llm_d_epp_token_producer_render_duration_seconds")
    out.update(render_mean=s / c if c else None, render_p95=hist_quantile(b, .95), render_calls=c)
    b, s, c = hist_delta(doc, "llm_d_epp_kv_cache_events_processing_lag_seconds")
    out.update(kvlag_mean=s / c if c else None, kvlag_p95=hist_quantile(b, .95))
    for ep, ptype in plugin_series(doc):
        _, s, c = hist_delta(doc, "llm_d_epp_plugin_duration_seconds", {"extension_point": ep, "plugin_type": ptype})
        if c:
            out[f"plugin:{ep}/{ptype}"] = s / c
    return out


def table(paths, warm):
    cells = defaultdict(list)
    for p in paths:
        for f in sorted(glob.glob(str(pathlib.Path(p) / "*.json")) + glob.glob(str(pathlib.Path(p) / "*.json.gz"))):
            doc = read(f)
            cells[(doc["rate"], doc["arm"])].append(run_breakdown(doc, warm))
    rows = []
    for (rate, arm), runs in sorted(cells.items()):
        keys = sorted({k for r in runs for k in r})
        avg = {}
        for k in keys:
            vals = [r[k] for r in runs if r.get(k) is not None]
            avg[k] = statistics.mean(vals) if vals else None
        rows.append({"rate": rate, "arm": arm, "runs": len(runs), **avg})
    return rows


def ms(v):
    return "–" if v is None else f"{v * 1000:.1f}"


def markdown(rows):
    head = ("| req/s | router | runs | TTFT mean / p50 | outside worker mean / p50 | EPP processing mean / p95 "
            "| tokenizer render mean | worker recv | queue mean | prefill mean | KV-event lag mean |")
    lines = [head, "|" + "---|" * (head.count("|") - 1)]
    for r in rows:
        lines.append(
            f"| {r['rate']:g} | {r['arm']} | {r['runs']} | {ms(r.get('ttft_mean'))} / {ms(r.get('ttft_p50'))} "
            f"| {ms(r.get('outside_mean'))} / {ms(r.get('outside_p50'))} | {ms(r.get('epp_mean'))} / {ms(r.get('epp_p95'))} "
            f"| {ms(r.get('render_mean'))} | {ms(r.get('recv_mean'))} | {ms(r.get('queue_mean'))} "
            f"| {ms(r.get('prefill_mean'))} | {ms(r.get('kvlag_mean'))} |")
    plugins = sorted({k for r in rows for k in r if k.startswith("plugin:")})
    if plugins:
        lines += ["", "Mean time per plugin call (ms):", "",
                  "| req/s | router | " + " | ".join(p[7:] for p in plugins) + " |",
                  "|" + "---|" * (len(plugins) + 2)]
        for r in rows:
            lines.append(f"| {r['rate']:g} | {r['arm']} | " + " | ".join(ms(r.get(p)) for p in plugins) + " |")
    return "\n".join(lines) + "\n\nAll times in ms."


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dirs", nargs="+")
    ap.add_argument("--warm", type=float, default=30.0)
    a = ap.parse_args()
    print(markdown(table(a.dirs, a.warm)))


if __name__ == "__main__":
    main()
