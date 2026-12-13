"""Turn one benchmark run (results/bench/*/ARM-rN.json) into the numbers reported in the page.

Definitions are fixed in bench/PREREGISTERED.md: window t >= 30 s; a request is *good* if HTTP 200, the stream
finished with [DONE], TTFT <= 2.0 s and mean TPOT <= 100 ms."""
import glob
import gzip
import json
import pathlib
from collections import defaultdict
from functools import lru_cache

from router.ring import VirtualNodeRouter

from .loadgen import key_prefix

WARM, SLO_TTFT, SLO_TPOT, WINDOW = 30.0, 2.0, 0.100, 10.0


def pct(sorted_vals, p):
    if not sorted_vals:
        return None
    return sorted_vals[min(len(sorted_vals) - 1, int(p * len(sorted_vals)))]


def is_good(r):
    return bool(r.get("complete")) and r["ttft"] <= SLO_TTFT and r.get("tpot", 0.0) <= SLO_TPOT


def epp_delta(doc, name):
    """Sum of a router_* counter's increase across EPP pods; None if the arm has no such plugin metric."""
    tot, seen = 0.0, False
    for pod, after in doc["epp_after"].items():
        if name in after:
            seen = True
            tot += after[name] - doc["epp_before"].get(pod, {}).get(name, 0.0)
    return tot if seen else None


def epp_split(doc):
    """Requests handled per EPP replica, sorted high to low; None if the run recorded no per-replica counter."""
    for name in ("llm_d_epp_fairness_id_resolved_total", "router_acquire_total"):
        per = [after[name] - doc["epp_before"].get(pod, {}).get(name, 0.0)
               for pod, after in doc["epp_after"].items() if name in after]
        if per and sum(per) > 0:
            return sorted((int(x) for x in per), reverse=True)
    return None


def router_key(content, key_bytes=512, salt=""):
    """The bounded-load-ch plugin's key for a one-message chat request (epp-plugin/blch/plugin.go keyOf)."""
    return salt + "\x00" + ("user:" + content + "\n")[:key_bytes]


@lru_cache(maxsize=None)
def ring_for(pods, vnodes=100):
    """Python reference ring over the EPP's endpoint ids. llm-d-router v1.1.0 names endpoints "<ns>/<pod>-rank-<i>"
    (datastore.createEndpointNamespacedName); hash parity with Go is pinned by test vectors. Checked on the cluster:
    the unbounded ring's placements matched this recomputation for 100% of requests."""
    r = VirtualNodeRouter(vnodes=vnodes)
    for p in pods:
        r.add_node(f"default/{p}-rank-0")
    return r


def home_pod(ring, key):
    return ring.route(key).split("/", 1)[1].removesuffix("-rank-0")


def attribution(doc, win):
    """Per-request ground truth from the emulator (served_by, cached_tokens, co_prefill_tokens), compared with the
    key's home on the ring. None for runs recorded before the instrumentation."""
    rs = [r for r in win if r.get("complete") and r.get("served_by") and r.get("prompt_tokens")]
    if not rs:
        return None
    ring = ring_for(tuple(sorted(doc["pods"])))
    chars = doc["loadgen"].get("args", {}).get("prompt_chars", 12800)
    homes = {}
    for r in rs:
        if r["key"] not in homes:
            homes[r["key"]] = home_pod(ring, router_key(key_prefix(r["key"], chars)))
    hit = lambda r: r["cached_tokens"] >= 0.5 * r["prompt_tokens"]
    off = [r for r in rs if r["served_by"] != homes[r["key"]]]
    bad_tpot = [r for r in rs if r.get("tpot", 0.0) > SLO_TPOT]
    ok_tpot = [r for r in rs if r.get("tpot", 0.0) <= SLO_TPOT]
    co = lambda xs: mean([r.get("co_prefill_tokens") for r in xs])
    per_pod = defaultdict(lambda: [0, 0])
    for r in rs:
        per_pod[r["served_by"]][0] += 1
        per_pod[r["served_by"]][1] += hit(r)
    return {
        "n": len(rs),
        "hit_rate": sum(map(hit, rs)) / len(rs),
        "off_home": len(off) / len(rs),
        "off_home_hit": sum(map(hit, off)) / len(off) if off else None,
        "home_hit": mean([hit(r) for r in rs if r not in off]),
        "co_prefill_bad_tpot": co(bad_tpot), "co_prefill_ok_tpot": co(ok_tpot),
        "pod_hit_rate": {p: h / n for p, (n, h) in sorted(per_pod.items())},
    }


def summarize(doc, warm=WARM):
    reqs = doc["loadgen"]["requests"]
    win = [r for r in reqs if r["at"] >= warm]
    done = [r for r in win if r.get("complete")]
    ttft = sorted(r["ttft"] for r in done)
    tpot = sorted(r["tpot"] for r in done if "tpot" in r)
    e2e = sorted(r["e2e"] for r in done)
    pods = doc["pods"]
    succ = [p["success"] for p in pods.values()]
    hits, qs = sum(p["prefix_hits"] for p in pods.values()), sum(p["prefix_queries"] for p in pods.values())
    acq, spill, over = (epp_delta(doc, n) for n in ("router_acquire_total", "router_spill_total", "router_overflow_total"))
    wins = defaultdict(lambda: [0, 0])
    for r in reqs:
        w = int(r["at"] // WINDOW)
        wins[w][0] += 1
        wins[w][1] += is_good(r)
    horizon = int(doc["duration"] // WINDOW)
    return {
        "arm": doc["arm"], "repeat": doc["repeat"], "rate": doc["rate"], "n": len(win),
        "errors": sum(1 for r in win if "error" in r or r.get("status") != 200 or not r.get("complete")),
        "goodput": sum(is_good(r) for r in win) / len(win) if win else None,
        "ttft": {k: pct(ttft, p) for k, p in (("p50", .5), ("p95", .95), ("p99", .99))},
        "tpot": {k: pct(tpot, p) for k, p in (("p50", .5), ("p95", .95), ("p99", .99))},
        "e2e": {k: pct(e2e, p) for k, p in (("p50", .5), ("p95", .95), ("p99", .99))},
        "hit_rate": hits / qs if qs else None,
        "pod_requests": succ, "imbalance": max(succ) / (sum(succ) / len(succ)) if sum(succ) else None,
        "epp_split": epp_split(doc),
        "spill_rate": spill / acq if acq else None, "spilled": spill, "overflow": over,
        "timeline": [(w * WINDOW, wins[w][1] / wins[w][0] if wins[w][0] else None) for w in range(horizon)],
        "cdf": [ttft[int(i * (len(ttft) - 1) / 199)] for i in range(200)] if len(ttft) > 1 else ttft,
        "attribution": attribution(doc, win),
    }


def read(f):
    with (gzip.open(f, "rt") if str(f).endswith(".gz") else open(f)) as fh:
        return json.load(fh)


def load_dir(path):
    files = sorted(glob.glob(str(pathlib.Path(path) / "*.json")) + glob.glob(str(pathlib.Path(path) / "*.json.gz")))
    return [summarize(read(f)) for f in files]


def by_arm(runs, arm_order):
    out = {}
    for arm in arm_order:
        rs = [r for r in runs if r["arm"] == arm]
        if rs:
            out[arm] = rs
    return out


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None
