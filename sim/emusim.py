"""Offline twin of the cluster benchmark: the bench/loadgen.py workload, routed by the same policies, served by
emulator/model.py engines on a virtual clock. A 120 s cluster run takes seconds.

What is exact and what is approximate:
  - Workload: identical (same schedule, prompts and tokenizer as the loadgen + emulator).
  - Workers: the same Engine code the emulator pods run, stepped on a virtual clock. No network/gateway/EPP latency.
  - Ring arms: the Python reference router; placement matched the cluster plugin for 100% of requests (bench/analyze.py).
    Each EPP replica keeps its own load counters, as in the plugin.
  - llm-d default: an approximation of queue-scorer (min-max waiting queue), kv-cache-utilization-scorer (1 - KV usage)
    and prefix-cache-scorer (fraction of 64-token prompt blocks in a per-EPP-replica index of its own past picks, no
    eviction at this scale), weights 2/2/3, max-score picker with random ties, metrics refreshed every `scrape_s`.
    Not exact: treat default results as indicative and check them on the cluster.
  - Screening policies (docs/GOODPUT-PLAN.md step 4): hot-a<a>-lf<f> (router/hotkey.py), score-r<w> (ring as a scorer),
    scraped-lf<f> (bounded walk on scraped load), sticky[-d<d>]-lf<f> (load-aware first placement, then sticky),
    bal-a<a>-lf<f>[-s<slack>][-d<d>][-m<min share>][-c<key cost>] (router/balanced.py), and the KV-event policies
    precise[-e<lag s>] (llm-d precise prefix scorer stand-in) and kvs-lf<f>[-e<lag s>] (KV-sticky).

    uv run python -m sim.emusim run --policy ring-plain --pods emu-a-0,emu-a-1,emu-a-2,emu-a-3
    uv run python -m sim.emusim validate            # against local cluster runs
    uv run python -m sim.emusim layouts --policy ring-plain --n 200 [--epp-mode split] [--rate 28]
"""
import argparse
import glob
import heapq
import json
import math
import random
import re
import statistics
from dataclasses import replace

from bench import analyze as A
from bench.loadgen import key_chars, key_prefix, schedule
from emulator.model import Engine, Params, block_hashes, tokenize
from emulator.server import load_params, CAL
from router.bounded import BoundedLoadRouter
from router.balanced import BalancedRouter
from router.hotkey import HotKeyRouter

POLICIES = {"random": None, "llmd-default": None, "ring-plain": 1e6, "ring-lf2.0": 2.0, "ring-lf1.25": 1.25,
            "ring-lf1.1": 1.1}


def parse_param(policy, prefix):
    """'score-r3' -> 3.0 for prefix 'score-r'; None if the name doesn't match."""
    m = re.fullmatch(re.escape(prefix) + r"([0-9.e+]+)", policy)
    return float(m.group(1)) if m else None


def parse_hot(policy):
    """'hot-a2-lf2.0' -> (alpha 2.0, load factor 2.0); None for other policies."""
    m = re.fullmatch(r"hot-a([0-9.]+)-lf([0-9.e+]+)", policy)
    return (float(m.group(1)), float(m.group(2))) if m else None


def parse_bal(policy):
    """'bal-a3-lf2.0' -> (alpha, load factor, slack 0.1, choices None); '-s0.3' sets the slack, '-d2' power of d."""
    m = re.fullmatch(r"bal-a([0-9.]+)-lf([0-9.e+]+)(?:-s([0-9.]+))?(?:-d([0-9]+))?(?:-m([0-9.e-]+))?(?:-c([0-9.e-]+))?",
                     policy)
    if not m:
        return None
    return (float(m.group(1)), float(m.group(2)), float(m.group(3) or 0.1), int(m.group(4)) if m.group(4) else None,
            float(m.group(5) or 0.002), float(m.group(6) or 0.0))


def known(policy):
    return (re.fullmatch(r"kvs-lf[0-9.e+]+(-d[0-9]+)?(-l)?(-k[0-9.]+)?(-e[0-9.]+)?|precise(-q[0-9.]+)?(-e[0-9.]+)?", policy) is not None or COST.fullmatch(policy) is not None or policy in POLICIES or parse_hot(policy) is not None or parse_bal(policy) is not None or parse_param(policy, "score-r") is not None
            or parse_param(policy, "scraped-lf") is not None or parse_sticky(policy) is not None)


COST = re.compile(r"(cost|kvh)(?:-h([0-9.]+))?(?:-w([0-9.]+))?(?:-c([0-9.]+))?(?:-e([0-9.]+))?(?:-s([0-9.]+))?")


def parse_sticky(policy):
    """'sticky-lf2.0' -> (None, 2.0); 'sticky-d2-lf2.0' -> (2, 2.0): candidates limited to the first d ring pods."""
    m = re.fullmatch(r"sticky(?:-d([0-9]+))?-lf([0-9.e+]+)", policy)
    return (int(m.group(1)) if m.group(1) else None, float(m.group(2))) if m else None


class Scraped:
    """Pod metrics as an EPP sees them: refreshed every scrape_s, shared by all EPP replicas (same pods, same scrape)."""

    def __init__(self, pods, scrape_s=0.05):
        self.pods, self.scrape_s, self.snap, self.t = pods, scrape_s, None, -1.0

    def get(self, now, sim):
        if self.snap is None or now - self.t >= self.scrape_s:
            self.snap = {p: (len(sim.engines[p].waiting), sim.engines[p].running, sim.engines[p].kv_usage) for p in self.pods}
            self.t = now
        return self.snap


def ring_order(pods, vnodes=100):
    """key -> distinct pods clockwise from its home (the plugin's node ids)."""
    r = HotKeyRouter(vnodes=vnodes)
    for p in pods:
        r.add_node(f"default/{p}-rank-0")
    cache = {}

    def order(key):
        if key not in cache:
            cache[key] = [n.split("/", 1)[1].removesuffix("-rank-0") for n in r._walk(key)]
        return cache[key]
    return order


class RingScorer:
    """Step 4.1: the ring as one score next to the stock queue and KV scorers (max-score picker). Ring score is 1 at the
    key's home and halves with each step clockwise. Inputs are the ring and scraped metrics, so EPP replicas agree."""

    def __init__(self, pods, w_ring, rng, w_queue=2.0, w_kv=2.0, falloff=(1.0, 0.5, 0.25, 0.0)):
        self.pods, self.w, self.wq, self.wk, self.fall, self.rng = pods, w_ring, w_queue, w_kv, falloff, rng
        self.order, self.m = ring_order(pods), Scraped(pods)

    def choose(self, rid, req, epp, now, sim):
        m = self.m.get(now, sim)
        qs = [m[p][0] for p in self.pods]
        lo, hi = min(qs), max(qs)
        rank = {p: i for i, p in enumerate(self.order(req["rkey"]))}
        best, cands = None, []
        for p in self.pods:
            q = 1.0 if hi == lo else (hi - m[p][0]) / (hi - lo)
            ring = self.fall[rank[p]] if rank[p] < len(self.fall) else 0.0
            sc = self.w * ring + self.wq * q + self.wk * (1.0 - m[p][2])
            if best is None or sc > best + 1e-12:
                best, cands = sc, [p]
            elif abs(sc - best) <= 1e-12:
                cands.append(p)
        return self.rng.choice(cands)

    def release(self, rid, epp):
        pass


class Sticky:
    """Load-aware first placement, then stickiness: a key seen for the first time (by this EPP replica) goes to the
    least-loaded pod by scraped running + waiting (ties: ring order), and stays there unless that pod is at
    ceil(lf * (total + 1) / N), in which case this request goes to the least-loaded pod. Per-replica key table, like
    the default's prefix map. With d set ('sticky-d2-lf2.0'), first placement only considers the key's first d ring
    pods, so replicas that each see the key first tend to pick from the same small set."""

    def __init__(self, pods, lf, n_epp, d=None):
        self.pods, self.lf, self.order, self.m = pods, lf, ring_order(pods), Scraped(pods)
        self.table = [dict() for _ in range(n_epp)]
        self.d = d or len(pods)   # candidate set: the first d distinct pods clockwise (same on every replica)

    def choose(self, rid, req, epp, now, sim):
        m = self.m.get(now, sim)
        load = {p: m[p][0] + m[p][1] for p in self.pods}
        order = self.order(req["rkey"])
        least = min(order[:self.d], key=lambda p: load[p])  # min keeps ring order on ties
        home = self.table[epp].get(req["rkey"])
        if home is None:
            self.table[epp][req["rkey"]] = least
            return least
        cap = math.ceil(self.lf * (sum(load.values()) + 1) / len(self.pods))
        if load[home] < cap:
            return home
        return min(order, key=lambda p: load[p]) if load[least] >= cap else least

    def release(self, rid, epp):
        pass


class ScrapedBounded:
    """Step 4.3: bounded clockwise walk where load is the pod's scraped running + waiting requests (worker-global, the
    same for every EPP replica) instead of the EPP's own in-flight counts. Cap = ceil(lf * mean load + 1)."""

    def __init__(self, pods, lf):
        self.pods, self.lf, self.order, self.m = pods, lf, ring_order(pods), Scraped(pods)

    def choose(self, rid, req, epp, now, sim):
        m = self.m.get(now, sim)
        load = {p: m[p][0] + m[p][1] for p in self.pods}
        cap = math.ceil(self.lf * (sum(load.values()) + 1) / len(self.pods))
        order = self.order(req["rkey"])
        for p in order:
            if load[p] < cap:
                return p
        return min(order, key=lambda p: load[p])

    def release(self, rid, epp):
        pass


class Ring:
    """bounded-load-ch: one router per EPP replica (local counters), shared node ids."""

    def __init__(self, pods, load_factor, n_epp, make=None):
        self.r = []
        for _ in range(n_epp):
            r = make() if make else BoundedLoadRouter(vnodes=100, load_factor=load_factor)
            for p in pods:
                r.add_node(f"default/{p}-rank-0")
            self.r.append(r)

    def choose(self, rid, req, epp, now, sim):
        return self.r[epp].acquire(rid, req["rkey"]).split("/", 1)[1].removesuffix("-rank-0")

    def release(self, rid, epp):
        self.r[epp].release(rid)


class Random:
    def __init__(self, pods, rng):
        self.pods, self.rng = pods, rng

    def choose(self, rid, req, epp, now, sim):
        return self.rng.choice(self.pods)

    def release(self, rid, epp):
        pass


class KVView:
    """What KV-cache events tell an EPP: each pod's cached prefix blocks (engine block hashes), the same for every EPP
    replica. Pods publish every `event_s`; an EPP sees a publication `delay_s` later. Blocks appear once their prefill
    finishes (vLLM's BlockStored) and disappear on eviction (BlockRemoved)."""

    def __init__(self, pods, event_s=0.05, delay_s=0.05):
        self.pods, self.event_s, self.delay_s = pods, event_s, delay_s
        self.pub, self.t = [], -1.0          # [(t, {pod: frozenset(blocks)})]

    def get(self, now, sim):
        if now - self.t >= self.event_s:
            self.pub.append((now, {p: frozenset(sim.engines[p].cache) for p in self.pods}))
            self.t = now
        seen = None
        while self.pub and self.pub[0][0] <= now - self.delay_s:
            seen = self.pub.pop(0)
        if seen is not None:
            self.pub.insert(0, seen)          # keep the newest visible publication
        return self.pub[0][1] if self.pub and self.pub[0][0] <= now - self.delay_s else {p: frozenset() for p in self.pods}


def matched(blocks, have):
    n = 0
    for h in blocks:
        if h not in have:
            break
        n += 1
    return n


class Precise:
    """llm-d precise-prefix-cache-scorer stand-in: the default's queue / KV / prefix scores (2/2/3), with the prefix score
    from KV events (the same on every replica) instead of a per-replica index of past picks."""

    def __init__(self, pods, rng, delay_s=0.05, weights=(2, 2, 3), qthr=None):
        self.pods, self.rng, self.w, self.qthr = pods, rng, weights, qthr   # qthr: absolute queue score 1 - w/qthr
        self.m, self.kv = Scraped(pods), KVView(pods, delay_s=delay_s)

    def choose(self, rid, req, epp, now, sim):
        m, view = self.m.get(now, sim), self.kv.get(now, sim)
        qs = [m[p][0] for p in self.pods]
        lo, hi = min(qs), max(qs)
        blocks = req["eblocks"]
        best, cands = None, []
        for p in self.pods:
            if self.qthr:
                q = max(0.0, 1.0 - m[p][0] / self.qthr)
            else:
                q = 1.0 if hi == lo else (hi - m[p][0]) / (hi - lo)
            pre = matched(blocks, view[p]) / len(blocks) if blocks else 0.0
            sc = self.w[0] * q + self.w[1] * (1.0 - m[p][2]) + self.w[2] * pre
            if best is None or sc > best + 1e-12:
                best, cands = sc, [p]
            elif abs(sc - best) <= 1e-12:
                cands.append(p)
        return self.rng.choice(cands)

    def release(self, rid, epp):
        pass


class KVSticky:
    """Sticky placement on a shared view. Holders = pods whose published cache has at least `min_match` of the key's
    prefix blocks, plus pods this replica sent the key to in the last `pending_s` (events not in yet). Go to the
    least-loaded holder (scraped running + waiting) unless it is at ceil(lf * (total + 1) / N); otherwise, or with no
    holder, the least-loaded pod. Ties: the key's ring order, so replicas agree.
    d: a new key (no holder) only considers its first d pods in ring order (power of d choices), so simultaneous new
    keys spread instead of herding onto the one least-loaded pod. local: add this replica's own placements since the
    last scrape to the scraped load."""

    def __init__(self, pods, lf, n_epp, delay_s=0.05, min_match=0.5, pending_s=2.0, d=None, local=False, kvw=0.0):
        self.pods, self.lf, self.min_match, self.pending_s = pods, lf, min_match, pending_s
        self.d, self.local, self.recent = d, local, [[] for _ in range(n_epp)]   # recent: (t, pod) placements
        self.kvw = kvw          # kvw > 0: load += kvw * KV usage (pinned blocks, so long prompts weigh more)
        self.order, self.m, self.kv = ring_order(pods), Scraped(pods), KVView(pods, delay_s=delay_s)
        self.pending = [dict() for _ in range(n_epp)]      # replica -> key -> {pod: t}

    def choose(self, rid, req, epp, now, sim):
        m, view = self.m.get(now, sim), self.kv.get(now, sim)
        load = {p: m[p][0] + m[p][1] + self.kvw * m[p][2] for p in self.pods}
        if self.local:
            rec = self.recent[epp] = [(t, p) for t, p in self.recent[epp] if t >= self.m.t]   # snapshot precedes same-instant picks
            for _, p in rec:
                load[p] += 1
        order = self.order(req["rkey"])
        blocks = req["eblocks"]
        need = max(1, int(self.min_match * len(blocks)))
        mine = {p: t for p, t in self.pending[epp].get(req["rkey"], {}).items() if now - t < self.pending_s}
        holders = [p for p in order if p in mine or matched(blocks, view[p]) >= need]
        cap = math.ceil(self.lf * (sum(load.values()) + 1) / len(self.pods))
        pick = None
        if holders:
            best = min(holders, key=lambda p: load[p])
            if load[best] < cap:
                pick = best
        if pick is None:
            pick = min(order[:self.d] if (self.d and not holders) else order, key=lambda p: load[p])
        if self.local:
            self.recent[epp].append((now, pick))
        mine[pick] = now
        self.pending[epp][req["rkey"]] = mine
        return pick

    def release(self, rid, epp):
        pass


class KVCost:
    """SLO-cost placement on the shared KV view. For each pod, estimate the share of SLO budget that serving this request
    there would consume, and pick the cheapest:
        own   = (queue ahead + own uncached prefill, in chunked steps) / TTFT SLO
        harm  = running(p) * own uncached prefill time / (output tokens * TPOT headroom)
    Uncached prefill is the request's blocks not in the pod's published cache (or not recently sent there by this
    replica, as KV-sticky's pending record). Queue ahead = waiting(p) requests, each costing the average uncached
    prefill this replica has been placing (an EWMA over its own decisions), times `wait_frac`.
    The engine timings come from config (`cal` scales them, to test mis-calibration). Ties: the key's ring order."""

    def __init__(self, pods, n_epp, params, max_tokens, delay_s=0.05, harm=1.0, pending_s=2.0, wait_frac=1.0, cal=1.0):
        self.pods, self.p, self.out, self.harm, self.pending_s, self.wait_frac = pods, params, max_tokens, harm, pending_s, wait_frac
        self.c_pref, self.c_seq, self.base = (params.prefill_per_token_s * cal, params.step_per_seq_s * cal,
                                              params.step_base_s * cal)
        self.order, self.m, self.kv = ring_order(pods), Scraped(pods), KVView(pods, delay_s=delay_s)
        self.pending = [dict() for _ in range(n_epp)]
        self.headroom = max(1e-3, A.SLO_TPOT - (self.base + self.c_seq * params.max_num_seqs / 2))
        self.avg_miss = [0.0] * n_epp          # EWMA of uncached prompt tokens per placed request, per replica

    def choose(self, rid, req, epp, now, sim):
        m, view = self.m.get(now, sim), self.kv.get(now, sim)
        blocks, bs = req["eblocks"], self.p.block_size
        L = len(req["toks"])
        q_each = self.avg_miss[epp] * self.c_pref * self.wait_frac
        mine = {p: t for p, t in self.pending[epp].get(req["rkey"], {}).items() if now - t < self.pending_s}
        best, pick, pick_miss = None, None, 0
        for p in self.order(req["rkey"]):
            waiting, running = m[p][0], m[p][1]
            hit = len(blocks) if p in mine else matched(blocks, view[p])
            miss = max(0, L - hit * bs)
            pre = miss * self.c_pref
            steps = max(1, -(-miss // self.p.max_batched_tokens))
            ttft = waiting * q_each + pre + steps * (self.base + self.c_seq * running)
            cost = ttft / A.SLO_TTFT + self.harm * running * pre / (self.out * self.headroom)
            if best is None or cost < best - 1e-12:
                best, pick, pick_miss = cost, p, miss
        self.avg_miss[epp] += 0.05 * (pick_miss - self.avg_miss[epp])
        mine[pick] = now
        self.pending[epp][req["rkey"]] = mine
        return pick

    def release(self, rid, epp):
        pass


class KVHybrid(KVCost):
    """KV-sticky's locality, with KVCost's estimates deciding the exceptions:
      - holders (>= min_match of the prompt cached, or sent there by this replica in the last pending_s): take the
        cheapest holder, unless its predicted TTFT is over the SLO and some pod is predicted to meet the SLO in at most
        `spill` of the holder's predicted TTFT; then take the cheapest such pod. When every pod is over the SLO
        (overload) nobody spills, so locality is kept exactly when it matters most.
      - no holder: the cheapest pod by SLO cost (uncached size and the decoding requests it would stall)."""

    def __init__(self, *a, min_match=0.5, spill=0.5, **kw):
        super().__init__(*a, **kw)
        self.min_match, self.spill = min_match, spill

    def choose(self, rid, req, epp, now, sim):
        m, view = self.m.get(now, sim), self.kv.get(now, sim)
        blocks, bs, L = req["eblocks"], self.p.block_size, len(req["toks"])
        need = max(1, int(self.min_match * len(blocks)))
        q_each = self.avg_miss[epp] * self.c_pref * self.wait_frac
        mine = {p: t for p, t in self.pending[epp].get(req["rkey"], {}).items() if now - t < self.pending_s}
        est = {}
        for p in self.order(req["rkey"]):
            waiting, running = m[p][0], m[p][1]
            hit = len(blocks) if p in mine else matched(blocks, view[p])
            miss = max(0, L - hit * bs)
            pre = miss * self.c_pref
            steps = max(1, -(-miss // self.p.max_batched_tokens))
            ttft = waiting * q_each + pre + steps * (self.base + self.c_seq * running)
            cost = ttft / A.SLO_TTFT + self.harm * running * pre / (self.out * self.headroom)
            est[p] = (cost, ttft, miss, p in mine or hit >= need)
        cheapest = lambda ps: min(ps, key=lambda p: est[p][0])     # min keeps ring order on ties
        holders = [p for p in est if est[p][3]]
        if holders:
            pick = cheapest(holders)
            if est[pick][1] > A.SLO_TTFT:
                ok = [p for p in est if est[p][1] <= A.SLO_TTFT and est[p][1] <= self.spill * est[pick][1]]
                if ok:
                    pick = cheapest(ok)
        else:
            pick = cheapest(list(est))
        self.avg_miss[epp] += 0.05 * (est[pick][2] - self.avg_miss[epp])
        mine[pick] = now
        self.pending[epp][req["rkey"]] = mine
        return pick


class LlmdDefault:
    def __init__(self, pods, n_epp, rng, scrape_s=0.05, weights=(2, 2, 3)):
        self.pods, self.rng, self.scrape_s, self.w = pods, rng, scrape_s, weights
        self.index = [{p: set() for p in pods} for _ in range(n_epp)]   # per EPP replica: pod -> block hashes
        self.snap, self.snap_t = None, -1.0

    def metrics(self, now, sim):
        if self.snap is None or now - self.snap_t >= self.scrape_s:
            self.snap = {p: (len(sim.engines[p].waiting), sim.engines[p].kv_usage) for p in self.pods}
            self.snap_t = now
        return self.snap

    def choose(self, rid, req, epp, now, sim):
        m = self.metrics(now, sim)
        qs = [m[p][0] for p in self.pods]
        lo, hi = min(qs), max(qs)
        blocks, idx = req["pblocks"], self.index[epp]
        best, cands = None, []
        for p in self.pods:
            q = 1.0 if hi == lo else (hi - m[p][0]) / (hi - lo)
            kv = 1.0 - m[p][1]
            n = 0
            for h in blocks:
                if h not in idx[p]:
                    break
                n += 1
            pre = n / len(blocks) if blocks else 0.0
            s = self.w[0] * q + self.w[1] * kv + self.w[2] * pre
            if best is None or s > best + 1e-12:
                best, cands = s, [p]
            elif abs(s - best) <= 1e-12:
                cands.append(p)
        pod = self.rng.choice(cands)
        idx[pod].update(blocks)
        return pod

    def release(self, rid, epp):
        pass


class Sim:
    def __init__(self, pods, params, policy, rate=20, duration=120, seed=0, n_epp=2, epp_mode="one",
                 keys=300, hot_share=0.25, zipf=1.1, prompt_chars=12800, max_tokens=32, key_bytes=512, prompt_mix="",
                 overhead_step_s=0.001, overhead_event_s=0.0001):
        self.pods, self.params = list(pods), params
        self.engines = {p: Engine(params) for p in self.pods}
        self.rng = random.Random(seed + 1)
        self.n_epp, self.epp_mode = n_epp, epp_mode
        hot, wr, slf = parse_hot(policy), parse_param(policy, "score-r"), parse_param(policy, "scraped-lf")
        stk, bal = parse_sticky(policy), parse_bal(policy)
        kvs = re.fullmatch(r"kvs-lf([0-9.e+]+)(?:-d([0-9]+))?(-l)?(?:-k([0-9.]+))?(?:-e([0-9.]+))?", policy)
        pre = re.fullmatch(r"precise(?:-q([0-9.]+))?(?:-e([0-9.]+))?", policy)
        cost = COST.fullmatch(policy)
        if cost:
            h, w, c, e, sp = (float(g) if g else None for g in cost.groups()[1:])
            kw = dict(delay_s=e if e is not None else 0.05, harm=h if h is not None else 1.0,
                      wait_frac=w if w is not None else 1.0, cal=c if c is not None else 1.0)
            if cost.group(1) == "kvh":
                self.policy = KVHybrid(self.pods, n_epp, params, max_tokens, spill=sp if sp is not None else 0.5, **kw)
            else:
                self.policy = KVCost(self.pods, n_epp, params, max_tokens, **kw)
        elif kvs:
            self.policy = KVSticky(self.pods, float(kvs.group(1)), n_epp, delay_s=float(kvs.group(5) or 0.05),
                                   d=int(kvs.group(2)) if kvs.group(2) else None, local=bool(kvs.group(3)),
                                   kvw=float(kvs.group(4) or 0))
        elif pre:
            self.policy = Precise(self.pods, self.rng, delay_s=float(pre.group(2) or 0.05),
                                  qthr=float(pre.group(1)) if pre.group(1) else None)
        elif bal is not None:
            self.policy = Ring(self.pods, None, n_epp, make=lambda: BalancedRouter(
                vnodes=100, alpha=bal[0], load_factor=bal[1], slack=bal[2], choices=bal[3],
                min_share=bal[4], key_cost=bal[5]))
        elif stk is not None:
            self.policy = Sticky(self.pods, stk[1], n_epp, d=stk[0])
        elif wr is not None:
            self.policy = RingScorer(self.pods, wr, self.rng)
        elif slf is not None:
            self.policy = ScrapedBounded(self.pods, slf)
        elif hot:
            self.policy = Ring(self.pods, None, n_epp,
                               make=lambda: HotKeyRouter(vnodes=100, alpha=hot[0], load_factor=hot[1]))
        elif policy == "random":
            self.policy = Random(self.pods, self.rng)
        elif policy == "llmd-default":
            self.policy = LlmdDefault(self.pods, n_epp, self.rng)
        else:
            self.policy = Ring(self.pods, POLICIES[policy], n_epp)
        self.name, self.rate, self.duration, self.seed = policy, rate, duration, seed
        self.sched = schedule(keys, hot_share, zipf, rate, duration, seed)
        self.prompt_chars, self.max_tokens, self.key_bytes, self.prompt_mix = prompt_chars, max_tokens, key_bytes, prompt_mix
        self.keyinfo = {}
        # Real-server time the engine model leaves out: event-loop turn per step, one SSE write per emitted token.
        self.o_step, self.o_ev = overhead_step_s, overhead_event_s

    def key(self, k):
        if k not in self.keyinfo:
            pre = key_prefix(k, key_chars(k, self.prompt_chars, self.prompt_mix))
            toks = tokenize(pre)
            self.keyinfo[k] = {"toks": toks, "rkey": A.router_key(pre, self.key_bytes),
                               "pblocks": block_hashes(toks, 64), "eblocks": block_hashes(toks, self.params.block_size)}
        return self.keyinfo[k]

    def epp_for(self, i):
        if self.n_epp == 1 or self.epp_mode == "one":
            return 0
        return self.rng.randrange(self.n_epp)

    def run(self):
        heap, n = [], 0
        for i, (at, k) in enumerate(self.sched):
            heapq.heappush(heap, (at, n, "arr", i))
            n += 1
        stepping = {p: False for p in self.pods}
        meta, seqs = {}, {}

        def start(p, t):
            nonlocal n
            dt, evs = self.engines[p].step(t)
            if dt == 0.0:
                stepping[p] = False
                return
            stepping[p] = True
            heapq.heappush(heap, (t + dt + self.o_step + self.o_ev * len(evs), n, "step", (p, evs)))
            n += 1

        while heap:
            t, _, kind, x = heapq.heappop(heap)
            if kind == "arr":
                i = x
                at, k = self.sched[i]
                ki = self.key(k)
                epp = self.epp_for(i)
                rid = f"r{i}"
                p = self.policy.choose(rid, ki, epp, t, self)
                toks = ki["toks"] + tokenize(f"\nQuestion {i}: summarise.")
                seqs[rid] = self.engines[p].add(rid, toks, self.max_tokens, t)
                meta[rid] = (i, k, at, p, epp)
                if not stepping[p]:
                    start(p, t)
            else:
                p, evs = x
                for ev in evs:
                    if ev.done:
                        self.policy.release(ev.seq.id, meta[ev.seq.id][4])
                start(p, t)
        recs = []
        for rid, (i, k, at, p, epp) in sorted(meta.items(), key=lambda kv: kv[1][0]):
            s = seqs[rid]
            r = {"i": i, "key": k, "at": at, "status": 200, "served_by": p, "prompt_tokens": len(s.tokens),
                 "cached_tokens": s.cached_tokens, "co_prefill_tokens": s.co_prefill_tokens, "epp": epp}
            if s.finished is not None:
                r.update(complete=True, tokens=s.out, ttft=s.first_token - at, e2e=s.finished - at)
                if s.out > 1:
                    r["tpot"] = (s.finished - s.first_token) / (s.out - 1)
            else:
                r.update(complete=False)
            recs.append(r)
        pods = {p: {"success": len(e.finished), "prefix_hits": e.prefix_hits, "prefix_queries": e.prefix_queries}
                for p, e in self.engines.items()}
        return {"arm": self.name, "repeat": 0, "rate": self.rate, "duration": self.duration, "pods": pods,
                "epp_before": {}, "epp_after": {}, "loadgen": {"args": {"prompt_chars": self.prompt_chars},
                                                              "requests": recs}}


def goodput(doc, tpot=A.SLO_TPOT, warm=A.WARM):
    win = [r for r in doc["loadgen"]["requests"] if r["at"] >= warm]
    return sum(1 for r in win if r.get("complete") and r["ttft"] <= A.SLO_TTFT and r.get("tpot", 0) <= tpot) / len(win)


def base_params(scale=1.0):
    p, _ = load_params(CAL)
    return replace(p, prefill_per_token_s=p.prefill_per_token_s * scale)


def simulate(policy, pods, scale=1.0, **kw):
    return Sim(pods, base_params(scale), policy, **kw).run()


def cmd_run(a):
    doc = simulate(a.policy, a.pods.split(","), a.scale, rate=a.rate, duration=a.duration, seed=a.seed,
                   n_epp=a.epp, epp_mode=a.epp_mode)
    s = A.summarize(doc)
    print(json.dumps({"goodput": s["goodput"], "goodput_150": goodput(doc, 0.150), "hit_rate": s["hit_rate"],
                      "imbalance": s["imbalance"], "ttft": s["ttft"], "tpot": s["tpot"],
                      "pod_requests": s["pod_requests"]}, indent=1))


def cmd_validate(a):
    """Re-simulate every local cluster run (same pods, policy, seed, rate, prefill scale, EPP split) and compare."""
    files = sorted(sum((glob.glob(g, recursive=True) for g in a.globs), []))
    print("| run | lane/pods | EPP split | cluster | sim | diff | cluster hit | sim hit |")
    print("|---|---|---|---|---|---|---|---|")
    diffs, out = [], []
    for f in files:
        d = A.read(f)
        if d["arm"] not in POLICIES or "loadgen" not in d:
            continue
        pods = sorted(d["pods"])
        split = A.epp_split(d)
        mode = "split" if split and len(split) > 1 and min(split) > 0.2 * sum(split) else "one"
        scale = (d.get("emu_overrides") or {}).get("prefill_scale", 1)
        sim = simulate(d["arm"], pods, scale, rate=d["rate"], duration=d["duration"], seed=d.get("seed", 0),
                       n_epp=2, epp_mode=mode)
        c, s = A.summarize(d), A.summarize(sim)
        diffs.append((d["arm"], s["goodput"] - c["goodput"]))
        label = d.get("lane") or pods[0].rsplit("-", 1)[0]
        out.append({"file": f.split("results/")[-1], "arm": d["arm"], "layout": label, "epp": mode, "scale": scale,
                    "cluster": c["goodput"], "sim": s["goodput"], "cluster_hit": c["hit_rate"], "sim_hit": s["hit_rate"]})
        print(f"| {f.split('results/')[-1]} | {label} | {mode} | {100 * c['goodput']:.1f}% | {100 * s['goodput']:.1f}% "
              f"| {100 * (s['goodput'] - c['goodput']):+.1f} | {100 * (c['hit_rate'] or 0):.1f}% | {100 * s['hit_rate']:.1f}% |")
    if a.out:
        with open(a.out, "w") as fh:
            json.dump(out, fh)
    for arm in sorted({x for x, _ in diffs}):
        ds = [y for x, y in diffs if x == arm]
        print(f"{arm}: n={len(ds)} mean diff {100 * statistics.mean(ds):+.1f} pts, "
              f"max |diff| {100 * max(map(abs, ds)):.1f} pts")


def layout_stats(pods, keys=300, hot_share=0.25, zipf=1.1, prompt_chars=12800):
    """Expected traffic share per pod from the key popularity and the ring layout (no simulation)."""
    w = [hot_share] + [(1 - hot_share) * (1 / r ** zipf) for r in range(1, keys)]
    z = sum(w[1:]) / (1 - hot_share)
    w = [w[0]] + [x / z for x in w[1:]]
    ring = A.ring_for(tuple(sorted(pods)))
    share = {p: 0.0 for p in pods}
    for k in range(keys):
        share[A.home_pod(ring, A.router_key(key_prefix(k, prompt_chars)))] += w[k]
    hot = A.home_pod(ring, A.router_key(key_prefix(0, prompt_chars)))
    return {"max_share": max(share.values()), "hot_pod_share": share[hot], "shares": share}


def cmd_layouts(a):
    rng = random.Random(a.layout_seed)
    rows = []
    for j in range(a.n):
        tag = "".join(rng.choice("bcdfghjklmnpqrstvwxz2456789") for _ in range(5))
        pods = [f"emu-{tag}-{i}" for i in range(4)]
        doc = simulate(a.policy, pods, a.scale, rate=a.rate, duration=a.duration, seed=a.seed,
                       n_epp=a.epp, epp_mode=a.epp_mode)
        st = layout_stats(pods)
        rows.append({"pods": pods, "goodput": goodput(doc), "goodput_150": goodput(doc, 0.150),
                     "hit": A.summarize(doc)["hit_rate"], **{k: st[k] for k in ("max_share", "hot_pod_share")}})
        if (j + 1) % 20 == 0:
            print(f"  {j + 1}/{a.n}", flush=True)
    gs = sorted(r["goodput"] for r in rows)
    q = lambda p: gs[min(len(gs) - 1, int(p * len(gs)))]
    print(f"{a.policy} ({a.epp_mode} EPP) x{a.scale:g} rate {a.rate}: goodput over {a.n} layouts: min {100 * gs[0]:.1f} p10 {100 * q(.1):.1f} "
          f"median {100 * q(.5):.1f} p90 {100 * q(.9):.1f} max {100 * gs[-1]:.1f}")
    if a.out:
        with open(a.out, "w") as fh:
            json.dump(rows, fh)
    xs, ys = [r["max_share"] for r in rows], [r["goodput"] for r in rows]
    if len(rows) > 2 and len(set(ys)) > 1:
        print(f"correlation(goodput, max pod traffic share) = {statistics.correlation(xs, ys):+.2f}")


def main():
    ap = argparse.ArgumentParser()
    sp = ap.add_subparsers(dest="cmd", required=True)
    r = sp.add_parser("run")
    r.add_argument("--policy", default="ring-plain", type=lambda x: x if known(x) else (_ for _ in ()).throw(argparse.ArgumentTypeError(x)))
    r.add_argument("--pods", default="emu-a-0,emu-a-1,emu-a-2,emu-a-3")
    v = sp.add_parser("validate")
    v.add_argument("globs", nargs="*", default=["results/bench/**/*.json*"])
    v.add_argument("--out", help="write per-run comparison JSON (read by bench/report.py)")
    l = sp.add_parser("layouts")
    l.add_argument("--policy", default="ring-plain", type=lambda x: x if known(x) else (_ for _ in ()).throw(argparse.ArgumentTypeError(x)))
    l.add_argument("--n", type=int, default=200)
    l.add_argument("--layout-seed", type=int, default=0)
    l.add_argument("--out")
    for p in (r, l):
        p.add_argument("--scale", type=float, default=1.0, help="prefill cost multiplier")
        p.add_argument("--rate", type=float, default=20)
        p.add_argument("--duration", type=float, default=120)
        p.add_argument("--seed", type=int, default=0)
        p.add_argument("--epp", type=int, default=2)
        p.add_argument("--epp-mode", choices=["one", "split"], default="one")
    a = ap.parse_args()
    {"run": cmd_run, "validate": cmd_validate, "layouts": cmd_layouts}[a.cmd](a)


if __name__ == "__main__":
    main()
