"""Continuous-batching engine model with a block-based prefix cache and shared KV capacity.

Pure and deterministic: time is passed in, never read from a clock, so it can be tested on
a virtual clock and driven in real time by emulator/server.py.

Modelled (approximations, see calibration.json):
  - FIFO waiting queue; admission needs a free sequence slot and enough KV blocks
    (blocks for the whole prompt + max_tokens are reserved up front; no preemption).
  - Prefix cache of full prompt blocks keyed by a chain hash, so nested prefixes reuse
    blocks. Unreferenced cached blocks are evicted LRU when KV space is needed.
  - Chunked prefill under a per-step token budget; one decode token per running sequence.
  - Step time = base + per_seq * decoding + per_prefill_token * prefill_tokens.
Not modelled: speculative decoding, preemption/swap, real stopping (output length is
max_tokens), per-kernel effects.
"""
from __future__ import annotations

import zlib
from collections import OrderedDict, deque
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Params:
    block_size: int = 16
    kv_blocks: int = 4096
    max_num_seqs: int = 32
    max_batched_tokens: int = 2048
    step_base_s: float = 0.012
    step_per_seq_s: float = 0.0008
    prefill_per_token_s: float = 0.00012


def tokenize(text: str) -> list[int]:
    """Deterministic stand-in tokenizer: ~4 chars per token, so equal prefixes share tokens."""
    return [zlib.crc32(text[i:i + 4].encode()) for i in range(0, len(text), 4)] or [0]


def block_hashes(tokens: list[int], block_size: int) -> list[int]:
    """Chain hash of each *full* block, so a block's hash covers its whole prefix."""
    out, h = [], 0
    for i in range(0, len(tokens) - len(tokens) % block_size, block_size):
        h = zlib.crc32(repr((h, tuple(tokens[i:i + block_size]))).encode())
        out.append(h)
    return out


@dataclass
class Seq:
    id: str
    tokens: list[int]
    max_tokens: int
    arrived: float
    hashes: list[int] = field(default_factory=list)
    held: list[int] = field(default_factory=list)   # cached block hashes this seq references
    private: int = 0                                # non-cache blocks reserved
    cached_tokens: int = 0
    co_prefill_tokens: int = 0                      # prefill tokens in steps where this seq was decoding
    prefill_left: int = 0
    out: int = 0
    scheduled: float | None = None
    first_token: float | None = None
    finished: float | None = None


@dataclass(frozen=True)
class Event:
    seq: Seq
    time: float
    token_index: int      # 1-based index of the token emitted at `time`
    done: bool


class Engine:
    def __init__(self, params: Params = Params()):
        self.p = params
        self.waiting: deque[Seq] = deque()
        self.prefilling: list[Seq] = []
        self.decoding: list[Seq] = []
        self.cache: OrderedDict[int, int] = OrderedDict()   # block hash -> refcount, LRU order
        self.private_total = 0
        self.finished: list[Seq] = []
        self.prefix_queries = 0   # prompt tokens looked up at admission
        self.prefix_hits = 0      # of which served from cache
        self.aborted = 0
        self.prefill_tokens = 0   # prompt tokens actually computed (cache misses + recomputed last token)
        self.prefill_seconds = 0.0   # step time spent on those tokens
        # KV-cache events (vLLM BlockStored / BlockRemoved), drained by the server; None = not recorded
        self.kv_events: list | None = None

    # ---- capacity -------------------------------------------------------------------
    @property
    def running(self) -> int:
        return len(self.prefilling) + len(self.decoding)

    @property
    def used_blocks(self) -> int:
        return len(self.cache) + self.private_total

    @property
    def kv_usage(self) -> float:
        """Fraction of KV blocks held by running sequences (evictable cache excluded, like vLLM)."""
        pinned = self.private_total + sum(1 for r in self.cache.values() if r > 0)
        return pinned / self.p.kv_blocks

    def _evictable(self) -> int:
        return sum(1 for r in self.cache.values() if r == 0)

    # ---- request lifecycle ----------------------------------------------------------
    def add(self, seq_id: str, tokens: list[int], max_tokens: int, now: float) -> Seq:
        s = Seq(seq_id, tokens, max(1, max_tokens), now, hashes=block_hashes(tokens, self.p.block_size))
        self.waiting.append(s)
        return s

    def abort(self, seq: Seq) -> None:
        if seq in self.waiting:
            self.waiting.remove(seq)
        elif seq in self.prefilling:
            self.prefilling.remove(seq)
            self._free(seq)
        elif seq in self.decoding:
            self.decoding.remove(seq)
            self._free(seq)
        else:
            return
        self.aborted += 1

    def _free(self, s: Seq) -> None:
        for h in s.held:
            self.cache[h] -= 1
        s.held = []
        self.private_total -= s.private
        s.private = 0

    def _admit(self, now: float) -> None:
        bs = self.p.block_size
        while self.waiting and self.running < self.p.max_num_seqs:
            s = self.waiting[0]
            matched = 0
            for h in s.hashes:
                if h not in self.cache:
                    break
                matched += 1
            need = -(-(len(s.tokens) + s.max_tokens) // bs) - matched
            free = self.p.kv_blocks - self.used_blocks
            if need > free + self._evictable():
                return  # head-of-line blocked until KV frees up
            self.waiting.popleft()
            for h in s.hashes[:matched]:          # pin before evicting so we don't evict our own hit
                self.cache[h] += 1
                self.cache.move_to_end(h)
            s.held = list(s.hashes[:matched])
            while need > self.p.kv_blocks - self.used_blocks:
                victim = next(h for h, r in self.cache.items() if r == 0)
                del self.cache[victim]
                if self.kv_events is not None:
                    self.kv_events.append(("removed", victim))
            s.private = need
            self.private_total += need
            s.cached_tokens = matched * bs
            s.prefill_left = max(1, len(s.tokens) - s.cached_tokens)  # always recompute last token
            s.scheduled = now
            self.prefix_queries += len(s.tokens)
            self.prefix_hits += s.cached_tokens
            self.prefilling.append(s)

    def _promote(self, s: Seq) -> None:
        """Prompt prefill done: its full blocks become shareable cache entries."""
        bs = self.p.block_size
        for i in range(len(s.held), len(s.hashes)):
            h = s.hashes[i]
            s.private -= 1
            self.private_total -= 1
            if h in self.cache:
                continue            # someone cached the same block meanwhile; ours is freed
            self.cache[h] = 1
            s.held.append(h)
            if self.kv_events is not None:   # parent is the previous block in the chain (already cached)
                self.kv_events.append(("stored", h, s.hashes[i - 1] if i else None, s.tokens[i * bs:(i + 1) * bs]))

    # ---- one scheduler iteration ----------------------------------------------------
    @property
    def has_work(self) -> bool:
        return bool(self.waiting or self.prefilling or self.decoding)

    def step(self, now: float) -> tuple[float, list[Event]]:
        """Run one iteration starting at `now`; returns (duration, events at now+duration)."""
        self._admit(now)
        if not (self.prefilling or self.decoding):
            return 0.0, []
        budget, ptoks, newly_done = self.p.max_batched_tokens, 0, []
        for s in self.prefilling:
            take = min(s.prefill_left, budget)
            s.prefill_left -= take
            budget -= take
            ptoks += take
            if s.prefill_left == 0:
                newly_done.append(s)
            if budget == 0:
                break
        decoding_now = list(self.decoding)
        dt = self.p.step_base_s + self.p.step_per_seq_s * len(decoding_now) + self.p.prefill_per_token_s * ptoks
        self.prefill_tokens += ptoks
        self.prefill_seconds += self.p.prefill_per_token_s * ptoks
        for s in decoding_now:
            s.co_prefill_tokens += ptoks
        end, events = now + dt, []
        for s in decoding_now + newly_done:
            s.out += 1
            if s.first_token is None:
                s.first_token = end
            done = s.out >= s.max_tokens
            events.append(Event(s, end, s.out, done))
            if done:
                s.finished = end
        for s in newly_done:
            self.prefilling.remove(s)
            self._promote(s)
            self.decoding.append(s)
        for e in events:
            if e.done:
                self.decoding.remove(e.seq)
                self._free(e.seq)
                self.finished.append(e.seq)
        return dt, events
