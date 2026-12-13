"""Minimal Prometheus text exposition for the vllm:* series the autoscaler/EPP read.

Metric names follow vLLM's; they are NOT yet verified against the pinned v0.35.0
(tracked in docs/COMPATIBILITY.md)."""
BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)


class Histogram:
    def __init__(self, name, help_):
        self.name, self.help = name, help_
        self.counts, self.sum, self.n = [0] * len(BUCKETS), 0.0, 0

    def observe(self, v):
        self.sum += v
        self.n += 1
        for i, b in enumerate(BUCKETS):
            if v <= b:
                self.counts[i] += 1

    def render(self, labels):
        out = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} histogram"]
        for b, c in zip(BUCKETS, self.counts):
            out.append(f'{self.name}_bucket{{{labels},le="{b}"}} {c}')
        out.append(f'{self.name}_bucket{{{labels},le="+Inf"}} {self.n}')
        out.append(f"{self.name}_sum{{{labels}}} {self.sum}")
        out.append(f"{self.name}_count{{{labels}}} {self.n}")
        return out


class Metrics:
    def __init__(self, model, cache_config_info=False):
        self.cache_config_info = cache_config_info
        self.labels = f'model_name="{model}",engine="0"'
        h = Histogram
        self.queue = h("vllm:request_queue_time_seconds", "Time in the waiting queue")
        self.ttft = h("vllm:time_to_first_token_seconds", "Time to first token")
        self.tpot = h("vllm:request_time_per_output_token_seconds", "Mean time per output token per request")
        self.e2e = h("vllm:e2e_request_latency_seconds", "End-to-end request latency")
        self.success = self.prompt_tokens = self.gen_tokens = 0

    def on_finish(self, s):
        self.success += 1
        self.prompt_tokens += len(s.tokens)
        self.gen_tokens += s.out
        self.queue.observe(s.scheduled - s.arrived)
        self.ttft.observe(s.first_token - s.arrived)
        if s.out > 1:
            self.tpot.observe((s.finished - s.first_token) / (s.out - 1))
        self.e2e.observe(s.finished - s.arrived)

    def render(self, engine):
        L = self.labels
        g = [
            ("vllm:num_requests_running", "gauge", engine.running),
            ("vllm:num_requests_waiting", "gauge", len(engine.waiting)),
            ("vllm:kv_cache_usage_perc", "gauge", engine.kv_usage),
            ("vllm:prefix_cache_queries_total", "counter", engine.prefix_queries),
            ("vllm:prefix_cache_hits_total", "counter", engine.prefix_hits),
            ("vllm:request_success_total", "counter", self.success),
            ("vllm:prompt_tokens_total", "counter", self.prompt_tokens),
            ("vllm:generation_tokens_total", "counter", self.gen_tokens),
            ("emulator:requests_aborted_total", "counter", engine.aborted),
            ("emulator:prefill_tokens_total", "counter", engine.prefill_tokens),
            ("emulator:prefill_seconds_total", "counter", engine.prefill_seconds),
        ]
        p = engine.p
        out = []
        if self.cache_config_info:
            # Real vLLM exposes this. Off by default: llm-d's approximate-prefix producer auto-tunes its per-pod
            # index size from it, which changes the default scorers' behaviour versus the earlier runs.
            out += ["# TYPE vllm:cache_config_info gauge",
                    f'vllm:cache_config_info{{block_size="{p.block_size}",num_gpu_blocks="{p.kv_blocks}",'
                    f'enable_prefix_caching="True"}} 1']
        out += [
            "# TYPE emulator:params_info gauge",
            f'emulator:params_info{{prefill_per_token_s="{p.prefill_per_token_s}",step_base_s="{p.step_base_s}",'
            f'step_per_seq_s="{p.step_per_seq_s}",max_num_seqs="{p.max_num_seqs}"}} 1',
        ]
        for name, typ, v in g:
            out += [f"# TYPE {name} {typ}", f"{name}{{{L}}} {v}"]
        for h in (self.queue, self.ttft, self.tpot, self.e2e):
            out += h.render(L)
        return "\n".join(out) + "\n"
