# vLLM emulator

CPU-only stand-in for a vLLM replica, so the gateway, EPP, probes and autoscaler can be
exercised with N replicas while only one L4 is available. See `docs/PLAN.md` ("Replica strategy").

- `model.py`: deterministic continuous-batching engine: FIFO queue, `max_num_seqs`, chunked
  prefill budget, block-based prefix cache (chain-hashed, nested-prefix reuse, LRU eviction of
  unreferenced blocks), shared KV capacity (blocks for prompt + `max_tokens` reserved at admission).
- `server.py`: stdlib asyncio HTTP: `POST /v1/chat/completions` and `/v1/completions` (SSE or JSON),
  `GET /metrics`, `/health` (liveness), `/ready` (503 until the sampled startup delay elapses).
  Client disconnect aborts the request and frees its KV blocks.
- `metrics.py`: `vllm:*` series (running/waiting, `kv_cache_usage_perc`, prefix cache queries/hits,
  queue/TTFT/TPOT/e2e histograms).
- `calibration.json`: timing parameters. **Currently uncalibrated placeholders.**

Run: `uv run python -m emulator.server --port 8000 --startup-s 0`

## Not done yet (do not draw conclusions from emulated numbers until these are)
- Calibration against the real L4 (E0) and the held-out validation (E0e) required by the plan.
- Metric names/units verified against the pinned vLLM v0.35.0.
- OTel spans. Image build: `scripts/build-images.sh emulator` (Cloud Build -> `us-east4-docker.pkg.dev/kubeflow-dsun/llm-serving/vllm-emulator`); `v0` was started on the cluster and served on :8000, but `deploy/emulated/emulator.yaml` has not been applied.
- Output length is always `max_tokens` (no early stop); no preemption, no speculative decoding.
