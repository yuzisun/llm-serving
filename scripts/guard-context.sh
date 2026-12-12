#!/usr/bin/env bash
# Abort unless kubectl points at this project's GKE cluster.
# Usage: scripts/guard-context.sh   (exit 0 = ok). Override with EXPECTED_CONTEXT.
set -euo pipefail
expected="${EXPECTED_CONTEXT:-gke_kubeflow-dsun_us-east4_llm-serving}"
current="$(kubectl config current-context 2>/dev/null || true)"
if [[ "$current" != "$expected" ]]; then
  echo "guard: kubectl context is '${current:-<none>}', expected '$expected'." >&2
  echo "guard: run: gcloud container clusters get-credentials llm-serving --location us-east4 --project kubeflow-dsun --dns-endpoint" >&2
  exit 1
fi
echo "guard: ok ($current)"
