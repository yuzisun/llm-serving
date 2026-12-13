#!/usr/bin/env bash
# Build and push images with Cloud Build (Docker Hub is unreachable from the dev laptop).
# usage: scripts/build-images.sh [epp|emulator|loadgen|all]   TAG defaults to the short git sha.
set -euo pipefail
cd "$(dirname "$0")/.."
REG=us-east4-docker.pkg.dev/kubeflow-dsun/llm-serving
TAG=${TAG:-$(git rev-parse --short HEAD)}
what=${1:-all}
if [[ $what == epp || $what == all ]]; then
  gcloud builds submit epp-plugin --project kubeflow-dsun --tag "$REG/llm-serving-epp:$TAG"
fi
if [[ $what == emulator || $what == all ]]; then
  cfg=$(mktemp)
  printf 'steps:\n- name: gcr.io/cloud-builders/docker\n  args: [build, -f, emulator/Dockerfile, -t, "%s/vllm-emulator:%s", .]\nimages: ["%s/vllm-emulator:%s"]\n' "$REG" "$TAG" "$REG" "$TAG" > "$cfg"
  gcloud builds submit . --project kubeflow-dsun --config "$cfg"
fi
if [[ $what == loadgen || $what == all ]]; then
  cfg=$(mktemp)
  printf 'steps:\n- name: gcr.io/cloud-builders/docker\n  args: [build, -f, bench/Dockerfile, -t, "%s/loadgen:%s", .]\nimages: ["%s/loadgen:%s"]\n' "$REG" "$TAG" "$REG" "$TAG" > "$cfg"
  gcloud builds submit . --project kubeflow-dsun --config "$cfg"
fi
echo "pushed tag $TAG"
