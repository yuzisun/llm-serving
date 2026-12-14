# KEDA (event-driven autoscaling)

Installed on `llm-serving` 2026-12-13: KEDA **v2.21.1** (chart `kedacore/keda` 2.21.1), namespace `keda`.

```
scripts/guard-context.sh
helm repo add kedacore https://kedacore.github.io/charts && helm pull kedacore/keda --version 2.21.1
helm install keda keda-2.21.1.tgz -n keda --create-namespace -f platform/keda/values.yaml --wait --timeout 10m
```

`values.yaml` sets requests = limits (250m / 256Mi for the operator and metrics server, 100m / 128Mi for the webhooks),
because Autopilot forces limits to equal requests anyway.

Verified:
- operator, metrics API server and admission webhooks Running; APIService `v1beta1.external.metrics.k8s.io` Available
  (nothing else on the cluster claimed it; the existing `v1beta1.metrics.k8s.io` stays with GKE's metrics-server)
- smoke test in a throwaway namespace: a `cron` ScaledObject scaled a `pause` Deployment 0 → 1 through KEDA's HPA,
  which read the external metric. Namespace deleted afterwards.

Notes:
- One `cert-rotation` error at operator start ("object has been modified" on the APIService) is a startup race; it
  retried and the APIService became Available.
- No ScaledObject targets the emulator lanes yet: autoscaling the workers would change the router experiments.

Uninstall: `helm uninstall keda -n keda && kubectl delete ns keda` (the chart's CRDs stay; delete `*.keda.sh` CRDs to
remove them).
