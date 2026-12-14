# Envoy Gateway (data plane)

Installed on `llm-serving` 2026-12-12:

```
helm pull oci://docker.io/envoyproxy/gateway-helm --version v1.10.1
helm install eg gateway-helm-v1.10.1.tgz -n envoy-gateway-system --create-namespace --wait
kubectl apply -f platform/envoy-gateway/gateway.yaml     # EnvoyProxy (ClusterIP), GatewayClass eg, Gateway llm-gateway
```

Verified: Gateway `Programmed=True`; an HTTPRoute to a test backend returned 200 through the proxy
(`kubectl port-forward` to the proxy Service). Test backend removed afterwards.

## Public access (2026-12-14)
`gateway.yaml` sets `envoyService: {type: LoadBalancer}`, so the proxy Service `default/llm-gateway` gets a public
external IP on a GCP passthrough load balancer. It is **open to anyone**: no source-range allowlist and no
authentication. Get the IP with
`kubectl get svc -n default llm-gateway -o jsonpath='{.status.loadBalancer.ingress[0].ip}'`.
Revert: set `envoyService: {type: ClusterIP}`, re-apply `gateway.yaml`, and use `kubectl port-forward` again.

## Findings
- **No InferencePool support in v1.10.1.** The v1.10.1 repo tree has no inference-related files, so this
  gateway cannot yet pass the EPP gate (InferencePool -> ext_proc -> endpoint header). Candidates: Envoy AI
  Gateway on top of Envoy Gateway, or GKE Gateway. Not yet evaluated.
- **Gateway API CRDs are the chart's bundled v1.6.1**, not the v1.6.3 pinned in `platform/versions.yaml`.
- **Cluster DNS was broken before this install** (not caused by it): the only node has the Autopilot taint
  and `kube-dns` could not tolerate it (Pending since cluster creation), and Warden blocks patching
  `kube-system`. Fixed by switching cluster DNS to Cloud DNS:
  `gcloud container clusters update llm-serving --region us-east4 --cluster-dns=clouddns --cluster-dns-scope=cluster`
  (recreated the CPU node). The cluster has `noStandardNodePools=true`, so a standard pool was not an option.
  Revert: same command with `--cluster-dns=kubedns`.
