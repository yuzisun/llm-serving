# Envoy AI Gateway v1.3.0 (InferencePool support on top of Envoy Gateway)

Plain Envoy Gateway v1.10.1 cannot route to an `InferencePool`. Envoy AI Gateway adds that through
Envoy Gateway's extension manager. Installed on `llm-serving` 2026-12-12:

```
# InferencePool CRDs (GIE v1.6.2): inferencepools.inference.networking.k8s.io (v1), inferencepoolimports (x-k8s)
kubectl apply --server-side -f https://github.com/kubernetes-sigs/gateway-api-inference-extension/releases/download/v1.6.2/manifests.yaml
helm install aieg-crds oci://docker.io/envoyproxy/ai-gateway-crds-helm --version v1.3.0 -n envoy-ai-gateway-system --create-namespace
helm install aieg      oci://docker.io/envoyproxy/ai-gateway-helm      --version v1.3.0 -n envoy-ai-gateway-system --wait
# Reconfigure Envoy Gateway (extension hooks + InferencePool backend + GatewayNamespace deploy mode)
helm upgrade eg gateway-helm-v1.10.1.tgz -n envoy-gateway-system \
  -f platform/ai-gateway/envoy-gateway-values.yaml -f platform/ai-gateway/envoy-gateway-values-inferencepool.yaml
```
The two values files are copied unchanged from `envoyproxy/ai-gateway` v1.3.0 (`manifests/envoy-gateway-values.yaml`,
`examples/inference-pool/envoy-gateway-values-addon.yaml`). Note v1.3.0 was built against Envoy Gateway v1.10.0;
we run v1.10.1.

## Verified
- Envoy Gateway logs "Watching additional backend resource ... InferencePool".
- An `InferencePool` pointing at a non-existent EPP Service was processed by `ai-gateway-controller`
  (`NotAccepted: ExtensionReference service ... not found`), so the pool path is live.
- Plain HTTPRoute -> Service still returns 200 through the new proxy.

## NOT verified (the actual gate)
No EPP is deployed yet, so nothing has been routed through an `InferencePool` to a picked endpoint, and the ext_proc
stream-close behaviour on termination/timeouts is still untested through real Envoy.
The v1alpha2 `InferenceObjective` CRD is not included in the GIE v1.6.2 `manifests.yaml`; check whether the llm-d EPP needs it.

## Gotcha: GatewayNamespace deploy mode
The InferencePool addon sets `provider.kubernetes.deploy.type: GatewayNamespace`, so the data-plane proxy now runs in
the Gateway's namespace (`default/llm-gateway`, Service `llm-gateway`), not `envoy-gateway-system`. The proxy created
before the switch (`envoy-default-llm-gateway-*`) is orphaned with no config (it answers 404); I deleted it.
Port-forward with `kubectl port-forward -n default svc/llm-gateway 8080:80`.
