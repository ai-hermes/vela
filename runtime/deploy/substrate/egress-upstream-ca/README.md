# Substrate egress upstream CA patch (Q22-4)

This directory patches a live Substrate (v1.1.0+) deployment so `atenet-egress`
trusts private CAs when it re-originates TLS to HTTPS egress destinations and
to the RFC 8693 token-exchange endpoint used by the 5.4 reference samples. For
background see `docs/reference-samples.md` §6 (Q22-4).

**These are patches to Substrate's own Deployment/ConfigMaps, not to Vela.**
They are re-applied the same way after every Substrate upgrade, because
`ate-setup deploy` may overwrite the Deployment and ConfigMaps.

> The Deployment/container/ConfigMap names below (`atenet-egress`, the `envoy`
> container, `sds-egress-upstream-validation`) were re-verified by the 5.4a PoC
> on Substrate v1.1.0 via `kubectl-ate`/`kubectl`. Confirm them against your
> install before applying (`kubectl -n ate-system get deploy,configmap`); the
> patch commands are idempotent but must target the real resource names.

## 0. Prerequisites

- Substrate v1.1.0 installed in namespace `ate-system` (see
  `../README.md`). Use a `kubectl` context with admin access, e.g.
  `--context kind-substrate` on the lab.
- A private CA certificate (PEM) for the sample service / obo-proxy, if its
  upstream TLS certificate is not already signed by a public root.

## 1. ClusterTrustBundle: system roots + private CA

The upstream TLS bundle is the union of **system roots** (mandatory — without
it every public HTTPS egress fails) and each private CA, projected into one
file. Create one ClusterTrustBundle per source, all with
`spec.signerName: vela.dev/egress-upstream` and the label
`vela.dev/egress-upstream: "true"`. The projected volume selects them with
`signerName` + `labelSelector`, so adding/removing CAs only means creating or
deleting a labelled ClusterTrustBundle — envoy's file SDS hot-reloads without a
restart.

Generate the system-roots bundle from the Debian node's CA bundle (or another
trusted `ca-certificates.crt`, e.g. extracted from the envoy image):

```bash
SYSTEM_ROOTS=$(awk 'BEGIN {n=0} /BEGIN CERTIFICATE/ {n=1} n {print} /END CERTIFICATE/ {n=0}' \
  /etc/ssl/certs/ca-certificates.crt | base64 -w0)
kubectl --context kind-substrate apply -f - <<EOF
apiVersion: certificates.k8s.io/v1alpha1
kind: ClusterTrustBundle
metadata:
  name: atenet-egress-upstream-system-roots
spec:
  signerName: vela.dev/egress-upstream
  trustBundle: ${SYSTEM_ROOTS}
EOF
kubectl --context kind-substrate label clustertrustbundle \
  atenet-egress-upstream-system-roots vela.dev/egress-upstream=true --overwrite
```

For each private CA (PEM, one or more certificates):

```bash
kubectl --context kind-substrate apply -f - <<EOF
apiVersion: certificates.k8s.io/v1alpha1
kind: ClusterTrustBundle
metadata:
  name: atenet-egress-upstream-sample-ca
  labels:
    vela.dev/egress-upstream: "true"
spec:
  signerName: vela.dev/egress-upstream
  trustBundle: $(base64 -w0 < sample-service-ca.pem)
EOF
```

Reference copies of both objects, with clearly-marked placeholders, are in
[`cluster-trust-bundles.yaml`](./cluster-trust-bundles.yaml).

## 2. Project the merged bundle into the envoy container

Add a projected volume to `atenet-egress` that merges every labelled bundle
into a single PEM file, and mount it into the `envoy` container:

```bash
kubectl --context kind-substrate -n ate-system patch deployment atenet-egress \
  --type=strategic -p "$(cat <<'EOF'
spec:
  template:
    spec:
      containers:
      - name: envoy
        volumeMounts:
        - name: egress-upstream-ca
          mountPath: /run/egress-upstream-ca
          readOnly: true
      volumes:
      - name: egress-upstream-ca
        projected:
          defaultMode: 0444
          sources:
          - clusterTrustBundle:
              signerName: vela.dev/egress-upstream
              labelSelector:
                matchLabels:
                  vela.dev/egress-upstream: "true"
              path: ca-bundle.crt
EOF
)"
```

The merged file is `/run/egress-upstream-ca/ca-bundle.crt`. See
[`patch-atenet-egress.yaml`](./patch-atenet-egress.yaml) for the same patch as
a file.

## 3. Point the upstream-validation SDS at the merged file

Set `trusted_ca` in the `sds-egress-upstream-validation.yaml` ConfigMap key to
the projected path. ConfigMap data is an opaque string, so edit the whole
document (merge patch replaces the key):

```bash
kubectl --context kind-substrate -n ate-system get configmap \
  sds-egress-upstream-validation -o jsonpath='{.data.sds-egress-upstream-validation\.yaml}' \
  > /tmp/sds-egress-upstream-validation.yaml
# In /tmp/sds-egress-upstream-validation.yaml set, for the upstream trust source:
#     trusted_ca:
#       filename: /run/egress-upstream-ca/ca-bundle.crt
# (or the equivalent path field for the CA source in your Substrate version).
kubectl --context kind-substrate -n ate-system create configmap \
  sds-egress-upstream-validation \
  --from-file=sds-egress-upstream-validation.yaml=/tmp/sds-egress-upstream-validation.yaml \
  --dry-run=client -o yaml | \
  kubectl --context kind-substrate -n ate-system apply -f -
```

Verify with:

```bash
kubectl --context kind-substrate -n ate-system rollout status deployment/atenet-egress
```

## 4. Token-endpoint CA (private-CA obo-proxy)

If the obo-proxy token exchange endpoint presents a private CA, Substrate
reserves the optional volume `atenet-token-exchange-ca`. Project it by name
(the ext-proc sidecar reads it once at startup):

```bash
kubectl --context kind-substrate apply -f - <<EOF
apiVersion: certificates.k8s.io/v1alpha1
kind: ClusterTrustBundle
metadata:
  name: atenet-token-exchange-ca
spec:
  signerName: vela.dev/token-exchange
  trustBundle: $(base64 -w0 < obo-proxy-ca.pem)
EOF
```

Create or rotate this bundle before the `atenet-egress` Deployment is applied,
then restart `atenet-egress` so ext-proc re-reads it at startup:

```bash
kubectl --context kind-substrate -n ate-system rollout restart deployment/atenet-egress
kubectl --context kind-substrate -n ate-system rollout status deployment/atenet-egress
```

## 5. Reapplying after a Substrate upgrade

`ate-setup deploy` may recreate the `atenet-egress` Deployment and its
ConfigMaps. After every Substrate upgrade, re-run steps 2–4 (the
ClusterTrustBundles from step 1 persist and do not need re-creation unless the
upgrade removed them).

## Verification

- Confirm the volume source and mount landed on the running pods:
  `kubectl -n ate-system get deploy atenet-egress -o yaml | grep -A15 egress-upstream-ca`.
- Trace an intercepted HTTPS request to a private-CA upstream: before the patch
  the gateway re-origination returns 503 on CA verification failure; after, the
  upstream receives the request.
- For token exchange, a failed exchange returns 403/503 (fail-closed) until the
  `atenet-token-exchange-ca` bundle covers the endpoint's CA.