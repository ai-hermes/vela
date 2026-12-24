# Substrate egress upstream CA patch (Q22-4)

This directory patches a live Substrate (v1.1.0+) deployment so `atenet-egress`
trusts private CAs when it re-originates TLS to HTTPS egress destinations and
to the RFC 8693 token-exchange endpoint used by the 5.4 reference samples. For
background see `docs/reference-samples.md` §6 (Q22-4).

**These are patches to Substrate's own Deployment/ConfigMaps, not to Vela.**
They are re-applied the same way after every Substrate upgrade, because
`ate-setup deploy` may overwrite the Deployment and ConfigMaps.

> Resource names below were confirmed against Substrate v1.1.0 on vela-01:
> the Deployment is `atenet-egress` (with an `envoy` container); the upstream
> validation SDS config is the **key `sds-egress-upstream-validation.yaml`
> inside ConfigMap `atenet-egress`** (mounted into the envoy container under
> `/etc/envoy`), not a standalone ConfigMap. Confirm them against your install
> before applying (`kubectl -n ate-system get deploy,configmap`); the patch
> commands are idempotent but must target the real resource names.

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
deleting a labelled ClusterTrustBundle. Once step 3 has installed the
`watched_directory` setting below and `atenet-egress` has been restarted, envoy
observes the projected-file symlink swap and hot-reloads the CA bundle without a
restart. Without that setting (or before that first restart), a rollout restart
is required after changing CAs.

The lab cluster only enables `certificates.k8s.io/v1beta1`, and `trustBundle`
is literal PEM text (not base64). Because `signerName` is set, each object name
must start with the signer name's `/` replaced by `:` plus a trailing `:`
(e.g. `vela.dev:egress-upstream:...`).

Generate the system-roots bundle from the Debian node's CA bundle (or another
trusted `ca-certificates.crt`) and apply it as an inline PEM block:

```bash
sed 's/^/    /' /etc/ssl/certs/ca-certificates.crt > /tmp/system-roots.pem
kubectl --context kind-substrate apply -f - <<EOF
apiVersion: certificates.k8s.io/v1beta1
kind: ClusterTrustBundle
metadata:
  name: vela.dev:egress-upstream:system-roots
  labels:
    vela.dev/egress-upstream: "true"
spec:
  signerName: vela.dev/egress-upstream
  trustBundle: |
$(cat /tmp/system-roots.pem)
EOF
```

For each private CA (PEM, one or more certificates):

```bash
sed 's/^/    /' sample-service-ca.pem > /tmp/sample-ca.pem
kubectl --context kind-substrate apply -f - <<EOF
apiVersion: certificates.k8s.io/v1beta1
kind: ClusterTrustBundle
metadata:
  name: vela.dev:egress-upstream:sample-ca
  labels:
    vela.dev/egress-upstream: "true"
spec:
  signerName: vela.dev/egress-upstream
  trustBundle: |
$(cat /tmp/sample-ca.pem)
EOF
```

Reference copies of all objects, with clearly-marked placeholders, are in
[`cluster-trust-bundles.yaml`](./cluster-trust-bundles.yaml). You may instead
edit that file (replace each placeholder with the raw PEM block, indented under
the existing `trustBundle: |`) and run
`kubectl --context kind-substrate apply -f cluster-trust-bundles.yaml`.

## 2. Project the merged bundle into the envoy container

Add a projected volume to `atenet-egress` that merges every labelled bundle
into a single PEM file, and mount it into the `envoy` container. Apply the
strategic-merge fragment in [`patch-atenet-egress.yaml`](./patch-atenet-egress.yaml)
with `kubectl patch` (a fragment must not be applied with `kubectl apply`):

```bash
kubectl --context kind-substrate -n ate-system patch deployment atenet-egress \
  --type=strategic \
  --patch-file=runtime/deploy/substrate/egress-upstream-ca/patch-atenet-egress.yaml
```

(Or inline the same patch with `--patch "$(cat <<'EOF' ... EOF)"` as shown in
the file's header.) The merged file is
`/run/egress-upstream-ca/ca-bundle.crt`.

## 3. Point the upstream-validation SDS at the merged file

The SDS config lives in the **`sds-egress-upstream-validation.yaml` key of
ConfigMap `atenet-egress`** (mounted at `/etc/envoy`). Edit that single key and
write it back with a merge patch containing only that key, so the other keys
and their values (e.g. `envoy.yaml`) are preserved:

```bash
kubectl --context kind-substrate -n ate-system get cm atenet-egress \
  -o jsonpath='{.data.sds-egress-upstream-validation\.yaml}' \
  > /tmp/sds-egress-upstream-validation.yaml
# In /tmp/sds-egress-upstream-validation.yaml set, for the upstream trust
# source (exact v1.1.0 field names):
#     validation_context:
#       trusted_ca: { filename: /run/egress-upstream-ca/ca-bundle.crt }
#       watched_directory: { path: /run/egress-upstream-ca }
jq -n --rawfile doc /tmp/sds-egress-upstream-validation.yaml \
  '{data: {"sds-egress-upstream-validation.yaml": $doc}}' \
  > /tmp/sds-merge-patch.json
kubectl --context kind-substrate -n ate-system patch configmap atenet-egress \
  --type=merge --patch-file=/tmp/sds-merge-patch.json
```

If `jq` is unavailable, build the same merge patch by hand (only the
`data.sds-egress-upstream-validation.yaml` key) and pass it to
`kubectl patch configmap atenet-egress --type=merge --patch-file=...`.

The SDS config file itself is loaded via `path_config_source` without a
`watched_directory`, so **restart `atenet-egress` once** for this ConfigMap
change to take effect. After this restart, the new `watched_directory` above
hot-reloads subsequent `/run/egress-upstream-ca/ca-bundle.crt` changes:

```bash
kubectl --context kind-substrate -n ate-system rollout restart deployment/atenet-egress
kubectl --context kind-substrate -n ate-system rollout status deployment/atenet-egress
kubectl --context kind-substrate -n ate-system get configmap atenet-egress \
  -o jsonpath='{.data.sds-egress-upstream-validation\.yaml}' \
  | grep -A2 watched_directory
```

## 4. Token-endpoint CA (private-CA obo-proxy)

If the obo-proxy token exchange endpoint presents a private CA, Substrate's
`atenet-egress` Deployment already mounts the optional
`clusterTrustBundle` projection named `atenet-token-exchange-ca` (path
`ca.crt`). **No extra volume or patch is needed** — just create (or later
rotate) that one named ClusterTrustBundle, then restart `atenet-egress` so the
ext-proc sidecar re-reads it at startup. Because the bundle is selected by
exact name (not `signerName`), it must **not** set `spec.signerName`:

```bash
sed 's/^/    /' obo-proxy-ca.pem > /tmp/obo-proxy-ca.pem
kubectl --context kind-substrate apply -f - <<EOF
apiVersion: certificates.k8s.io/v1beta1
kind: ClusterTrustBundle
metadata:
  name: atenet-token-exchange-ca
spec:
  trustBundle: |
$(cat /tmp/obo-proxy-ca.pem)
EOF

kubectl --context kind-substrate -n ate-system rollout restart deployment/atenet-egress
kubectl --context kind-substrate -n ate-system rollout status deployment/atenet-egress
```

Restart `atenet-egress` again after every rotate of this bundle.

## 5. Reapplying after a Substrate upgrade

`ate-setup deploy` may recreate the `atenet-egress` Deployment and its
ConfigMaps. After every Substrate upgrade, re-run steps 2 and 3 (the
ClusterTrustBundles from steps 1 and 4 are cluster-scoped and persist, so they
do not need re-creation unless the upgrade removed them), then restart
`atenet-egress`:

```bash
kubectl --context kind-substrate -n ate-system rollout restart deployment/atenet-egress
kubectl --context kind-substrate -n ate-system rollout status deployment/atenet-egress
```

## Verification

- Confirm the volume source and mount landed on the running pods:
  `kubectl -n ate-system get deploy atenet-egress -o yaml | grep -A15 egress-upstream-ca`.
- Trace an intercepted HTTPS request to a private-CA upstream: before the patch
  the gateway re-origination returns 503 on CA verification failure; after, the
  upstream receives the request.
- For token exchange, a failed exchange returns 403/503 (fail-closed) until the
  `atenet-token-exchange-ca` bundle covers the endpoint's CA.