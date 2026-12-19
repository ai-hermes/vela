#!/usr/bin/env bash
# Generate a self-signed TLS certificate for the Vela gateway.
#
# Usage:
#   gen-self-signed-cert.sh [OUT_DIR] [--days N] [--force]
#
# Options:
#   OUT_DIR      Output directory (default: /root/workspace/vela-deploy/secrets/tls)
#   --days N     Certificate validity in days (default: 825)
#   --force      Overwrite existing tls.crt / tls.key in OUT_DIR
#   -h, --help   Show this help
#
# Outputs (OUT_DIR, chmod 700; umask 077):
#   tls.crt  mode 644, self-signed certificate (CN=vela.local)
#   tls.key  mode 600, RSA 2048 private key
#
# SANs:
#   vela.local, localhost, gateway,
#   gateway.vela-control-plane.svc,
#   gateway.vela-control-plane.svc.cluster.local,
#   *.vela-control-plane.svc.cluster.local, IP:127.0.0.1
#
# This script does NOT apply anything to Kubernetes. It prints the command to
# create/update the `vela-tls` Secret in namespace `vela-control-plane`.
# Never commit the generated key or cert.
#
# Prerequisites: openssl (1.1.1+ for -addext), bash.
set -euo pipefail

OUT_DIR="/root/workspace/vela-deploy/secrets/tls"
DAYS=825
FORCE=0

usage() {
  cat <<'EOF'
Generate a self-signed TLS certificate for the Vela gateway.

Usage:
  gen-self-signed-cert.sh [OUT_DIR] [--days N] [--force]

Options:
  OUT_DIR      Output directory (default: /root/workspace/vela-deploy/secrets/tls)
  --days N     Validity in days (default: 825)
  --force      Overwrite existing tls.crt / tls.key
  -h, --help   Show this help

Creates OUT_DIR/tls.crt (644) and OUT_DIR/tls.key (600, RSA 2048) with SANs:
  vela.local, localhost, gateway,
  gateway.vela-control-plane.svc,
  gateway.vela-control-plane.svc.cluster.local,
  *.vela-control-plane.svc.cluster.local, IP:127.0.0.1
Then prints the kubectl command to create/apply the `vela-tls` Secret.
The script does not apply anything to the cluster.
EOF
}

die() { echo "ERROR: $*" >&2; exit 1; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --days)
      [[ $# -ge 2 ]] || die "--days requires a value"
      DAYS="$2"; shift 2 ;;
    --days=*) DAYS="${1#*=}"; shift ;;
    --force) FORCE=1; shift ;;
    --) shift; break ;;
    -*) echo "ERROR: unknown option: $1" >&2; usage >&2; exit 2 ;;
    *)
      OUT_DIR="$1"; shift ;;
  esac
done

[[ "$DAYS" =~ ^[0-9]+$ ]] && (( DAYS > 0 )) || die "--days must be a positive integer"
command -v openssl >/dev/null 2>&1 || die "openssl not found in PATH"

CERT="$OUT_DIR/tls.crt"
KEY="$OUT_DIR/tls.key"

if [[ -e "$CERT" || -e "$KEY" ]] && (( FORCE == 0 )); then
  die "$CERT or $KEY already exists (use --force to overwrite, or choose another OUT_DIR)"
fi

umask 077
mkdir -p "$OUT_DIR"
chmod 700 "$OUT_DIR"

SAN="DNS:vela.local,DNS:localhost,DNS:gateway,DNS:gateway.vela-control-plane.svc,DNS:gateway.vela-control-plane.svc.cluster.local,DNS:*.vela-control-plane.svc.cluster.local,IP:127.0.0.1"

echo "==> generating self-signed certificate (${DAYS} days) in $OUT_DIR"
openssl req -x509 -newkey rsa:2048 -nodes -days "$DAYS" \
  -keyout "$KEY" \
  -out "$CERT" \
  -subj "/CN=vela.local" \
  -addext "subjectAltName=${SAN}" \
  -addext "basicConstraints=critical,CA:FALSE" \
  -addext "keyUsage=critical,digitalSignature,keyEncipherment" \
  -addext "extendedKeyUsage=serverAuth" \
  >/dev/null 2>&1

chmod 600 "$KEY"
chmod 644 "$CERT"

echo "==> certificate summary"
openssl x509 -in "$CERT" -noout -subject -issuer -dates -fingerprint -sha256
openssl x509 -in "$CERT" -noout -ext subjectAltName

cat <<EOF

==> next steps (not executed automatically):
# Create or update the vela-tls Secret in vela-control-plane (from wherever the files are):
kubectl --context kind-substrate -n vela-control-plane create secret tls vela-tls \\
  --cert="$CERT" --key="$KEY" \\
  --dry-run=client -o yaml | kubectl --context kind-substrate apply -f -

# If the gateway is already running, restart it to load the new certificate:
kubectl --context kind-substrate -n vela-control-plane rollout restart deployment/gateway
kubectl --context kind-substrate -n vela-control-plane rollout status deployment/gateway

# Verify over a port-forward (from a machine that has tls.crt):
#   kubectl --context kind-substrate -n vela-control-plane port-forward svc/gateway 8443:443
#   curl --cacert "$CERT" https://127.0.0.1:8443/healthz
#   curl --cacert "$CERT" https://127.0.0.1:8443/api/auth/session
EOF
