#!/usr/bin/env bash
# Rotate the Vela control-plane admin token.
#
# Usage:
#   rotate-admin-token.sh [options]            # default: dry-run
#   rotate-admin-token.sh --apply [--print]    # rotate in the cluster
#
# Options:
#   --context CTX        kubectl context (default: kind-substrate)
#   --namespace NS       Kubernetes namespace (default: vela-control-plane)
#   --secret NAME        Secret holding `admin-token` (default: control-plane-secrets)
#   --deployment NAME    API deployment to restart (default: control-plane-api)
#   --dry-run            Generate a candidate and print fingerprint/length only
#                        (default; no cluster changes, plaintext never printed)
#   --apply              Patch the Secret and roll the API deployment
#   --print              With --apply, print the new plaintext token once
#   --verify             After --apply, port-forward the API Service and curl
#                        /readyz (default local port 18080)
#   --local-port PORT    Local port for --verify (default: 18080)
#   -h, --help           Show this help
#
# Behavior:
#   - Generates a 64-char hex token (openssl rand -hex 32; >= 32 chars).
#   - Never logs/writes the plaintext token unless --print is given; the patch
#     payload is passed to kubectl via stdin (not as a command-line argument).
#   - Updates Secret key `admin-token` in place, then restarts
#     deployment/control-plane-api so pods pick up the new env var.
#   - Old admin sessions are invalidated immediately: admin sessions bind
#     sha256(CONTROL_ADMIN_TOKEN) in vela.console_sessions.
#   - control-plane-relay/dispatcher/reconciler do not use the admin token and
#     do not need a restart.
#   - Console operators must log in again with the new token.
#
# Prerequisites: kubectl configured for the context, openssl, base64; curl
# only if --verify is used.
set -euo pipefail

CONTEXT="kind-substrate"
NAMESPACE="vela-control-plane"
SECRET="control-plane-secrets"
DEPLOYMENT="control-plane-api"
APPLY=0
PRINT=0
VERIFY=0
LOCAL_PORT=18080

usage() {
  cat <<'EOF'
Rotate the Vela control-plane admin token.

Usage:
  rotate-admin-token.sh [options]            # default: dry-run
  rotate-admin-token.sh --apply [--print]    # rotate in the cluster

Options:
  --context CTX        kubectl context (default: kind-substrate)
  --namespace NS       Kubernetes namespace (default: vela-control-plane)
  --secret NAME        Secret with `admin-token` key (default: control-plane-secrets)
  --deployment NAME    API deployment to restart (default: control-plane-api)
  --dry-run            Default; generate token, show length/fingerprint only
  --apply              Patch Secret and rollout-restart the API deployment
  --print              With --apply, print the new plaintext token once
  --verify             With --apply, check GET /readyz via local port-forward
  --local-port PORT    Local port for --verify (default: 18080)
  -h, --help           Show this help

Notes:
  - The new token is 64 hex chars (openssl rand -hex 32).
  - Existing admin browser sessions are invalidated immediately
    (sessions bind sha256(admin token)); old bearer admin token fails once the
    rollout finishes. Dispatch/reconciler/relay do not need restarts.
  - Console/admin users must log in again with the new token.
EOF
}

die() { echo "ERROR: $*" >&2; exit 1; }
log() { echo "==> $*"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --context)
      [[ $# -ge 2 ]] || die "--context requires a value"
      CONTEXT="$2"; shift 2 ;;
    --context=*) CONTEXT="${1#*=}"; shift ;;
    --namespace)
      [[ $# -ge 2 ]] || die "--namespace requires a value"
      NAMESPACE="$2"; shift 2 ;;
    --namespace=*) NAMESPACE="${1#*=}"; shift ;;
    --secret)
      [[ $# -ge 2 ]] || die "--secret requires a value"
      SECRET="$2"; shift 2 ;;
    --secret=*) SECRET="${1#*=}"; shift ;;
    --deployment)
      [[ $# -ge 2 ]] || die "--deployment requires a value"
      DEPLOYMENT="$2"; shift 2 ;;
    --deployment=*) DEPLOYMENT="${1#*=}"; shift ;;
    --dry-run) APPLY=0; shift ;;
    --apply) APPLY=1; shift ;;
    --print) PRINT=1; shift ;;
    --verify) VERIFY=1; shift ;;
    --local-port)
      [[ $# -ge 2 ]] || die "--local-port requires a value"
      LOCAL_PORT="$2"; shift 2 ;;
    --local-port=*) LOCAL_PORT="${1#*=}"; shift ;;
    --) shift; break ;;
    -*) echo "ERROR: unknown option: $1" >&2; usage >&2; exit 2 ;;
    *) die "unexpected argument: $1" ;;
  esac
done

[[ "$LOCAL_PORT" =~ ^[0-9]+$ ]] && (( LOCAL_PORT > 0 && LOCAL_PORT < 65536 )) || die "--local-port must be 1-65535"
command -v openssl >/dev/null 2>&1 || die "openssl not found in PATH"
command -v kubectl >/dev/null 2>&1 || die "kubectl not found in PATH"

NEW_TOKEN="$(openssl rand -hex 32)"
[[ ${#NEW_TOKEN} -ge 32 ]] || die "generated token is shorter than 32 characters"
FINGERPRINT="$(printf '%s' "$NEW_TOKEN" | openssl dgst -sha256 | awk '{print $NF}')"

if (( APPLY == 0 )); then
  echo "dry-run: would rotate admin token in secret ${SECRET} (namespace ${NAMESPACE}, context ${CONTEXT})"
  echo "new token length: ${#NEW_TOKEN}"
  echo "new token sha256 fingerprint: ${FINGERPRINT}"
  echo "would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} patch secret ${SECRET} --type=merge --patch-file /dev/stdin  (payload via stdin)"
  echo "would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} rollout restart deployment/${DEPLOYMENT}"
  echo "plaintext not displayed in dry-run; re-run with --apply (optionally --print)."
  exit 0
fi

# Ensure the Secret exists before changing anything.
kubectl --context "$CONTEXT" -n "$NAMESPACE" get secret "$SECRET" >/dev/null

log "updating key admin-token in secret ${SECRET} (namespace ${NAMESPACE})"
# Pass the patch payload on stdin so the token does not appear in the process
# argument list. The token (hex) is JSON-safe.
kubectl --context "$CONTEXT" -n "$NAMESPACE" patch secret "$SECRET" \
  --type=merge --patch-file /dev/stdin >/dev/null <<EOF
{"stringData":{"admin-token":"${NEW_TOKEN}"}}
EOF

log "restarting deployment/${DEPLOYMENT} to load the new token"
kubectl --context "$CONTEXT" -n "$NAMESPACE" rollout restart "deployment/${DEPLOYMENT}" >/dev/null
kubectl --context "$CONTEXT" -n "$NAMESPACE" rollout status "deployment/${DEPLOYMENT}" --timeout=180s

if (( VERIFY == 1 )); then
  command -v curl >/dev/null 2>&1 || die "curl not found in PATH (required for --verify)"
  log "verifying /readyz via local port-forward 127.0.0.1:${LOCAL_PORT} -> svc/control-plane:8080"
  kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward svc/control-plane "${LOCAL_PORT}:8080" \
    >/dev/null 2>&1 &
  PF_PID=$!
  PF_OK=0
  cleanup_pf() {
    kill "$PF_PID" >/dev/null 2>&1 || true
    wait "$PF_PID" >/dev/null 2>&1 || true
  }
  trap cleanup_pf EXIT
  for _ in $(seq 1 30); do
    if curl -fsS "http://127.0.0.1:${LOCAL_PORT}/readyz" >/dev/null 2>&1; then
      PF_OK=1
      break
    fi
    sleep 0.5
  done
  cleanup_pf
  trap - EXIT
  if (( PF_OK == 0 )); then
    die "readiness verification failed (could not curl /readyz via port-forward)"
  fi
  echo "verify: GET /readyz -> 200 OK"
fi

echo
echo "admin token rotated in secret ${SECRET}; deployment/${DEPLOYMENT} rolled out."
echo "new token length: ${#NEW_TOKEN}"
echo "new token sha256 fingerprint: ${FINGERPRINT}"
echo
echo "Important:"
echo "  - Existing admin browser sessions are invalidated immediately (admin"
echo "    sessions bind sha256(CONTROL_ADMIN_TOKEN))."
echo "  - The old bearer admin token stops working once old API pods are gone."
echo "  - control-plane-relay/dispatcher/reconciler do not use the admin token;"
echo "    no restart is needed for them."
echo "  - Console/admin users must log in again with the new token."
echo "  - Retrieve the token when needed with:"
echo "      kubectl --context ${CONTEXT} -n ${NAMESPACE} get secret ${SECRET} -o jsonpath='{.data.admin-token}' | base64 -d; echo"

if (( PRINT == 1 )); then
  echo
  echo "NEW ADMIN TOKEN (shown once, store securely): ${NEW_TOKEN}"
fi
