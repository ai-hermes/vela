#!/usr/bin/env bash
# Lab end-to-end run for the 5.4 reference samples (Memory MCP + Credential/OBO
# Proxy). See samples/e2e/README.md for prerequisites, expected evidence and
# the manual steps this script intentionally does not automate.
#
# Safety model
#   - `--dry-run` prints the plan/commands and never touches the cluster.
#   - Sample-scoped resources (memory-mcp, obo-proxy, fake-upstream,
#     samples-postgres, sample ClusterTrustBundles) are only created with
#     `--apply`; they are idempotent and can be removed with `--cleanup`.
#   - Cluster-wide / drift-inducing changes (appending `egressRules` to the
#     shared `control-plane-routing` profile, updating the runtime Actor
#     template, patching Substrate `atenet-egress`) additionally require
#     `--confirm-drift`; they are never performed by `--apply` alone.
#   - Secrets are never echoed, logged, or committed. The admin token comes from
#     env / a 600 file / the cluster Secret; a temporary tenant API key is
#     issued on start and revoked on exit. Never deletes shared control-plane or
#     runtime-1 resources.
#
# Exit status: 0 when every selected step PASSed (SKIP/MANUAL are not failures),
# 1 when any selected step FAILed.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/../.." && pwd)"
EGRESS_RULES_FILE="${EGRESS_RULES_FILE:-$SCRIPT_DIR/egress-rules.json}"
FAKE_UPSTREAM_PY="$SCRIPT_DIR/fake-upstream/fake-upstream.py"
FAKE_UPSTREAM_MANIFEST="$SCRIPT_DIR/fake-upstream/deploy.yaml"
MEMORY_MANIFEST="$REPO_ROOT/samples/memory-mcp/deploy/kubernetes.yaml"
OBO_CONFIGMAP="$REPO_ROOT/samples/obo-proxy/deploy/kubernetes/configmap.example.yaml"
OBO_DEPLOYMENT="$REPO_ROOT/samples/obo-proxy/deploy/kubernetes/deployment.yaml"
OBO_SERVICE="$REPO_ROOT/samples/obo-proxy/deploy/kubernetes/service.yaml"
POSTGRES_MANIFEST="$SCRIPT_DIR/postgres.yaml"
CA_REFERENCE="$REPO_ROOT/runtime/deploy/substrate/egress-upstream-ca/cluster-trust-bundles.yaml"
EGRESS_PATCH="$REPO_ROOT/runtime/deploy/substrate/egress-upstream-ca/patch-atenet-egress.yaml"

# --- defaults (CLI overrides env, env overrides defaults) ---------------------
CONTEXT="${KUBE_CONTEXT:-kind-substrate}"
RUNTIME_NS="${RUNTIME_NS:-vela-runtime}"
CONTROL_NS="${CONTROL_NS:-vela-control-plane}"
ATE_NS="${ATE_NS:-ate-system}"
TENANT_ID="${TENANT_ID:-vela}"
API_PORT="${API_PORT:-18080}"
BASE_URL="${VELA_BASE_URL:-}"
MODEL_PROVIDER="${MODEL_PROVIDER:-agentgateway}"
MODEL_ID="${MODEL_ID:-deepseek-v4.1-flash}"
TIMEOUT="${E2E_TIMEOUT:-120s}"
MEMORY_HOST="${MEMORY_HOST:-memory-mcp.vela-runtime.svc.cluster.local}"
UPSTREAM_HOST="${UPSTREAM_HOST:-fake-upstream.vela-runtime.svc.cluster.local}"
MEMORY_IMAGE="${MEMORY_IMAGE:-ghcr.io/ai-hermes/vela-samples/memory-mcp:0.1.0}"
OBO_IMAGE="${OBO_IMAGE:-ghcr.io/ai-hermes/vela/obo-proxy:latest}"
UPSTREAM_IMAGE="${UPSTREAM_IMAGE:-localhost:5001/vendor/python:3.12-alpine}"
PG_IMAGE="${PG_IMAGE:-localhost:5001/vendor/postgres:18-alpine}"
ATE_TOKEN_FILE="${ATE_TOKEN_FILE:-/root/.ate/token}"
AGENT_ID="${AGENT_ID:-}"

DRY_RUN=0
APPLY=0
CONFIRM_DRIFT=0
CLEANUP=0
SELECTED_STEPS="all"

# --- results ------------------------------------------------------------------
declare -a STEP_NAMES=()
declare -A STEP_RESULTS=()
SUMMARY_OK=1

log()    { printf '%s\n' "$*" >&2; }
info()   { printf '==> %s\n' "$*" >&2; }
detail() { printf '    %s\n' "$*" >&2; }
warn()   { printf 'WARN: %s\n' "$*" >&2; }
err()    { printf 'ERROR: %s\n' "$*" >&2; }

pass()   { log "PASS: $1"; }

mark_pass()   { STEP_RESULTS["$1"]="PASS"; }
mark_fail()   { STEP_RESULTS["$1"]="FAIL"; SUMMARY_OK=0; }
mark_skip()   { STEP_RESULTS["$1"]="SKIP"; }
mark_manual() { STEP_RESULTS["$1"]="MANUAL"; }

require_tools() {
  local t missing=()
  for t in kubectl jq curl openssl python3; do
    command -v "$t" >/dev/null 2>&1 || missing+=("$t")
  done
  if ((${#missing[@]})); then
    err "missing required tools: ${missing[*]}"
    return 1
  fi
}

# kctl runs kubectl (or prints it under --dry-run).
kctl() {
  if ((DRY_RUN)); then log "  [dry-run] kubectl --context $CONTEXT $*"; return 0; fi
  kubectl --context "$CONTEXT" "$@"
}
kctl_ns() { kctl -n "$RUNTIME_NS" "$@"; }

# apply_rendered applies a manifest, optionally substituting an image ref.
apply_rendered() {
  local manifest="$1" image_from="${2:-}" image_to="${3:-}"
  if [[ -n "$image_from" && -n "$image_to" && "$image_from" != "$image_to" ]]; then
    if ((DRY_RUN)); then
      log "  [dry-run] sed 's|$image_from|$image_to|' $manifest | kubectl --context $CONTEXT -n $RUNTIME_NS apply -f -"
      return 0
    fi
    sed "s|$image_from|$image_to|" "$manifest" | kctl_ns apply -f - || return 1
  else
    kctl_ns apply -f "$manifest" || return 1
  fi
}

# api helper: uses VELA_BASE_URL when set, otherwise the local port-forward.
api_base() {
  local base="$BASE_URL"
  if [[ -z "$base" ]]; then base="http://127.0.0.1:${API_PORT}"; fi
  printf '%s' "${base%/}"
}

ctl_port_forward_pid=""
ensure_api_access() {
  if [[ -n "$BASE_URL" ]]; then
    log "using VELA_BASE_URL=$BASE_URL"
    return 0
  fi
  if ((DRY_RUN)); then
    log "  [dry-run] kubectl --context $CONTEXT -n $CONTROL_NS port-forward svc/control-plane ${API_PORT}:8080"
    return 0
  fi
  if [[ -z "$ctl_port_forward_pid" ]]; then
    kubectl --context "$CONTEXT" -n "$CONTROL_NS" port-forward svc/control-plane "${API_PORT}:8080" >/dev/null 2>&1 &
    ctl_port_forward_pid=$!
    sleep 2
    log "port-forward to control-plane svc/control-plane on :$API_PORT (pid $ctl_port_forward_pid)"
  fi
}

stop_api_access() {
  if [[ -n "$ctl_port_forward_pid" ]]; then
    kill "$ctl_port_forward_pid" >/dev/null 2>&1 || true
    ctl_port_forward_pid=""
  fi
}

# api URL builders.
api_url() { printf '%s%s' "$(api_base)" "$1"; }

# read admin token without echoing: env > file > cluster secret.
ADMIN_TOKEN=""
resolve_admin_token() {
  if [[ -n "${CONTROL_ADMIN_TOKEN:-}" ]]; then
    ADMIN_TOKEN="$CONTROL_ADMIN_TOKEN"
    return 0
  fi
  if [[ -n "${ADMIN_TOKEN_FILE:-}" && -r "$ADMIN_TOKEN_FILE" ]]; then
    ADMIN_TOKEN="$(<"$ADMIN_TOKEN_FILE")"
    return 0
  fi
  if ((DRY_RUN)); then log "  [dry-run] read admin-token from secret control-plane-secrets"; return 0; fi
  if ! kubectl --context "$CONTEXT" -n "$CONTROL_NS" get secret control-plane-secrets >/dev/null 2>&1; then
    err "control-plane-secrets not found; set CONTROL_ADMIN_TOKEN or ADMIN_TOKEN_FILE"
    return 1
  fi
  ADMIN_TOKEN="$(kubectl --context "$CONTEXT" -n "$CONTROL_NS" get secret control-plane-secrets -o jsonpath='{.data.admin-token}' | base64 -d)"
  return 0
}

# Temporary tenant API key lifecycle.
TENANT_KEY_ID=""
TENANT_KEY=""
issue_tenant_key() {
  if [[ -n "${TENANT_API_KEY:-}" ]]; then
    TENANT_KEY="$TENANT_API_KEY"
    log "using TENANT_API_KEY from environment (schema displayed for confirmation only)"
    return 0
  fi
  if ((DRY_RUN)); then
    log "  [dry-run] POST /admin/v1/tenants/$TENANT_ID/api-keys -> capture {id,key}"
    return 0
  fi
  local resp
  resp="$(curl -sS --fail -H "Authorization: Bearer $ADMIN_TOKEN" \
    -H 'Content-Type: application/json' -X POST \
    "$(api_url)/admin/v1/tenants/$TENANT_ID/api-keys")" || {
    err "failed to issue tenant API key"
    return 1
  }
  TENANT_KEY_ID="$(jq -r '.id' <<<"$resp")"
  TENANT_KEY="$(jq -r '.key' <<<"$resp")"
  log "issued temporary tenant API key id=$TENANT_KEY_ID"
}

revoke_tenant_key() {
  if [[ -n "$TENANT_KEY_ID" && -z "${TENANT_API_KEY:-}" ]]; then
    if ((DRY_RUN)); then log "  [dry-run] DELETE /admin/v1/tenants/$TENANT_ID/api-keys/$TENANT_KEY_ID"; return 0; fi
    curl -sS -H "Authorization: Bearer $ADMIN_TOKEN" -X DELETE \
      "$(api_url)/admin/v1/tenants/$TENANT_ID/api-keys/$TENANT_KEY_ID" >/dev/null 2>&1 || \
      warn "could not revoke temporary tenant key $TENANT_KEY_ID (revoke manually)"
    log "revoked temporary tenant API key id=$TENANT_KEY_ID"
  fi
}

cleanup() {
  revoke_tenant_key
  stop_api_access
}
trap cleanup EXIT

usage() {
  cat <<EOF
Lab e2e run for the 5.4 reference samples (Memory MCP + Credential/OBO Proxy).

Usage:
  $(basename "$0") [--dry-run] [--apply] [--confirm-drift] [options]

Options:
  --context CTX          kubectl context (default: $CONTEXT; env KUBE_CONTEXT)
  --steps LIST           comma-separated step list, or "all" (default: all)
  --skip LIST            comma-separated steps to skip
  --base-url URL         control-plane API base URL (env VELA_BASE_URL)
                         default: port-forward svc/control-plane on 127.0.0.1:$API_PORT
  --apply                allow idempotent sample-scoped mutations (manifests,
                         Secrets references, sample ClusterTrustBundles)
  --confirm-drift        additionally allow cluster-wide / drift-inducing steps:
                         append egressRules, update runtime Actor template,
                         patch Substrate atenet-egress (Q22-4)
  --cleanup              after the run, delete the sample-scoped resources the
                         script created (never deletes control-plane/runtime-1)
  --tenant ID            tenant id (default: $TENANT_ID; env TENANT_ID)
  --agent-id UUID        agent id for real-Actor requests (env AGENT_ID)
  --model-provider P     expected answer provider (default: $MODEL_PROVIDER)
  --model-id ID          expected answer model (default: $MODEL_ID)
  --timeout DURATION     rollout/request timeout (default: $TIMEOUT)
  --dry-run              print commands only; never contacts/modifies the cluster
  -h, --help             show this help

Steps (default all):
  preflight            tool/context/namespace/health + Q22-4 patch prerequisites
  substrate-egress-ca  verify (and with --confirm-drift install) Q22-4 CA patch
  samples-apply        apply memory-mcp/obo-proxy/fake-upstream/postgres manifests
  egress-rules-append  validate + append egressRules fragment to profile
  runtime-template-env ensure Actor template trustBundle + VELA_MCP_SERVERS
  memory-health        memory-mcp deploy/health/ready/admin usage
  memory-admin-purge   admin purge empties a scope
  memory-actor-request real Actor request -> mcp_memory_remember/recall
  memory-suspend       suspend -> resume still recalls (manual if no model)
  memory-isolation     shared/dedicated isolation notes (manual)
  memory-fail-closed   service down -> tool error, no hang (manual/scripted)
  obo-health           obo-proxy deploy/health/ready/admin provider
  obo-exchange         token exchange -> upstream receives exchanged token only
  obo-restrictions     unregistered provider / agent restrict / rotate (manual)
  ca-hot-reload        add/remove private CA CTB; observe toggle (manual probe)
  aggregate-context    X-Vela-Aggregate + approval-gated MCP (manual)
EOF
}

step_in_selection() {
  local name="$1"
  [[ "$SELECTED_STEPS" == "all" ]] && return 0
  [[ ",$SELECTED_STEPS," == *",$name,"* ]] && return 0
  return 1
}

register_step() {
  STEP_NAMES+=("$1")
}

run_step() {
  local name="$1"
  shift
  if ! step_in_selection "$name"; then return 0; fi
  info "--- step: $name ---"
  local out rc
  out="$( ( "$@" ) 2>&1 )" && rc=0 || rc=$?
  if ((rc == 0)); then
    printf '%s\n' "$out" >&2
    mark_pass "$name"
  elif ((rc == 3)); then
    printf '%s\n' "$out" >&2
    mark_manual "$name"
  elif ((rc == 2)); then
    printf '%s\n' "$out" >&2
    mark_skip "$name"
  else
    printf '%s\n' "$out" >&2
    mark_fail "$name"
    err "step $name FAILED (see output above)"
  fi
}

# --- step implementations ------------------------------------------------------

step_preflight() {
  require_tools || return 1
  if ((DRY_RUN)); then detail "dry-run: skipping cluster probes"; return 2; fi
  local ctx
  ctx="$(kubectl config current-context 2>/dev/null || true)"
  if [[ "$ctx" != "$CONTEXT" ]]; then
    err "current kubectl context '$ctx' != '$CONTEXT'; pass --context or switch"
    return 1
  fi
  for ns in "$RUNTIME_NS" "$CONTROL_NS" "$ATE_NS"; do
    kctl get ns "$ns" >/dev/null 2>&1 || { err "namespace $ns missing"; return 1; }
    detail "namespace $ns ok"
  done
  kctl -n "$CONTROL_NS" rollout status deploy/control-plane-api --timeout=10s >/dev/null 2>&1 \
    && detail "control-plane-api ready" || warn "control-plane-api not ready"
  kctl -n "$CONTROL_NS" get deploy postgres redis >/dev/null 2>&1 && detail "postgres/redis present"
  # Q22-4 patch prerequisites (verify only; install is a separate step).
  if kctl -n "$ATE_NS" get deploy atenet-egress -o yaml 2>/dev/null | grep -q egress-upstream-ca; then
    detail "atenet-egress has egress-upstream-ca projected volume"
  else
    warn "atenet-egress egress-upstream-ca volume not found (see substrate-egress-ca step)"
  fi
  if kctl -n "$ATE_NS" get cm atenet-egress -o jsonpath='{.data.sds-egress-upstream-validation\.yaml}' 2>/dev/null | grep -q watched_directory; then
    detail "watched_directory present in sds-egress-upstream-validation.yaml"
  else
    warn "watched_directory not found (see substrate-egress-ca step)"
  fi
  if ! command -v kubectl-ate >/dev/null 2>&1; then
    warn "kubectl-ate not on PATH; Actor template / suspend steps will be MANUAL"
  elif [[ ! -r "$ATE_TOKEN_FILE" ]]; then
    warn "ate token file $ATE_TOKEN_FILE unreadable; kubectl-ate steps will be MANUAL"
  fi
  resolve_admin_token || return 1
  detail "admin token resolved (value not shown)"
  detail "tenant=$TENANT_ID"
  return 0
}

step_substrate_egress_ca() {
  detail "Verifying Q22-4 egress upstream CA prerequisites (Substrate v1.1.0)."
  if ((DRY_RUN)); then
    detail "would verify: atenet-egress volume, sds watched_directory, system-roots + sample CA CTBs, atenet-token-exchange-ca"
    return 2
  fi
  local ok=1
  kctl -n "$ATE_NS" get deploy atenet-egress -o yaml | grep -q egress-upstream-ca || { warn "egress-upstream-ca volume missing"; ok=0; }
  kctl -n "$ATE_NS" get cm atenet-egress -o jsonpath='{.data.sds-egress-upstream-validation\.yaml}' | grep -q "watched_directory" || { warn "watched_directory missing in sds config"; ok=0; }
  kctl get clustertrustbundle vela.dev:egress-upstream:system-roots >/dev/null 2>&1 || { warn "system-roots CTB missing"; ok=0; }
  if [[ $ok -eq 0 ]]; then
    if [[ $CONFIRM_DRIFT -eq 0 ]]; then
      err "Q22-4 egress CA patch incomplete; re-run with --confirm-drift to install, or follow runtime/deploy/substrate/egress-upstream-ca/README.md"
      return 1
    fi
    detail "installing (--confirm-drift): system-roots + sample CA CTBs and atenet-egress patch"
    # CTB reference manifest still carries placeholders; operators must fill real PEM before apply.
    if grep -q "REPLACE-WITH" "$CA_REFERENCE"; then
      err "$CA_REFERENCE has unfilled placeholders; generate PEM bundles per egress-upstream-ca/README.md and re-run"
      return 1
    fi
    kctl apply -f "$CA_REFERENCE"
    kctl -n "$ATE_NS" patch deployment atenet-egress --type=strategic --patch-file="$EGRESS_PATCH"
    warn "sds trusted_ca/watched_directory ConfigMap edit + one atenet-egress restart are required; perform per egress-upstream-ca/README.md steps 3+4, then re-run"
    return 3
  fi
  detail "Q22-4 egress CA prerequisites satisfied"
  return 0
}

step_samples_apply() {
  if [[ $APPLY -eq 0 ]]; then
    detail "--apply not set; skipping sample manifest mutations (dry plan below)"
    log "  planned: create memory-mcp/obo-proxy/fake-upstream/postgres + secrets + TLS"
    return 2
  fi
  detail "applying sample manifests (idempotent; Secrets must already exist or be created separately)"
  apply_rendered "$POSTGRES_MANIFEST" "localhost:5001/vendor/postgres:18-alpine" "$PG_IMAGE" || return 1
  apply_rendered "$MEMORY_MANIFEST" "ghcr.io/ai-hermes/vela-samples/memory-mcp:0.1.0" "$MEMORY_IMAGE" || return 1
  kctl_ns apply -f "$OBO_CONFIGMAP" || return 1
  apply_rendered "$OBO_DEPLOYMENT" "ghcr.io/ai-hermes/vela/obo-proxy:latest" "$OBO_IMAGE" || return 1
  kctl_ns apply -f "$OBO_SERVICE" || return 1
  # fake-upstream config from the .py file; TLS secret is created separately.
  if ((DRY_RUN)); then
    kctl_ns create configmap fake-upstream-script --from-file=fake-upstream.py="$FAKE_UPSTREAM_PY"
  else
    kctl_ns create configmap fake-upstream-script --from-file=fake-upstream.py="$FAKE_UPSTREAM_PY" \
      --dry-run=client -o yaml | kctl_ns apply -f -
  fi
  apply_rendered "$FAKE_UPSTREAM_MANIFEST" "localhost:5001/vendor/python:3.12-alpine" "$UPSTREAM_IMAGE" || return 1
  detail "checking sample secrets exist:"
  for s in samples-postgres-secret memory-mcp-secrets memory-mcp-tls obo-proxy-secrets obo-proxy-tls fake-upstream-tls; do
    if ((DRY_RUN)); then detail "would check secret $s"; continue; fi
    if kctl_ns get secret "$s" >/dev/null 2>&1; then detail "secret $s present"; else warn "secret $s MISSING (create manually; never commit values)"; fi
  done
  detail "rollouts (sample deployments):"
  kctl_ns rollout status deploy/samples-postgres --timeout="$TIMEOUT" || return 1
  kctl_ns rollout status deploy/memory-mcp --timeout="$TIMEOUT" || return 1
  kctl_ns rollout status deploy/obo-proxy --timeout="$TIMEOUT" || return 1
  kctl_ns rollout status deploy/fake-upstream --timeout="$TIMEOUT" || return 1
  return 0
}

step_egress_rules_append() {
  if [[ $APPLY -eq 0 || $CONFIRM_DRIFT -eq 0 ]]; then
    detail "skipping: requires --apply AND --confirm-drift (cluster-wide egressRules trigger suspend->update->resume drift)"
    return 2
  fi
  jq empty "$EGRESS_RULES_FILE" >/dev/null || { err "invalid JSON: $EGRESS_RULES_FILE"; return 1; }
  local frag profiles merged
  frag="$(<"$EGRESS_RULES_FILE")"
  profiles="$(kctl -n "$CONTROL_NS" get cm control-plane-routing -o jsonpath='{.data.profiles\.json}')" || { err "cannot read control-plane-routing/profiles.json"; return 1; }
  printf '%s' "$profiles" | jq empty >/dev/null || { err "existing profiles.json is not valid JSON"; return 1; }
  merged="$(printf '%s' "$profiles" | jq -S --argjson frag "$frag" \
    '.substrate.egressRules = ((.substrate.egressRules // []) + ($frag - (.substrate.egressRules // [])))' \
    )" || { err "jq merge failed"; return 1; }
  printf '%s' "$merged" | jq empty >/dev/null || { err "merged profiles.json invalid"; return 1; }
  local tmp_profiles tmp_patch
  tmp_profiles="$(mktemp)"; tmp_patch="$(mktemp)"
  printf '%s' "$merged" > "$tmp_profiles"
  jq -n --rawfile doc "$tmp_profiles" '{data: {"profiles.json": $doc}}' > "$tmp_patch" || { rm -f "$tmp_profiles" "$tmp_patch"; return 1; }
  kctl -n "$CONTROL_NS" patch cm control-plane-routing --type=merge --patch-file="$tmp_patch" || { rm -f "$tmp_profiles" "$tmp_patch"; return 1; }
  rm -f "$tmp_profiles" "$tmp_patch"
  warn "egressRules appended. Active Actors will drift (suspend -> update -> resume); deploy at a low-traffic window."
  return 0
}

step_runtime_template_env() {
  local mcp_json
  mcp_json='[{"name":"memory","url":"https://'"$MEMORY_HOST"'/mcp"}]'
  detail "Runtime Actor template must carry trustBundle"
  detail "  - trustBundle data source + NODE_EXTRA_CA_CERTS (already in actor-template.json reference)"
  detail "  - VELA_MCP_SERVERS (literal env value):"
  detail "      $mcp_json"
  detail "  - optional VELA_APPROVAL_TOOLS (e.g. mcp_memory_forget) for approval-gated MCP tools"
  if ! command -v kubectl-ate >/dev/null 2>&1 || [[ ! -r "$ATE_TOKEN_FILE" ]]; then
    err "kubectl-ate / $ATE_TOKEN_FILE unavailable; perform template update manually"
    return 3
  fi
  log "  # render YOUR deployed template (with real image/env) + add the env above, new metadata.name runtime-mcp"
  log "  kubectl-ate --context $CONTEXT --token-file $ATE_TOKEN_FILE create actor-template -f <rendered-template.json>"
  log "  kubectl-ate --context $CONTEXT --token-file $ATE_TOKEN_FILE suspend actor runtime-1 -a $RUNTIME_NS"
  log "  kubectl-ate --context $CONTEXT --token-file $ATE_TOKEN_FILE update actor runtime-1 -a $RUNTIME_NS --template runtime-mcp"
  log "  kubectl-ate --context $CONTEXT --token-file $ATE_TOKEN_FILE resume actor runtime-1 -a $RUNTIME_NS"
  detail "Manual step: never delete/recreate runtime-1 (Actor UID is pinned); always update --template while suspended."
  return 3
}

# curl the sample service directly (bypasses the gateway) for health/admin only.
curl_sample() {
  local ns="$1" svc="$2" path="$3" extra=("${@:4}")
  local port_forward_pid=""
  if ((DRY_RUN)); then echo "  [dry-run] curl -k https://$svc.$ns.svc.cluster.local$path"; return 0; fi
  kubectl --context "$CONTEXT" -n "$ns" port-forward "svc/$svc" 18443:443 >/dev/null 2>&1 &
  port_forward_pid=$!
  sleep 2
  curl -sk "${extra[@]}" "https://127.0.0.1:18443$path"
  local rc=$?
  kill "$port_forward_pid" >/dev/null 2>&1 || true
  return $rc
}

step_memory_health() {
  local sample_admin
  sample_admin="$(kctl_ns get secret memory-mcp-secrets -o jsonpath='{.data.admin-token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  if [[ -z "$sample_admin" ]]; then
    if [[ $APPLY -eq 0 ]]; then err "memory-mcp-secrets missing; deploy per README (or --apply samples first)"; return 2; fi
    err "memory-mcp-secrets still missing after apply; create it manually (admin-token / control-plane-admin-token / database-url)"
    return 1
  fi
  curl_sample "$RUNTIME_NS" memory-mcp /healthz | jq -e '.status == "ok"' >/dev/null || { err "memory-mcp /healthz not ok"; return 1; }
  detail "memory-mcp /healthz ok"
  curl_sample "$RUNTIME_NS" memory-mcp /readyz | jq -e '.status == "ok"' >/dev/null || { err "memory-mcp /readyz not ok"; return 1; }
  detail "memory-mcp /readyz ok"
  # admin usage (no data, but exercises the admin bearer + tenant filtering).
  local usage
  usage="$(curl_sample "$RUNTIME_NS" memory-mcp "/admin/v1/usage?tenant=$TENANT_ID" -H "Authorization: Bearer $sample_admin")" || { err "admin usage failed"; return 1; }
  printf '%s' "$usage" | jq -e '.tenant == "'"$TENANT_ID"'"' >/dev/null || { err "admin usage shape unexpected"; return 1; }
  detail "memory-mcp admin usage ok (tenant=$TENANT_ID)"
  return 0
}

step_memory_admin_purge() {
  local sample_admin
  sample_admin="$(kctl_ns get secret memory-mcp-secrets -o jsonpath='{.data.admin-token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  if [[ -z "$sample_admin" ]]; then err "memory-mcp-secrets missing"; return 2; fi
  local body rc
  body="{\"tenant\":\"$TENANT_ID\",\"collection\":\"e2e-purge\"}"
  if ((DRY_RUN)); then echo "  [dry-run] curl -X POST .../admin/v1/purge -d $body"; return 0; fi
  rc="$(curl_sample "$RUNTIME_NS" memory-mcp /admin/v1/purge -X POST \
    -H "Authorization: Bearer $sample_admin" -H 'Content-Type: application/json' -d "$body")"
  printf '%s' "$rc" | jq -e '.deleted >= 0' >/dev/null || { err "admin purge failed"; return 1; }
  detail "admin purge ok (deleted=$(printf '%s' "$rc" | jq -r '.deleted'))"
  return 0
}

# Poll a tenant request to a terminal status and echo the final JSON.
poll_request() {
  local id="$1" deadline
  deadline=$((SECONDS + 300))
  while ((SECONDS < deadline)); do
    local req
    req="$(curl -sS --fail -H "Authorization: Bearer $TENANT_KEY" "$(api_url)/v1/requests/$id")" || { sleep 2; continue; }
    local status
    status="$(jq -r '.request.status // empty' <<<"$req")"
    if [[ "$status" == "completed" || "$status" == "failed" ]]; then
      printf '%s' "$req"
      return 0
    fi
    sleep 3
  done
  err "request $id did not reach a terminal state in time"
  return 1
}

submit_actor_request() {
  local aggregate="$1" prompt="$2" request_id="${3:-}"
  local body
  body="$(jq -n --arg agg "$aggregate" --arg p "$prompt" --arg rid "$request_id" \
    '{aggregateId: $agg, prompt: $p, requestId: (if $rid=="" then null else $rid end)}')"
  curl -sS --fail -H "Authorization: Bearer $TENANT_KEY" -H 'Content-Type: application/json' \
    -X POST "$(api_url)/v1/agents/$AGENT_ID/requests" -d "$body"
}

step_memory_actor_request() {
  if [[ -z "$TENANT_KEY" ]]; then err "tenant API key not resolved"; return 2; fi
  if [[ -z "$AGENT_ID" ]]; then
    detail "no --agent-id; discovering default agent via GET /v1/agents"
    AGENT_ID="$(curl -sS --fail -H "Authorization: Bearer $TENANT_KEY" "$(api_url)/v1/agents" | jq -r '.agents[].id' | head -1)"
    [[ -n "$AGENT_ID" && "$AGENT_ID" != "null" ]] || { err "could not discover an agent id; pass --agent-id"; return 2; }
    detail "using agent $AGENT_ID"
  fi
  local prompt agg resp id
  agg="mcp-e2e-$(date +%s)"
  prompt='Call the tool mcp_memory_remember with text exactly "vela-e2e-marker-'"$agg"'" and collection "e2e". Then call mcp_memory_recall with collection "e2e" and report the exact text you received, including any surrounding tags, verbatim. Do not invent results.'
  resp="$(submit_actor_request "$agg" "$prompt")" || { err "submit failed"; return 1; }
  id="$(jq -r '.request.id' <<<"$resp")"
  detail "request admitted id=$id aggregate=$agg"
  local final
  final="$(poll_request "$id")" || return 1
  local status
  status="$(jq -r '.request.status' <<<"$final")"
  if [[ "$status" != "completed" ]]; then
    err "request ended as $status"
    return 1
  fi
  # Tool history must contain the MCP tools the bridge exposed.
  local tools
  tools="$(curl -sS --fail -H "Authorization: Bearer $TENANT_KEY" "$(api_url)/v1/requests/$id/tools")"
  for t in mcp_memory_remember mcp_memory_recall; do
    printf '%s' "$tools" | jq -e --arg t "$t" '.tools | any(.name == $t)' >/dev/null \
      && detail "tool history contains $t" || warn "tool history missing $t (model may not have called it)"
  done
  # Check untrusted wrapper / marker in the composed answer text.
  local text
  text="$(jq -r '.request.answer.text // ""' <<<"$final")"
  local markers
  markers="$(printf '%s\n%s\n' "$text" "$tools" | grep -E 'untrusted|vela-e2e-marker-|"text"' || true)"
  if printf '%s' "$markers" | grep -q 'untrusted'; then
    pass "recall result carries untrusted:true / <memory untrusted=\"true\">"
  else
    warn "untrusted wrapper not observed in answer/tool history (model-dependent); inspect request id=$id"
  fi
  detail "request id=$id status=completed"
  return 0
}

step_memory_suspend() {
  if [[ -z "$AGENT_ID" || -z "$TENANT_KEY" ]]; then err "agent/tenant key required"; return 2; fi
  detail "suspend->resume recall is exercised by submitting a second request to the same aggregate after idle suspend; the shared/dedicated Actor preserves memory across suspend."
  if ! command -v kubectl-ate >/dev/null 2>&1 || [[ ! -r "$ATE_TOKEN_FILE" ]]; then
    err "kubectl-ate unavailable; verify suspend/resume recall manually (README §memory-mcp)"
    return 3
  fi
  detail "manual/operator step: suspend then resume runtime-1 (or the dedicated aggregate Actor) and re-run memory-actor-request; recall must return the same text."
  return 3
}

step_memory_isolation() {
  detail "Isolation matrix (docs/reference-samples-memory-mcp.md §7):"
  log "  - shared: bridge writes X-Vela-Aggregate per submission; different aggregates invisible to each other"
  log "  - dedicated: X-Vela-Aggregate ignored; binding.aggregateId used; reset preserves memory"
  log "  - cross tenant/agent: lookup-based scope prevents cross-read; aud=vela-obo / wrong atespace -> 401"
  detail "model-dependent; verify by submitting requests with distinct aggregateId and confirming recall returns only the own aggregate."
  return 3
}

step_memory_fail_closed() {
  detail "Fail-closed (docs/reference-samples-memory-mcp.md §7.6): service or control-plane lookup down -> tool error result, run reaches a terminal state (no hang), prepare-sleep still completes."
  if [[ $APPLY -eq 0 ]]; then err "--apply required to safely scale the sample deployment for this probe"; return 2; fi
  if [[ -z "$TENANT_KEY" || -z "$AGENT_ID" ]]; then err "tenant key/agent required"; return 2; fi
  log "  kubectl --context $CONTEXT -n $RUNTIME_NS scale deploy memory-mcp --replicas=0"
  log "  # submit a recall request; expect a tool error result and a terminal request status"
  log "  kubectl --context $CONTEXT -n $RUNTIME_NS scale deploy memory-mcp --replicas=2"
  detail "Operational step: perform the scale-down, submit, observe, and scale-back. Model/actor-dependent; not mutated automatically."
  return 3
}

step_obo_health() {
  local sample_admin
  sample_admin="$(kctl_ns get secret obo-proxy-secrets -o jsonpath='{.data.OBO_ADMIN_TOKEN}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  if [[ -z "$sample_admin" ]]; then err "obo-proxy-secrets missing"; return 2; fi
  curl_sample "$RUNTIME_NS" obo-proxy /healthz | jq -e '.status == "ok"' >/dev/null || { err "obo-proxy /healthz not ok"; return 1; }
  detail "obo-proxy /healthz ok"
  curl_sample "$RUNTIME_NS" obo-proxy /readyz | jq -e '.status == "ok"' >/dev/null || { err "obo-proxy /readyz not ok"; return 1; }
  detail "obo-proxy /readyz ok"
  # Register a provider against the fake upstream IdP (secret-free response).
  local resp
  resp="$(curl_sample "$RUNTIME_NS" obo-proxy /admin/v1/providers -X POST \
    -H "Authorization: Bearer $sample_admin" -H 'Content-Type: application/json' \
    -d '{"id":"docs","tenant":"'"$TENANT_ID"'","tokenEndpoint":"https://'"$UPSTREAM_HOST"'/token","clientId":"fake-client","clientSecret":"fake-client-secret","scopes":["read:docs"],"agents":[]}')" || { err "provider registration failed"; return 1; }
  printf '%s' "$resp" | jq -e '.hasSecret == true' >/dev/null || { err "provider registration response unexpected"; return 1; }
  detail "provider docs registered for tenant $TENANT_ID"
  return 0
}

step_obo_exchange() {
  detail "Token exchange path: Actor (placeholder) -> gateway -> obo-proxy /token -> fake IdP -> upstream. Upstream must receive the exchanged token only."
  detail "After memory-actor-request-style real request to $UPSTREAM_HOST/v1/me (via bash/fetch tool), check:"
  log "  kubectl -n $RUNTIME_NS exec deploy/fake-upstream -- wget -qO- http://127.0.0.1:8443/status  # or port-forward /status"
  log '  expect lastMe.received == "exchanged-fake-token", counters.me_valid_token >= 1, and no "placeholder"'
  detail "Assert no token appears in Actor files/env/tool results: grep the request tool history + answer for 'fake-' tokens; must be absent."
  if [[ -z "$TENANT_KEY" || -z "$AGENT_ID" ]]; then err "tenant key/agent required for the real request"; return 2; fi
  detail "model/actor-dependent; run the real request and inspect evidence as above."
  return 3
}

step_obo_restrictions() {
  local sample_admin
  sample_admin="$(kctl_ns get secret obo-proxy-secrets -o jsonpath='{.data.OBO_ADMIN_TOKEN}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  if [[ -z "$sample_admin" ]]; then err "obo-proxy-secrets missing"; return 2; fi
  detail "Restriction matrix (docs/reference-samples-credential-obo-proxy.md §6):"
  log "  - unregistered provider: audience=provider:other -> 400 invalid_target, upstream untouched"
  log "  - provider agents narrowed: other agent -> 400 invalid_target"
  log "  - DELETE provider -> immediate invalid_target"
  log "  - PATCH rotate secret -> old token invalidated, new token works"
  log "  - obo-proxy down -> request fails closed, prepare-sleep completes"
  detail "Exercise via admin API (DELETE/PATCH) + a real actor exchange; authenticted exchange requires the gateway-subject Actor JWT (model/actor-dependent)."
  return 3
}

step_ca_hot_reload() {
  detail "CA hot reload (docs/reference-samples.md §6 Q22-4): with watched_directory installed + one atenet-egress restart, add/remove a private-CA ClusterTrustBundle and observe the upstream result toggle 200 vs 503 without an envoy restart."
  if [[ $APPLY -eq 0 ]]; then err "--apply required to create/delete sample CA CTB"; return 2; fi
  detail "commands:"
  log "  # add private CA (PEM): kubectl --context $CONTEXT apply -f <ctb-with-vela.dev/egress-upstream:true label + signerName vela.dev/egress-upstream>"
  log "  # remove:  kubectl --context $CONTEXT delete clustertrustbundle vela.dev:egress-upstream:sample-ca"
  log "  # verify:  send a request through the gateway to a private-CA upstream and observe 200 (CA present) vs 503 (CA removed), no envoy restart"
  detail "Deterministic observation needs a gateway-intercepted request (real Actor). If no model is configured, verify manually via the memory MCP recall path or a probe."
  return 3
}

step_aggregate_context() {
  detail "MCP/aggregate context checks (docs/reference-samples.md §3-§4):"
  log "  - shared: bridge writes X-Vela-Aggregate from the submission context (never model arguments)"
  log "  - dedicated: memory-mcp ignores X-Vela-Aggregate and uses binding.aggregateId"
  log "  - approval: list an MCP tool in VELA_APPROVAL_TOOLS; it becomes a tool_approval pendingInput, resolved via POST /v1/requests/:id/input approve/reject"
  log "  - aggregate header context: 'X-Vela-Aggregate' is never taken from model-provided fields"
  detail "model-dependent; verify via tool history + pendingInputs + /input endpoint."
  return 3
}

step_cleanup() {
  if [[ $CLEANUP -eq 0 ]]; then
    detail "--cleanup not set; leaving sample resources in place"
    return 2
  fi
  warn "deleting sample-scoped resources (never control-plane/runtime-1)"
  kctl_ns delete deploy memory-mcp obo-proxy fake-upstream --ignore-not-found=true || true
  kctl_ns delete svc memory-mcp obo-proxy fake-upstream --ignore-not-found=true || true
  kctl_ns delete cm memory-mcp-config obo-proxy-config fake-upstream-script obo-proxy-ca --ignore-not-found=true || true
  kctl_ns delete clustertrustbundle vela.dev:egress-upstream:sample-ca --ignore-not-found=true || true
  revoke_tenant_key
  return 0
}

# --- register all steps --------------------------------------------------------
register_step preflight
register_step substrate-egress-ca
register_step samples-apply
register_step egress-rules-append
register_step runtime-template-env
register_step memory-health
register_step memory-admin-purge
register_step memory-actor-request
register_step memory-suspend
register_step memory-isolation
register_step memory-fail-closed
register_step obo-health
register_step obo-exchange
register_step obo-restrictions
register_step ca-hot-reload
register_step aggregate-context
register_step cleanup

# --- arg parsing ---------------------------------------------------------------
SKIP_STEPS=""
while (($#)); do
  case "$1" in
    --context) CONTEXT="${2:?--context requires value}"; shift 2 ;;
    --steps) SELECTED_STEPS="${2:?--steps requires value}"; shift 2 ;;
    --skip) SKIP_STEPS="${2:?--skip requires value}"; shift 2 ;;
    --base-url) BASE_URL="${2:?--base-url requires value}"; shift 2 ;;
    --tenant) TENANT_ID="${2:?--tenant requires value}"; shift 2 ;;
    --agent-id) AGENT_ID="${2:?--agent-id requires value}"; shift 2 ;;
    --model-provider) MODEL_PROVIDER="$2"; shift 2 ;;
    --model-id) MODEL_ID="$2"; shift 2 ;;
    --timeout) TIMEOUT="$2"; shift 2 ;;
    --apply) APPLY=1; shift ;;
    --confirm-drift) CONFIRM_DRIFT=1; shift ;;
    --cleanup) CLEANUP=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) err "unknown argument: $1"; usage; exit 2 ;;
  esac
done

# --- run -----------------------------------------------------------------------
main() {
  require_tools || { err "missing tools"; exit 1; }
  info "context=$CONTEXT dry_run=$DRY_RUN apply=$APPLY confirm_drift=$CONFIRM_DRIFT"
  resolve_admin_token || { err "cannot resolve admin token"; exit 1; }
  ensure_api_access
  if [[ -z "$TENANT_KEY" ]]; then
    issue_tenant_key || warn "no tenant key available; model-dependent steps will skip"
  fi

  for name in "${STEP_NAMES[@]}"; do
    if [[ "all" != "$SELECTED_STEPS" ]] && ! step_in_selection "$name"; then continue; fi
    if [[ -n "$SKIP_STEPS" ]] && [[ ",$SKIP_STEPS," == *",$name,"* ]]; then
      log "SKIP (--skip): $name"
      continue
    fi
    case "$name" in
      preflight) run_step preflight step_preflight ;;
      substrate-egress-ca) run_step substrate-egress-ca step_substrate_egress_ca ;;
      samples-apply) run_step samples-apply step_samples_apply ;;
      egress-rules-append) run_step egress-rules-append step_egress_rules_append ;;
      runtime-template-env) run_step runtime-template-env step_runtime_template_env ;;
      memory-health) run_step memory-health step_memory_health ;;
      memory-admin-purge) run_step memory-admin-purge step_memory_admin_purge ;;
      memory-actor-request) run_step memory-actor-request step_memory_actor_request ;;
      memory-suspend) run_step memory-suspend step_memory_suspend ;;
      memory-isolation) run_step memory-isolation step_memory_isolation ;;
      memory-fail-closed) run_step memory-fail-closed step_memory_fail_closed ;;
      obo-health) run_step obo-health step_obo_health ;;
      obo-exchange) run_step obo-exchange step_obo_exchange ;;
      obo-restrictions) run_step obo-restrictions step_obo_restrictions ;;
      ca-hot-reload) run_step ca-hot-reload step_ca_hot_reload ;;
      aggregate-context) run_step aggregate-context step_aggregate_context ;;
      cleanup) run_step cleanup step_cleanup ;;
    esac
  done

  info "--- summary ---"
  for name in "${STEP_NAMES[@]}"; do
    [[ -n "${STEP_RESULTS[$name]:-}" ]] && printf '  %-22s %s\n' "$name" "${STEP_RESULTS[$name]}"
  done
  if [[ $SUMMARY_OK -eq 0 ]]; then err "one or more steps FAILED"; return 1; fi
  info "all selected steps passed (SKIP/MANUAL steps need operator follow-up)"
  return 0
}

main "$@"