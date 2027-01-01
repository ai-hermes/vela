#!/usr/bin/env bash
# Lab end-to-end run for the 5.4 reference samples (Memory MCP + Credential/OBO
# Proxy). See samples/e2e/README.md for prerequisites, expected evidence and
# the manual steps this script intentionally does not automate.
#
# Safety model
#   - `--dry-run` prints the plan/commands and never touches the cluster.
#   - `--self-test` runs offline checks only (JSON/YAML/Python validation) and
#     never contacts the cluster.
#   - Sample-scoped resources (memory-mcp, obo-proxy, fake-upstream,
#     samples-postgres, sample ClusterTrustBundles) are only created with
#     `--apply`; they are idempotent and can be removed with `--cleanup`.
#   - Cluster-wide / drift-inducing changes (shared runtime-1 EgressPolicy via
#     kubectl-ate, control-plane `profiles.json` egressRules, runtime Actor
#     template env, Substrate `atenet-egress` Q22-4 patch) additionally require
#     `--confirm-drift`; they are never performed by `--apply` alone.
#   - Secrets are never echoed, logged, or committed. The admin token comes from
#     env / a 600 file / the cluster Secret; a temporary tenant API key is
#     issued on start and revoked on exit. Never deletes shared control-plane or
#     runtime-1 resources.
#
# Exit status
#   0 = every selected step PASSed
#   1 = one or more selected steps FAILed (or a usage/tool error)
#   4 = no hard failure, but the run is incomplete (a core acceptance check was
#       MANUAL/SKIP under `--apply`, or some selected steps were SKIP/MANUAL)
#   5 = SKIP-only run with no assertions attempted (all selected steps skipped)
#
# Each step returns 0 (PASS), 1 (FAIL), 4 (MANUAL/needs operator), or 5 (SKIP,
# gated out by missing flags/prerequisites). Core acceptance steps are the ones
# the runbook calls "acceptance criteria" (memory-actor-request, memory-suspend,
# memory-isolation, memory-fail-closed, obo-exchange, obo-restrictions,
# ca-hot-reload, aggregate-context); for those, MANUAL/SKIP is never a PASS.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/../.." && pwd)"
EGRESS_RULES_FILE="${EGRESS_RULES_FILE:-$SCRIPT_DIR/egress-rules.json}"
EGRESS_POLICY_REFERENCE="$REPO_ROOT/runtime/deploy/substrate/egress-policy.json"
FAKE_UPSTREAM_PY="$SCRIPT_DIR/fake-upstream/fake-upstream.py"
FAKE_UPSTREAM_MANIFEST="$SCRIPT_DIR/fake-upstream/deploy.yaml"
CP_TLS_PROXY_PY="$SCRIPT_DIR/cp-tls-proxy/proxy.py"
CP_TLS_PROXY_MANIFEST="$SCRIPT_DIR/cp-tls-proxy/deploy.yaml"
# Pinned manifest vendored from ai-hermes/vela-apps (see header for provenance).
MEMORY_MANIFEST="$SCRIPT_DIR/memory-mcp/deploy.yaml"
OBO_CONFIGMAP="${OBO_CONFIGMAP:-$REPO_ROOT/samples/obo-proxy/deploy/kubernetes/configmap.example.yaml}"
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
IMAGE_REGISTRY="${IMAGE_REGISTRY:-}"
IMAGE_PREFIX="${IMAGE_PREFIX:-}"
MEMORY_IMAGE="${MEMORY_IMAGE:-ghcr.io/ai-hermes/vela-apps/memory-mcp@sha256:c37519a83cb91ab7e808f735c0b8bae9829a09e6cb88f07fe4b320977dd7085a}"
OBO_IMAGE="${OBO_IMAGE:-ghcr.io/ai-hermes/vela-samples/obo-proxy:0.1.0}"
UPSTREAM_IMAGE="${UPSTREAM_IMAGE:-python:3.12-alpine}"
CP_TLS_PROXY_IMAGE="${CP_TLS_PROXY_IMAGE:-python:3.12-alpine}"
PG_IMAGE="${PG_IMAGE:-postgres:18-alpine}"
ATE_TOKEN_FILE="${ATE_TOKEN_FILE:-/root/.ate/token}"
AGENT_ID="${AGENT_ID:-}"
# Primary acceptance path: shared (default) updates runtime-1 in place;
# dedicated appends profile rules + adapter template + restarts control plane.
EGRESS_PATH="${EGRESS_PATH:-shared}"
# Template used as the source for the immutable MCP template clone (shared
# path). Empty => detected from the current runtime-1 Actor.
SRC_TEMPLATE="${SRC_TEMPLATE:-}"
NEW_TEMPLATE="${NEW_TEMPLATE:-runtime-mcp}"
VELA_APPROVAL_TOOLS="${VELA_APPROVAL_TOOLS:-}"
SAMPLE_CA_PEM_FILE="${SAMPLE_CA_PEM_FILE:-}"
SAMPLE_CA_CTB="${SAMPLE_CA_CTB:-vela.dev:egress-upstream:sample-ca}"
EVIDENCE_FILE="${EVIDENCE_FILE:-}"
# CA hot-reload convergence: how long to keep probing for the expected HTTP
# signal after a CTB add/remove before declaring the check failed. kubelet
# projected-volume sync + envoy hot reload can take ~1 minute.
CA_POLL_TIMEOUT="${CA_POLL_TIMEOUT:-120}"
CA_POLL_INTERVAL="${CA_POLL_INTERVAL:-5}"
# After the projected CA bundle file changes, give Envoy's SDS file watcher a
# moment to reload the validation context before forcing a new upstream
# connection (restarting the upstream pod breaks pooled TLS connections).
CA_RELOAD_SETTLE_SECONDS="${CA_RELOAD_SETTLE_SECONDS:-10}"
# Gateway token-exchange cache lifetime tracks the upstream token's expires_in.
# The fake upstream issues 5s tokens; wait 7s so cached tokens from a previous
# (allowed) exchange cannot mask an agent-restriction/delete rejection.
OBO_TOKEN_CACHE_WAIT="${OBO_TOKEN_CACHE_WAIT:-7}"

DRY_RUN=0
SELF_TEST=0
APPLY=0
CONFIRM_DRIFT=0
CLEANUP=0
ROLLBACK=0
SELECTED_STEPS="all"
SKIP_STEPS=""

# --- results ------------------------------------------------------------------
declare -a STEP_NAMES=()
declare -A STEP_RESULTS=()
declare -A EVIDENCE=()
EVIDENCE_LOG="${EVIDENCE_LOG:-$(mktemp)}"
SUMMARY_OK=1

CORE_STEPS=(memory-actor-request memory-suspend memory-isolation memory-fail-closed \
  obo-exchange obo-restrictions ca-hot-reload aggregate-context)

log()    { printf '%s\n' "$*" >&2; }
info()   { printf '==> %s\n' "$*" >&2; }
detail() { printf '    %s\n' "$*" >&2; }
warn()   { printf 'WARN: %s\n' "$*" >&2; }
err()    { printf 'ERROR: %s\n' "$*" >&2; }

pass()   { log "PASS: $*"; }
fail()   { err "FAIL: $*"; return 1; }
skipd()  { detail "SKIP: $*"; return 5; }
manual() { detail "MANUAL: $*"; return 4; }

mark_pass()   { STEP_RESULTS["$1"]="PASS"; }
mark_fail()   { STEP_RESULTS["$1"]="FAIL"; SUMMARY_OK=0; }
mark_skip()   { STEP_RESULTS["$1"]="SKIP"; }
mark_manual() { STEP_RESULTS["$1"]="MANUAL"; }

record_evidence() {
  # Steps execute inside a subshell (run_step), so an in-memory shell array
  # would not survive back to main. Append JSON lines to a shared temp file.
  jq -cn --arg k "$1" --arg v "${2:-}" '{key: $k, value: $v}' >> "$EVIDENCE_LOG"
}

# read_evidence KEY: read a previously written evidence value from --evidence-file
# (used by --rollback to recover the original template name recorded by --apply).
read_evidence() {
  local key="$1"
  if [[ -z "$EVIDENCE_FILE" || ! -r "$EVIDENCE_FILE" ]]; then return 0; fi
  jq -r --arg k "$key" '.evidence[$k] // empty' "$EVIDENCE_FILE" 2>/dev/null
}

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

require_ate() {
  if ! command -v kubectl-ate >/dev/null 2>&1; then
    err "kubectl-ate not on PATH (build from Substrate v1.1.0 source; see runtime/deploy/substrate/README.md)"
    return 1
  fi
  if [[ ! -r "$ATE_TOKEN_FILE" ]]; then
    err "ate token file $ATE_TOKEN_FILE unreadable; set ATE_TOKEN_FILE"
    return 1
  fi
  return 0
}

# kctl runs kubectl (or prints it under --dry-run).
kctl() {
  if ((DRY_RUN)); then log "  [dry-run] kubectl --context $CONTEXT $*"; return 0; fi
  kubectl --context "$CONTEXT" "$@"
}
kctl_ns() { kctl -n "$RUNTIME_NS" "$@"; }

# ate wraps kubectl-ate with the context/token file.
ate() {
  if ((DRY_RUN)); then log "  [dry-run] kubectl-ate --context $CONTEXT --token-file $ATE_TOKEN_FILE $*"; return 0; fi
  kubectl-ate --context "$CONTEXT" --token-file "$ATE_TOKEN_FILE" "$@"
}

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
    if ((DRY_RUN)); then log "  [dry-run] kubectl --context $CONTEXT -n $RUNTIME_NS apply -f $manifest"; return 0; fi
    kctl_ns apply -f "$manifest" || return 1
  fi
}

# --- control-plane API access -------------------------------------------------
api_base() {
  local base="$BASE_URL"
  if [[ -z "$base" ]]; then base="http://127.0.0.1:${API_PORT}"; fi
  printf '%s' "${base%/}"
}
api_url() { printf '%s%s' "$(api_base)" "${1:-}"; }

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
    # Poll until the port answers, up to 15s.
    local i
    for i in $(seq 1 15); do
      curl -sS -o /dev/null "$(api_base)/healthz" 2>/dev/null && { log "port-forward to control-plane on :$API_PORT ready (pid $ctl_port_forward_pid)"; return 0; }
      sleep 1
    done
    err "control-plane port-forward did not become ready"
    stop_api_access
    return 1
  fi
}

stop_api_access() {
  if [[ -n "$ctl_port_forward_pid" ]]; then
    kill "$ctl_port_forward_pid" >/dev/null 2>&1 || true
    wait "$ctl_port_forward_pid" 2>/dev/null || true
    ctl_port_forward_pid=""
  fi
}

# --- credentials --------------------------------------------------------------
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

TENANT_KEY_ID=""
TENANT_KEY=""
issue_tenant_key() {
  if [[ -n "${TENANT_API_KEY:-}" ]]; then
    TENANT_KEY="$TENANT_API_KEY"
    log "using TENANT_API_KEY from environment (value not shown)"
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
  rm -f "${EVIDENCE_LOG:-}"
}
trap cleanup EXIT

# --- sample-service port-forward + curl helper ---------------------------------
# curl_sample picks a free local port, port-forwards svc/NS to it, waits for the
# HTTPS endpoint to accept connections, runs curl and returns the body on stdout
# plus the HTTP status code in $CURL_HTTP_CODE. Returns curl's exit code.
CURL_HTTP_CODE=""
pick_free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
}

curl_sample() {
  # usage: curl_sample NS SVC PATH [curl args...]
  local ns="$1" svc="$2" path="$3"; shift 3
  if ((DRY_RUN)); then echo "  [dry-run] curl -k https://$svc.$ns.svc.cluster.local$path"; CURL_HTTP_CODE="200"; return 0; fi
  local port pid body code i rc
  port="$(pick_free_port)" || return 1
  body="$(mktemp)"
  code="$(mktemp)"
  kubectl --context "$CONTEXT" -n "$ns" port-forward "svc/$svc" "$port:443" >/dev/null 2>&1 &
  pid=$!
  rc=0
  # Wait until the forwarded TLS endpoint accepts connections (up to 30s).
  for i in $(seq 1 30); do
    if curl -sk -o /dev/null "https://127.0.0.1:$port$path" 2>/dev/null; then break; fi
    sleep 1
  done
  curl -sk -sS -o "$body" -w '%{http_code}' "https://127.0.0.1:$port$path" "${@}" >"$code" 2>/dev/null || rc=$?
  CURL_HTTP_CODE="$(<"$code")"
  cat "$body" 2>/dev/null || true
  kill "$pid" >/dev/null 2>&1 || true
  wait "$pid" 2>/dev/null || true
  rm -f "$body" "$code"
  return $rc
}

# --- request helpers ----------------------------------------------------------
poll_request() {
  local id="$1" deadline req status
  deadline=$((SECONDS + 300))
  while ((SECONDS < deadline)); do
    req="$(curl -sS --fail -H "Authorization: Bearer $TENANT_KEY" "$(api_url)/v1/requests/$id")" || { sleep 2; continue; }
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

# request_tools fetches the full tool history for a request (paginating with the
# opaque cursor) and prints a JSON array of ToolCallRecord objects.
request_tools() {
  local id="$1" cursor="" out nc tmp
  tmp="$(mktemp)"
  : > "$tmp"
  while :; do
    if [[ -z "$cursor" ]]; then
      out="$(curl -sS --fail -G -H "Authorization: Bearer $TENANT_KEY" \
        --data-urlencode "limit=200" "$(api_url)/v1/requests/$id/tools")" || { rm -f "$tmp"; return 1; }
    else
      out="$(curl -sS --fail -G -H "Authorization: Bearer $TENANT_KEY" \
        --data-urlencode "limit=200" --data-urlencode "cursor=$cursor" \
        "$(api_url)/v1/requests/$id/tools")" || { rm -f "$tmp"; return 1; }
    fi
    jq -c '.tools[]' <<<"$out" >> "$tmp" 2>/dev/null || true
    nc="$(jq -r '.nextCursor // empty' <<<"$out")"
    [[ -n "$nc" ]] || break
    cursor="$nc"
  done
  if [[ -s "$tmp" ]]; then jq -s '.' "$tmp"; else printf '[]'; fi
  rm -f "$tmp"
}

# tool_records_with NAME SUFFIX-match filter: print tools whose name starts with $1.
tool_result_text() {
  # usage: tool_result_text TOOLS_JSON TOOL_NAME -> joined output[].text
  jq -r --arg t "$2" '[.[] | select(.name == $t) | .output[]? | .text // empty] | join("\n")' <<<"$1"
}

discover_agent() {
  if [[ -n "$AGENT_ID" ]]; then return 0; fi
  detail "no --agent-id; discovering a default agent via GET /v1/agents"
  AGENT_ID="$(curl -sS --fail -H "Authorization: Bearer $TENANT_KEY" "$(api_url)/v1/agents" | jq -r '.agents[]?.id' | head -1)"
  [[ -n "$AGENT_ID" && "$AGENT_ID" != "null" ]] || { err "could not discover an agent id; pass --agent-id"; return 1; }
  detail "using agent $AGENT_ID"
  record_evidence "agent_id" "$AGENT_ID"
}

# require_request_context: tenant key + resolved agent.
require_request_context() {
  if ((DRY_RUN)); then detail "dry-run: would resolve agent + tenant key and submit real Actor requests"; return 5; fi
  if [[ -z "$TENANT_KEY" ]]; then err "tenant API key not resolved"; return 1; fi
  discover_agent || return 1
  return 0
}

# submit one remember of MARKER in AGGREGATE and assert the tool call happened
# without error. Prints the request id. Returns 1 on any hard failure.
submit_memory_remember() {
  local agg="$1" marker="$2"
  local resp id final status tools
  if ((DRY_RUN)); then detail "dry-run: would submit remember for $agg"; return 5; fi
  resp="$(submit_actor_request "$agg" \
    "Call the tool mcp_memory_remember with text exactly \"$marker\" and collection \"e2e\". Reply with only the tool result, verbatim. Do not invent results.")" || { err "submit remember failed for $agg"; return 1; }
  id="$(jq -r '.request.id' <<<"$resp")"
  final="$(poll_request "$id")" || return 1
  status="$(jq -r '.request.status' <<<"$final")"
  if [[ "$status" != "completed" ]]; then err "remember request for $agg ended as $status"; return 1; fi
  tools="$(request_tools "$id")" || { err "cannot fetch tools for $id"; return 1; }
  jq -e --arg t mcp_memory_remember '[.[] | select(.name == $t)] | length > 0' <<<"$tools" >/dev/null \
    || { err "remember tool call missing for $agg (request $id)"; fail "mcp_memory_remember was never called"; }
  jq -e --arg t mcp_memory_remember '[.[] | select(.name == $t and .isError == true)] | length == 0' <<<"$tools" >/dev/null \
    || { err "remember tool call errored for $agg (request $id)"; return 1; }
  record_evidence "remember_${agg}" "$id"
  printf '%s' "$id"
}

submit_memory_recall() {
  local agg="$1" marker="$2"
  local resp id final status tools out
  if ((DRY_RUN)); then detail "dry-run: would submit recall for $agg"; return 5; fi
  resp="$(submit_actor_request "$agg" \
    "Call the tool mcp_memory_recall with collection \"e2e\" and report the exact text you received, including any surrounding tags, verbatim. Do not invent results.")" || { err "submit recall failed for $agg"; return 1; }
  id="$(jq -r '.request.id' <<<"$resp")"
  final="$(poll_request "$id")" || return 1
  status="$(jq -r '.request.status' <<<"$final")"
  if [[ "$status" != "completed" ]]; then err "recall request for $agg ended as $status"; return 1; fi
  tools="$(request_tools "$id")" || { err "cannot fetch tools for $id"; return 1; }
  jq -e --arg t mcp_memory_recall '[.[] | select(.name == $t)] | length > 0' <<<"$tools" >/dev/null \
    || { err "recall tool call missing for $agg (request $id)"; fail "mcp_memory_recall was never called"; }
  jq -e --arg t mcp_memory_recall '[.[] | select(.name == $t and .isError == true)] | length == 0' <<<"$tools" >/dev/null \
    || { err "recall tool call errored for $agg (request $id)"; return 1; }
  out="$(tool_result_text "$tools" mcp_memory_recall)"
  printf '%s\n' "$out"
  record_evidence "recall_${agg}" "$id"
}

# memory_admin_usage fetches /admin/v1/usage for the tenant and prints JSON.
memory_admin_usage() {
  local sample_admin
  sample_admin="$(kctl_ns get secret memory-mcp-secrets -o jsonpath='{.data.admin-token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  [[ -n "$sample_admin" ]] || { err "memory-mcp-secrets missing"; return 1; }
  curl_sample "$RUNTIME_NS" memory-mcp "/admin/v1/usage?tenant=$TENANT_ID" -H "Authorization: Bearer $sample_admin"
}

# fake-upstream /status (unauthenticated).
upstream_status() {
  curl_sample "$RUNTIME_NS" fake-upstream /status
}
upstream_me_counter()   { upstream_status | jq -r '.counters.me // 0'; }
upstream_valid_counter() { upstream_status | jq -r '.counters.me_valid_token // 0'; }
upstream_placeholder_counter() { upstream_status | jq -r '.counters.me_placeholder // 0'; }

# submit an actor bash probe that curls UPSTREAM with the placeholder header and
# reports the HTTP status code; poll to terminal; return the request id.
submit_upstream_probe() {
  local agg="$1"
  local resp id cmd
  cmd="$(node_https_code_cmd "https://$UPSTREAM_HOST/v1/me" "vela-placeholder")"
  resp="$(submit_actor_request "$agg" \
    "Run this exact command with the bash tool and reply with only its stdout: $cmd")" || { err "submit upstream probe failed"; return 1; }
  id="$(jq -r '.request.id' <<<"$resp")"
  poll_request "$id" >/dev/null || return 1
  printf '%s' "$id"
}

# node_https_code_cmd URL [TOKEN]: build a node one-liner that GETs URL with
# TLS verification disabled on the Actor side and prints the HTTP status code.
# The runtime image has node (no curl); the gateway still validates the
# upstream certificate against its egress CA bundle.
node_https_code_cmd() {
  local url="$1" token="${2:-}" auth=""
  if [[ -n "$token" ]]; then auth=",headers:{Authorization:\"Bearer $token\"}"; fi
  printf "node -e 'const h=require(\"https\");h.get(\"%s\",{rejectUnauthorized:false%s},r=>{console.log(r.statusCode);r.resume()}).on(\"error\",e=>{console.error(e.message);process.exit(1)})'" "$url" "$auth"
}

# submit an actor bash probe that GETs MEMORY_HOST /healthz (private-CA,
# no auth needed) and reports the HTTP status code. Used by ca-hot-reload.
submit_ca_probe() {
  local agg="$1"
  local resp id cmd
  cmd="$(node_https_code_cmd "https://$MEMORY_HOST/healthz")"
  resp="$(submit_actor_request "$agg" \
    "Run this exact command with the bash tool and reply with only its stdout: $cmd")" || { err "submit CA probe failed"; return 1; }
  id="$(jq -r '.request.id' <<<"$resp")"
  poll_request "$id" >/dev/null || return 1
  printf '%s' "$id"
}

# assert_actor_http_status REQUESTS_ID SIGNAL: grep the bash tool output for SIGNAL
# (e.g. "200" or "503"); fails when the signal is absent.
assert_actor_http_status() {
  local id="$1" signal="$2" tools out
  tools="$(request_tools "$id")" || { err "cannot fetch tools for $id"; return 1; }
  jq -e --arg t bash '[.[] | select(.name == $t)] | length > 0' <<<"$tools" >/dev/null \
    || { err "bash tool not used by probe $id"; return 1; }
  out="$(tool_result_text "$tools" bash)"
  if printf '%s' "$out" | grep -q "$signal"; then
    detail "probe $id observed HTTP $signal (bash output contains it)"
    return 0
  fi
  err "probe $id did not observe HTTP $signal; bash output: $(printf '%s' "$out" | head -c 200)"
  return 1
}

# probe_ca_until SIGNAL LABEL: submit CA probes (real Actor bash curl of
# MEMORY_HOST /healthz) and poll the tool result until SIGNAL (e.g. 503 or 200)
# appears, or CA_POLL_TIMEOUT expires. kubelet projected-volume sync + envoy
# hot reload are not instant, so a single immediate probe is unreliable.
# Prints the last probe request id on success.
probe_ca_until() {
  local signal="$1" label="$2"
  local deadline attempt id
  deadline=$((SECONDS + CA_POLL_TIMEOUT))
  attempt=0
  while ((SECONDS < deadline)); do
    attempt=$((attempt + 1))
    id="$(submit_ca_probe "ca-${label}-${attempt}-$(date +%s)")" || { detail "CA probe submit failed (attempt $attempt); retrying"; sleep "$CA_POLL_INTERVAL"; continue; }
    if assert_actor_http_status "$id" "$signal"; then
      record_evidence "ca_probe_${label}" "$id"
      printf '%s' "$id"
      return 0
    fi
    detail "CA probe attempt $attempt did not yet observe HTTP $signal; sleeping ${CA_POLL_INTERVAL}s"
    sleep "$CA_POLL_INTERVAL"
  done
  err "CA probe did not observe HTTP $signal within ${CA_POLL_TIMEOUT}s (last request $id)"
  return 1
}

# --- CA hot-reload helpers ----------------------------------------------------
# Find a running atenet-egress pod (the envoy container mounts the projected
# upstream CA bundle at /run/egress-upstream-ca/ca-bundle.crt).
ca_atenet_pod() {
  kctl -n "$ATE_NS" get pods -o json \
    | jq -r '.items[] | select((.metadata.name | startswith("atenet-egress-")) and .status.phase == "Running") | .metadata.name' \
    | head -1
}

# ca_bundle_has_sample POD: true when the envoy CA bundle file currently
# contains the sample private CA (matched by a base64 line from the PEM).
ca_bundle_has_sample() {
  local pod="$1" b64
  b64="$(awk '!/^-----/ && NF {print; exit}' "$SAMPLE_CA_PEM_FILE")"
  [[ -n "$b64" ]] || return 1
  kctl -n "$ATE_NS" exec "$pod" -c envoy -- grep -q "$b64" /run/egress-upstream-ca/ca-bundle.crt 2>/dev/null
}

# ca_wait_bundle_state WANT: poll the projected bundle until it contains
# (WANT=present) or no longer contains (WANT=absent) the sample CA, bounded by
# CA_POLL_TIMEOUT. kubelet's ClusterTrustBundle projection sync is the slow part
# (can take ~1 minute); Envoy's file watcher reload follows shortly after.
ca_wait_bundle_state() {
  local want="$1" deadline pod has
  deadline=$((SECONDS + CA_POLL_TIMEOUT))
  while ((SECONDS < deadline)); do
    pod="$(ca_atenet_pod)"
    if [[ -n "$pod" ]]; then
      if ca_bundle_has_sample "$pod"; then has=present; else has=absent; fi
      if [[ "$has" == "$want" ]]; then
        detail "projected CA bundle is $want (observed in pod $pod)"
        return 0
      fi
      detail "projected CA bundle is still $has; waiting for $want"
    else
      detail "no running atenet-egress pod yet"
    fi
    sleep "$CA_POLL_INTERVAL"
  done
  err "projected CA bundle did not become $want within ${CA_POLL_TIMEOUT}s"
  return 1
}

# Restart the upstream memory-mcp deployment so Envoy cannot reuse an existing
# pooled upstream TLS connection established under the previous CA state. This
# does not restart or touch atenet-egress/envoy.
ca_refresh_upstream_connections() {
  kctl_ns rollout restart deploy/memory-mcp || return 1
  kctl_ns rollout status deploy/memory-mcp --timeout="$TIMEOUT" >/dev/null || return 1
}

# --- script usage -------------------------------------------------------------
usage() {
  cat <<EOF
Lab e2e run for the 5.4 reference samples (Memory MCP + Credential/OBO Proxy).

Usage:
  $(basename "$0") [--dry-run | --self-test] [--apply] [--confirm-drift] [options]

Modes:
  --dry-run              print commands only; never contacts/modifies the cluster
  --self-test            run offline checks only (JSON/YAML/Python validation)

Options:
  --context CTX          kubectl context (default: $CONTEXT; env KUBE_CONTEXT)
  --steps LIST           comma-separated step list, or "all" (default: all)
  --skip LIST            comma-separated steps to skip
  --base-url URL         control-plane API base URL (env VELA_BASE_URL)
  --path shared|dedicated
                         primary egress/template path (default: $EGRESS_PATH).
                         shared  -> update runtime-1 EgressPolicy+template in place
                         dedicated -> append profile egressRules + adapter template
                         + control-plane restart + dedicated Agent
  --apply                allow idempotent sample-scoped mutations
  --confirm-drift        additionally allow cluster-wide / drift-inducing steps
  --rollback             remove sample https rules (keep all other live rules) and
                         restore runtime-1 to its original template (shared) or
                         restore profiles.json adapterTemplates/egressRules (dedicated)
  --cleanup              delete sample-scoped resources created by this script
  --tenant ID            tenant id (default: $TENANT_ID)
  --agent-id UUID        agent id for real-Actor requests (env AGENT_ID)
  --src-template NAME    source ActorTemplate to clone into the MCP template;
                         on --rollback, the original template to restore when not
                         available from --evidence-file (dedicated default is
                         read from profiles.json adapterTemplates[pi-durable])
  --new-template NAME    new immutable template name (default: $NEW_TEMPLATE)
  --sample-ca-pem PATH   PEM file for the sample CA ClusterTrustBundle (ca-hot-reload)
  --evidence-file PATH   write a JSON summary of evidence (request ids, counters)
  --ca-poll-timeout SEC  CA hot-reload convergence timeout (default: $CA_POLL_TIMEOUT)
  --timeout DURATION     rollout/request timeout (default: $TIMEOUT)
  -h, --help             show this help

Environment:
  IMAGE_REGISTRY / IMAGE_PREFIX  rewrite canonical/ghcr sample image refs
                                 (e.g. registry registry.example.com,
                                 prefix /container); explicit full refs win
  MEMORY_IMAGE / OBO_IMAGE / UPSTREAM_IMAGE / CP_TLS_PROXY_IMAGE / PG_IMAGE
                                 explicit full image overrides

Steps (default all):
  preflight            tool/context/namespace/health + Q22-4 patch prerequisites
  substrate-egress-ca  verify (and with --confirm-drift install) Q22-4 CA patch
  samples-apply        apply memory-mcp/obo-proxy/cp-tls-proxy/fake-upstream/postgres manifests
  egress-rules         shared: update runtime-1 EgressPolicy; dedicated: append
                       profile egressRules + control-plane restart
  runtime-template-env create immutable MCP template + repoint Actor/(adapter)
  memory-health        memory-mcp deploy/health/ready/admin usage
  memory-admin-purge   admin purge empties a scope
  memory-actor-request real Actor request -> mcp_memory_remember/recall + usage
  memory-suspend       suspend -> resume still recalls (deterministic)
  memory-isolation     two aggregates isolated (deterministic)
  memory-fail-closed   service down -> tool error, no hang (deterministic)
  obo-health           obo-proxy deploy/health/ready/admin provider
  obo-exchange         token exchange -> upstream receives exchanged token only
  obo-restrictions     unregistered provider / agent restrict / delete (deterministic)
  ca-hot-reload        remove/re-add private CA CTB -> 200/503 toggle (polled),
                       no restart
  aggregate-context    X-Vela-Aggregate + approval-gated MCP (deterministic)
  cleanup              remove sample-scoped resources (--cleanup)

Exit status: 0 all selected steps PASSed; 1 a step FAILed; 4 a core acceptance
check was MANUAL/SKIP under --apply, or some selected steps were SKIP/MANUAL
(lab run incomplete); 5 all selected steps skipped (no checks ran).
EOF
}

step_in_selection() {
  local name="$1"
  [[ "$SELECTED_STEPS" == "all" ]] && return 0
  [[ ",$SELECTED_STEPS," == *",$name,"* ]] && return 0
  return 1
}

register_step() { STEP_NAMES+=("$1"); }

# run_step runs the step in a subshell that re-enables errexit, so a bare
# failing command inside a step aborts it (FAIL) instead of continuing to a
# MANUAL/SKIP return. The parent disables errexit around the subshell so a
# non-zero step return is captured, not fatal to the harness.
run_step() {
  local name="$1"; shift
  if ! step_in_selection "$name"; then return 0; fi
  info "--- step: $name ---"
  local tmp rc
  tmp="$(mktemp)"
  set +e
  ( set -e; "$@" ) >"$tmp" 2>&1
  rc=$?
  set -e
  cat "$tmp" >&2
  rm -f "$tmp"
  case "$rc" in
    0) mark_pass "$name" ;;
    4) mark_manual "$name" ;;
    5) mark_skip "$name" ;;
    *) mark_fail "$name"; err "step $name FAILED (exit $rc)" ;;
  esac
}

# --- step implementations ------------------------------------------------------

step_preflight() {
  require_tools || return 1
  if ((DRY_RUN)); then detail "dry-run: skipping cluster probes"; return 5; fi
  # All kubectl calls pass --context explicitly, so the current context does not
  # need to match --context.
  for ns in "$RUNTIME_NS" "$CONTROL_NS" "$ATE_NS"; do
    kctl get ns "$ns" >/dev/null 2>&1 || { err "namespace $ns missing"; return 1; }
    detail "namespace $ns ok"
  done
  kctl -n "$CONTROL_NS" rollout status deploy/control-plane-api --timeout=10s >/dev/null 2>&1 \
    && detail "control-plane-api ready" || warn "control-plane-api not ready"
  # #108 changed the control-plane datastores to StatefulSets in some topologies.
  local found=0 res
  for res in statefulset/postgres statefulset/redis deploy/postgres deploy/redis; do
    if kctl -n "$CONTROL_NS" get "$res" >/dev/null 2>&1; then
      detail "$res present"
      found=1
    fi
  done
  ((found)) || warn "control-plane postgres/redis not found under deploy/ or statefulset/ names"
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
  require_ate && detail "kubectl-ate + token file ok" || warn "kubectl-ate unavailable; template/egress steps will skip"
  resolve_admin_token || return 1
  detail "admin token resolved (value not shown)"
  detail "tenant=$TENANT_ID path=$EGRESS_PATH"
  return 0
}

step_substrate_egress_ca() {
  detail "Verifying Q22-4 egress upstream CA prerequisites (Substrate v1.1.0)."
  if ((DRY_RUN)); then
    detail "would verify: atenet-egress volume, sds watched_directory, system-roots + sample CA CTBs"
    return 5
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
    detail "installing (--confirm-drift): CTBs + atenet-egress projected volume patch"
    if grep -q "REPLACE-WITH" "$CA_REFERENCE"; then
      err "$CA_REFERENCE has unfilled placeholders; generate PEM bundles per egress-upstream-ca/README.md and re-run"
      return 1
    fi
    kctl apply -f "$CA_REFERENCE" || { err "failed to apply ClusterTrustBundles"; return 1; }
    kctl -n "$ATE_NS" patch deployment atenet-egress --type=strategic --patch-file="$EGRESS_PATCH" \
      || { err "failed to patch atenet-egress"; return 1; }
    detail "ConfigMap sds trusted_ca/watched_directory edit + one atenet-egress restart are still required"
    detail "run the merged-patch + rollout restart from egress-upstream-ca/README.md steps 3, then re-run this step"
    return 4
  fi
  detail "Q22-4 egress CA prerequisites satisfied"
  return 0
}

# resolve_runtime_images rewrites canonical/ghcr sample image defaults with
# IMAGE_REGISTRY / IMAGE_PREFIX (same rules as scripts/image_refs.py).
resolve_runtime_images() {
  if [[ -z "$IMAGE_REGISTRY" && -z "$IMAGE_PREFIX" ]]; then return 0; fi
  local helper="$REPO_ROOT/scripts/image_refs.py"
  [[ -f "$helper" ]] || { err "missing image ref helper: $helper"; return 1; }
  local var ref
  for var in MEMORY_IMAGE OBO_IMAGE UPSTREAM_IMAGE CP_TLS_PROXY_IMAGE PG_IMAGE; do
    ref="${!var}"
    printf -v "$var" '%s' "$(python3 "$helper" --registry "$IMAGE_REGISTRY" --prefix "$IMAGE_PREFIX" --ref "$ref")" || return 1
  done
}

step_samples_apply() {
  if [[ $APPLY -eq 0 ]]; then
    detail "--apply not set; skipping sample manifest mutations"
    log "  planned: create memory-mcp/obo-proxy/fake-upstream/postgres + secrets + TLS"
    return 5
  fi
  detail "applying sample manifests (idempotent; Secrets/TLS must already exist)"
  apply_rendered "$POSTGRES_MANIFEST" "postgres:18-alpine" "$PG_IMAGE" || return 1
  apply_rendered "$MEMORY_MANIFEST" "ghcr.io/ai-hermes/vela-apps/memory-mcp:0.1.1" "$MEMORY_IMAGE" || return 1
  # The obo-proxy configmap.example.yaml carries a `control-plane.<domain>`
  # placeholder; applying it verbatim would make obo-proxy fail to reach the
  # control-plane lookup. Only apply when it has been customized (or a real
  # configmap was already created out of band).
  if grep -q '<domain>' "$OBO_CONFIGMAP" 2>/dev/null; then
    warn "OBO_CONFIGMAP $OBO_CONFIGMAP still has <domain> placeholder; skipping apply"
    warn "customize it (set OBO_CONTROL_PLANE_URL to the in-cluster control-plane URL) or pre-create obo-proxy-config"
  elif ((DRY_RUN)); then
    kctl_ns apply -f "$OBO_CONFIGMAP"
  else
    kctl_ns apply -f "$OBO_CONFIGMAP" || return 1
  fi
  apply_rendered "$OBO_DEPLOYMENT" "ghcr.io/ai-hermes/vela-samples/obo-proxy:0.1.0" "$OBO_IMAGE" || return 1
  if ((DRY_RUN)); then kctl_ns apply -f "$OBO_SERVICE"; else kctl_ns apply -f "$OBO_SERVICE" || return 1; fi
  # obo-proxy requires an https control-plane URL; in the lab the control-plane
  # Service is plain HTTP, so deploy the stdlib TLS termination proxy.
  if ((DRY_RUN)); then
    kctl_ns create configmap cp-tls-proxy --from-file=proxy.py="$CP_TLS_PROXY_PY"
  else
    kctl_ns create configmap cp-tls-proxy --from-file=proxy.py="$CP_TLS_PROXY_PY" \
      --dry-run=client -o yaml | kctl_ns apply -f - || return 1
  fi
  apply_rendered "$CP_TLS_PROXY_MANIFEST" "python:3.12-alpine" "$CP_TLS_PROXY_IMAGE" || return 1
  if ((DRY_RUN)); then
    kctl_ns create configmap fake-upstream-script --from-file=fake-upstream.py="$FAKE_UPSTREAM_PY"
  else
    kctl_ns create configmap fake-upstream-script --from-file=fake-upstream.py="$FAKE_UPSTREAM_PY" \
      --dry-run=client -o yaml | kctl_ns apply -f - || return 1
  fi
  apply_rendered "$FAKE_UPSTREAM_MANIFEST" "python:3.12-alpine" "$UPSTREAM_IMAGE" || return 1
  if ((!DRY_RUN)); then
    local s
    for s in samples-postgres-secret memory-mcp-secrets memory-mcp-tls obo-proxy-secrets obo-proxy-tls fake-upstream-tls cp-tls-proxy-tls; do
      if kctl_ns get secret "$s" >/dev/null 2>&1; then detail "secret $s present"; else warn "secret $s MISSING (create manually; never commit values)"; fi
    done
    for c in memory-mcp-ca obo-proxy-ca; do
      if kctl_ns get configmap "$c" >/dev/null 2>&1; then detail "configmap $c present"; else warn "configmap $c MISSING (create per samples/e2e/README.md §2/§4)"; fi
    done
  fi
  if ((DRY_RUN)); then
    detail "would rollout status deploy/samples-postgres|memory-mcp|obo-proxy|cp-tls-proxy|fake-upstream"
    return 0
  fi
  kctl_ns rollout status deploy/samples-postgres --timeout="$TIMEOUT" || return 1
  kctl_ns rollout status deploy/memory-mcp --timeout="$TIMEOUT" || return 1
  kctl_ns rollout status deploy/obo-proxy --timeout="$TIMEOUT" || return 1
  kctl_ns rollout status deploy/cp-tls-proxy --timeout="$TIMEOUT" || return 1
  kctl_ns rollout status deploy/fake-upstream --timeout="$TIMEOUT" || return 1
  return 0
}

# shared_egress_target LIVE_JSON MODE: build the runtime-1 EgressPolicy object.
# MODE=apply appends the sample https rules; MODE=rollback only removes rules
# whose http hostname matches a sample hostname. Both start from ALL live rules
# so unrelated tlsPassthrough / https rules are preserved (mirrors the dedicated
# profile path).
shared_egress_target() {
  local live="$1" mode="$2"
  if [[ "$mode" == "apply" ]]; then
    jq -n --argjson live "$live" --slurpfile sample "$EGRESS_RULES_FILE" \
      '{metadata: ($live.metadata | {atespace, name, uid, version}),
        rules: ([ $live.rules[] | select((.https // null) == null
            or (.https.hostnames[0] as $h
                | ([ $sample[0][].https.hostnames[0] ] | index($h) | not))) ] + $sample[0])}'
  else
    jq -n --argjson live "$live" --slurpfile sample "$EGRESS_RULES_FILE" \
      '{metadata: ($live.metadata | {atespace, name, uid, version}),
        rules: [ $live.rules[] | select((.https // null) == null
            or (.https.hostnames[0] as $h
                | ([ $sample[0][].https.hostnames[0] ] | index($h) | not))) ]}'
  fi
}

# shared path: read runtime-1 egress policy, remove sample-https rules then
# append the sample https rules (unrelated live rules preserved); write back
# with metadata preconditions via kubectl-ate update.
shared_egress_apply() {
  local live uid version target probe_tmp live_rules target_rules
  if ((DRY_RUN)); then
    log "  [dry-run] kubectl-ate get egress-policy runtime-1 -a $RUNTIME_NS -o json"
    log "  [dry-run] merge live rules (minus sample https rules) + sample https rules; kubectl-ate update egress-policy runtime-1 -a $RUNTIME_NS -f <merged>"
    return 0
  fi
  require_ate || return 1
  live="$(ate get egress-policy runtime-1 -a "$RUNTIME_NS" -o json)" || { err "cannot read runtime-1 egress policy"; return 1; }
  uid="$(jq -r '.metadata.uid // empty' <<<"$live")"
  version="$(jq -r '.metadata.version // empty' <<<"$live")"
  [[ -n "$uid" && -n "$version" ]] || { err "runtime-1 egress policy lacks uid/version"; return 1; }
  target="$(shared_egress_target "$live" apply)" || { err "jq merge of egress rules failed"; return 1; }
  jq empty <<<"$target" >/dev/null || { err "merged egress policy invalid"; return 1; }
  # Idempotency: skip the update when the merged rules already match live rules.
  live_rules="$(jq -c '.rules' <<<"$live")"
  target_rules="$(jq -c '.rules' <<<"$target")"
  if jq -en --argjson a "$live_rules" --argjson b "$target_rules" '$a == $b' >/dev/null; then
    detail "runtime-1 egress policy already carries the sample https rules; nothing to do"
    return 0
  fi
  probe_tmp="$(mktemp)"
  printf '%s' "$target" > "$probe_tmp"
  if ((DRY_RUN)); then log "  [dry-run] write merged egress policy to $probe_tmp then kubectl-ate update"; rm -f "$probe_tmp"; return 0; fi
  ate update egress-policy runtime-1 -a "$RUNTIME_NS" -f "$probe_tmp" \
    || { err "kubectl-ate update egress-policy runtime-1 failed"; rm -f "$probe_tmp"; return 1; }
  rm -f "$probe_tmp"
  record_evidence "shared_egress_updated" "true"
  detail "runtime-1 EgressPolicy updated: live rules (minus sample) + sample https rules"
  return 0
}

# dedicated path: append sample https rules to profiles.json + restart.
dedicated_profiles_apply() {
  if [[ $APPLY -eq 0 || $CONFIRM_DRIFT -eq 0 ]]; then
    detail "dedicated profile append requires --apply --confirm-drift"
    return 5
  fi
  jq empty "$EGRESS_RULES_FILE" >/dev/null || { err "invalid JSON: $EGRESS_RULES_FILE"; return 1; }
  local frag profiles merged tmp_profiles tmp_patch
  frag="$(<"$EGRESS_RULES_FILE")"
  profiles="$(kctl -n "$CONTROL_NS" get cm control-plane-routing -o jsonpath='{.data.profiles\.json}')" || { err "cannot read control-plane-routing/profiles.json"; return 1; }
  jq empty <<<"$profiles" >/dev/null || { err "existing profiles.json is not valid JSON"; return 1; }
  # Dedup: remove any https rule whose host matches a sample host, then append.
  merged="$(jq -S --argjson frag "$frag" \
    '.substrate.egressRules = (
        (.substrate.egressRules // [])
        | map(select((.https // null) == null
            or (.https.hostnames[0] as $h
                | ([ $frag[].https.hostnames[0] ] | index($h) | not))))
        + $frag
      )' <<<"$profiles")" || { err "jq merge failed"; return 1; }
  jq empty <<<"$merged" >/dev/null || { err "merged profiles.json invalid"; return 1; }
  tmp_profiles="$(mktemp)"; tmp_patch="$(mktemp)"
  printf '%s' "$merged" > "$tmp_profiles"
  jq -n --rawfile doc "$tmp_profiles" '{data: {"profiles.json": $doc}}' > "$tmp_patch" || { rm -f "$tmp_profiles" "$tmp_patch"; return 1; }
  if ((DRY_RUN)); then log "  [dry-run] patch cm control-plane-routing profiles.json + restart api/dispatcher/reconciler"; rm -f "$tmp_profiles" "$tmp_patch"; return 0; fi
  kctl -n "$CONTROL_NS" patch cm control-plane-routing --type=merge --patch-file="$tmp_patch" || { rm -f "$tmp_profiles" "$tmp_patch"; return 1; }
  rm -f "$tmp_profiles" "$tmp_patch"
  warn "egressRules appended to profile; active dedicated Actors will drift (suspend -> update -> resume)."
  detail "restarting control-plane (profiles are loaded at startup)"
  kctl -n "$CONTROL_NS" rollout restart deploy/control-plane-api deploy/control-plane-dispatcher deploy/control-plane-reconciler || return 1
  kctl -n "$CONTROL_NS" rollout status deploy/control-plane-api --timeout="$TIMEOUT" || return 1
  kctl -n "$CONTROL_NS" rollout status deploy/control-plane-dispatcher --timeout="$TIMEOUT" || return 1
  kctl -n "$CONTROL_NS" rollout status deploy/control-plane-reconciler --timeout="$TIMEOUT" || return 1
  record_evidence "dedicated_profile_appended" "true"
  return 0
}

step_egress_rules() {
  case "$EGRESS_PATH" in
    shared)
      if [[ $APPLY -eq 0 || $CONFIRM_DRIFT -eq 0 ]]; then
        detail "shared path requires --apply --confirm-drift (updates runtime-1 EgressPolicy)"
        return 5
      fi
      shared_egress_apply || return 1
      ;;
    dedicated)
      dedicated_profiles_apply || return $?
      ;;
    *)
      err "unknown --path $EGRESS_PATH (shared|dedicated)"; return 1 ;;
  esac
  return 0
}

# detect the ActorTemplate runtime-1 currently references.
detect_src_template() {
  local actor templ
  actor="$(ate get actor runtime-1 -a "$RUNTIME_NS" -o json)" || { err "cannot read runtime-1 actor"; return 1; }
  templ="$(jq -r '.actorTemplate.name // .actor_template.name // empty' <<<"$actor")"
  [[ -n "$templ" && "$templ" != "null" ]] || { err "cannot detect runtime-1 template; set --src-template"; return 1; }
  printf '%s' "$templ"
}

# detect the ActorTemplate used for pi-durable dedicated Actors, from the live
# profile adapterTemplates (falling back to the legacy actorTemplate field).
detect_pi_durable_template() {
  local profiles templ
  profiles="$(kctl -n "$CONTROL_NS" get cm control-plane-routing -o jsonpath='{.data.profiles\.json}')" \
    || { err "cannot read control-plane-routing/profiles.json"; return 1; }
  templ="$(jq -r '.substrate.adapterTemplates["pi-durable"] // .substrate.actorTemplate // empty' <<<"$profiles")"
  [[ -n "$templ" && "$templ" != "null" ]] || { err "cannot determine pi-durable source template; set --src-template"; return 1; }
  printf '%s' "$templ"
}

# is_mcp_template NAME: true when the ActorTemplate exists and carries the
# MCP bridge env (i.e. it is a template created by this script, not the
# pre-MCP baseline that --rollback should restore).
is_mcp_template() {
  local name="$1" tpl
  [[ -n "$name" && "$name" != "null" ]] || return 1
  tpl="$(ate get actor-template "$name" -a "$RUNTIME_NS" -o json 2>/dev/null)" || return 1
  jq -e 'any(.containers[]?.env[]?; .name == "VELA_MCP_SERVERS")' <<<"$tpl" >/dev/null 2>&1
}

# profile_actor_template: the baseline actorTemplate from the live control-plane
# routing profile (runtime-v20 in the lab). Used as a fallback when the Actor
# has already been repointed to an MCP template and evidence is missing/stale.
profile_actor_template() {
  local profiles
  profiles="$(kctl -n "$CONTROL_NS" get cm control-plane-routing -o jsonpath='{.data.profiles\.json}' 2>/dev/null)" || return 0
  jq -r '.substrate.actorTemplate // empty' <<<"$profiles" 2>/dev/null || true
}

# resolve_shared_original_template: return the baseline (non-MCP) template that
# --rollback must restore. Never overwrite a previously recorded original with
# the current MCP template on a re-run: prefer existing evidence, then the
# current Actor template if it is not an MCP template, then the profile baseline.
resolve_shared_original_template() {
  local ev cur prof
  ev="$(read_evidence original_template)"
  if [[ -n "$ev" && "$ev" != "null" ]] && ! is_mcp_template "$ev"; then
    printf '%s' "$ev"
    return 0
  fi
  cur="$(detect_src_template 2>/dev/null || true)"
  if [[ -n "$cur" && "$cur" != "null" ]] && ! is_mcp_template "$cur"; then
    printf '%s' "$cur"
    return 0
  fi
  prof="$(profile_actor_template)"
  if [[ -n "$prof" && "$prof" != "null" ]]; then
    printf '%s' "$prof"
    return 0
  fi
  if [[ -n "$cur" && "$cur" != "null" ]]; then
    printf '%s' "$cur"
  fi
}

# Clone an immutable MCP template with the selected Agent's binding identity.
create_mcp_template() {
  local src="$1" new_name="$2" mcp_json cur newjson tmpf existing
  if ((DRY_RUN)); then
    log "  [dry-run] kubectl-ate get actor-template $src -a $RUNTIME_NS -o json"
    log "  [dry-run] clone to $new_name with MCP config and tenant/Agent identity"
    printf '%s' "$new_name"
    return 0
  fi
  mcp_json="$(jq -cn --arg url "https://$MEMORY_HOST/mcp" '[{name:"memory",url:$url}]')"
  cur="$(ate get actor-template "$src" -a "$RUNTIME_NS" -o json)" || { err "cannot read source template $src"; return 1; }
  # Clone + rename, drop all server-managed metadata/status so the create does
  # not submit uid/version/resourceVersion/status/etc. (immutable templates are
  # created fresh under the new name). Volumes must stay identical to the
  # source: Substrate refuses to repoint an Actor when template volumes differ.
  newjson="$(jq -c --arg name "$new_name" --argjson mcp "$mcp_json" \
    --arg approval "${VELA_APPROVAL_TOOLS:-}" --arg tenant "$TENANT_ID" --arg agent "$AGENT_ID" \
    '.metadata.name = $name
     | del(.status)
     | del(.metadata.uid, .metadata.version, .metadata.resourceVersion,
           .metadata.creationTimestamp, .metadata.createTime, .metadata.updateTime,
           .metadata.deleteTime, .metadata.generation, .metadata.managedFields,
           .metadata.selfLink, .metadata.deletionTimestamp,
           .metadata.deletionGracePeriodSeconds, .metadata.ownerReferences,
           .metadata.finalizers)
     | .containers[].env |= ([ .[]? | select(.name != "VELA_MCP_SERVERS" and .name != "VELA_APPROVAL_TOOLS"
           and .name != "VELA_TENANT_ID" and .name != "VELA_AGENT_ID") ]
         + [ {name:"VELA_MCP_SERVERS", value: ($mcp | tostring)},
             {name:"VELA_TENANT_ID", value: $tenant},
             {name:"VELA_AGENT_ID", value: $agent} ]
         + (if $approval != "" then [ {name:"VELA_APPROVAL_TOOLS", value: $approval} ] else [] end))' \
    <<<"$cur")" || { err "jq template transform failed"; return 1; }
  jq empty <<<"$newjson" >/dev/null || { err "transformed template JSON invalid"; return 1; }
  tmpf="$(mktemp)"
  printf '%s' "$newjson" > "$tmpf"
  if ((DRY_RUN)); then log "  [dry-run] kubectl-ate create actor-template -f $tmpf (name $new_name)"; rm -f "$tmpf"; return 0; fi
  if ate create actor-template -f "$tmpf" >/dev/null 2>&1; then
    detail "created immutable template $new_name"
  elif existing="$(ate get actor-template "$new_name" -a "$RUNTIME_NS" -o json 2>/dev/null)"; then
    if ! jq -e --arg tenant "$TENANT_ID" --arg agent "$AGENT_ID" '
      (.containers | length) > 0 and all(.containers[];
        [.env[]? | select(.name == "VELA_TENANT_ID") | .value] == [$tenant] and
        [.env[]? | select(.name == "VELA_AGENT_ID") | .value] == [$agent])
    ' <<<"$existing" >/dev/null; then
      err "template $new_name has a different or missing tenant/Agent identity; choose a fresh --new-template name"
      rm -f "$tmpf"
      return 1
    fi
    detail "template $new_name already exists (idempotent)"
  else
    err "failed to create actor-template $new_name"; rm -f "$tmpf"; return 1
  fi
  rm -f "$tmpf"
  printf '%s' "$new_name"
}

shared_template_repoint() {
  local src newt orig
  if ((DRY_RUN)); then
    log "  [dry-run] detect runtime-1 template -> clone MCP template -> suspend/update/resume runtime-1"
    return 0
  fi
  src="${SRC_TEMPLATE:-$(detect_src_template)}" || return 1
  orig="$(resolve_shared_original_template)" || orig=""
  [[ -n "$orig" ]] || orig="$src"
  newt="$(create_mcp_template "$src" "$NEW_TEMPLATE")" || return 1
  ate suspend actor runtime-1 -a "$RUNTIME_NS" || { err "suspend runtime-1 failed"; return 1; }
  ate update actor runtime-1 -a "$RUNTIME_NS" --template "$newt" || { err "update actor runtime-1 --template $newt failed"; return 1; }
  ate resume actor runtime-1 -a "$RUNTIME_NS" || { err "resume runtime-1 failed"; return 1; }
  detail "runtime-1 repointed to $newt (suspend->update->resume); Actor UID preserved"
  record_evidence "original_template" "$orig"
  record_evidence "template" "$newt"
}

dedicated_adapter_templates() {
  local newt src profiles orig_pi orig_actor merged tmp_profiles tmp_patch
  if ((DRY_RUN)); then
    log "  [dry-run] read profiles.json adapterTemplates[pi-durable] -> clone MCP template -> patch adapterTemplates + restart control-plane"
    return 0
  fi
  src="${SRC_TEMPLATE:-$(detect_pi_durable_template)}" || return 1
  [[ -n "$src" && "$src" != "null" ]] || { err "cannot determine pi-durable source template; set --src-template"; return 1; }
  newt="$(create_mcp_template "$src" "$NEW_TEMPLATE")" || return 1
  profiles="$(kctl -n "$CONTROL_NS" get cm control-plane-routing -o jsonpath='{.data.profiles\.json}')" || return 1
  orig_pi="$(jq -r '.substrate.adapterTemplates["pi-durable"] // empty' <<<"$profiles")"
  orig_actor="$(jq -r '.substrate.actorTemplate // empty' <<<"$profiles")"
  record_evidence "original_pi_durable_template" "$orig_pi"
  record_evidence "original_actor_template" "$orig_actor"
  merged="$(jq --arg t "$newt" '.substrate.adapterTemplates["pi-durable"] = $t' <<<"$profiles")" || { err "jq adapterTemplates patch failed"; return 1; }
  tmp_profiles="$(mktemp)"; tmp_patch="$(mktemp)"
  printf '%s' "$merged" > "$tmp_profiles"
  jq -n --rawfile doc "$tmp_profiles" '{data: {"profiles.json": $doc}}' > "$tmp_patch" || { rm -f "$tmp_profiles" "$tmp_patch"; return 1; }
  if ((DRY_RUN)); then log "  [dry-run] patch profiles.json adapterTemplates + restart control-plane"; rm -f "$tmp_profiles" "$tmp_patch"; return 0; fi
  kctl -n "$CONTROL_NS" patch cm control-plane-routing --type=merge --patch-file="$tmp_patch" || { rm -f "$tmp_profiles" "$tmp_patch"; return 1; }
  rm -f "$tmp_profiles" "$tmp_patch"
  kctl -n "$CONTROL_NS" rollout restart deploy/control-plane-api deploy/control-plane-dispatcher deploy/control-plane-reconciler || return 1
  kctl -n "$CONTROL_NS" rollout status deploy/control-plane-api --timeout="$TIMEOUT" || return 1
  kctl -n "$CONTROL_NS" rollout status deploy/control-plane-dispatcher --timeout="$TIMEOUT" || return 1
  kctl -n "$CONTROL_NS" rollout status deploy/control-plane-reconciler --timeout="$TIMEOUT" || return 1
  detail "profiles.json adapterTemplates.pi-durable -> $newt; restart control-plane done"
  record_evidence "template" "$newt"
}

step_runtime_template_env() {
  if [[ $APPLY -eq 0 || $CONFIRM_DRIFT -eq 0 ]]; then
    detail "runtime template env requires --apply --confirm-drift"
    return 5
  fi
  if ((DRY_RUN)); then
    case "$EGRESS_PATH" in
      shared) log "  [dry-run] clone runtime-1 template -> suspend/update/resume runtime-1" ;;
      dedicated) log "  [dry-run] clone pi-durable template (from profiles.json) -> patch adapterTemplates + restart control-plane" ;;
    esac
    return 0
  fi
  require_ate || return 1
  require_request_context || return $?
  case "$EGRESS_PATH" in
    shared) shared_template_repoint || return 1 ;;
    dedicated) dedicated_adapter_templates || return $? ;;
    *) err "unknown --path $EGRESS_PATH"; return 1 ;;
  esac
  return 0
}

step_memory_health() {
  local sample_admin usage
  sample_admin="$(kctl_ns get secret memory-mcp-secrets -o jsonpath='{.data.admin-token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  if [[ -z "$sample_admin" ]]; then
    if ((DRY_RUN)); then detail "dry-run: would check memory-mcp-secrets + /healthz /readyz /admin usage"; return 5; fi
    if [[ $APPLY -eq 0 ]]; then detail "memory-mcp-secrets missing; deploy per README (or --apply samples first)"; return 5; fi
    err "memory-mcp-secrets still missing after apply; create it manually (admin-token / control-plane-admin-token / database-url)"
    return 1
  fi
  curl_sample "$RUNTIME_NS" memory-mcp /healthz | jq -e '.status == "ok"' >/dev/null || { err "memory-mcp /healthz not ok"; return 1; }
  detail "memory-mcp /healthz ok"
  curl_sample "$RUNTIME_NS" memory-mcp /readyz | jq -e '.status == "ready" or .status == "ok"' >/dev/null || { err "memory-mcp /readyz not ok"; return 1; }
  detail "memory-mcp /readyz ok"
  usage="$(curl_sample "$RUNTIME_NS" memory-mcp "/admin/v1/usage?tenant=$TENANT_ID" -H "Authorization: Bearer $sample_admin")" \
    || { err "admin usage failed"; return 1; }
  jq -e --arg t "$TENANT_ID" '.tenant == $t' <<<"$usage" >/dev/null || { err "admin usage shape unexpected"; return 1; }
  detail "memory-mcp admin usage ok (tenant=$TENANT_ID)"
  return 0
}

step_memory_admin_purge() {
  local sample_admin body rc
  sample_admin="$(kctl_ns get secret memory-mcp-secrets -o jsonpath='{.data.admin-token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  if [[ -z "$sample_admin" ]]; then
    if ((DRY_RUN)); then detail "dry-run: would run memory-mcp admin purge"; return 5; fi
    detail "memory-mcp-secrets missing"; return 5
  fi
  body="{\"tenant\":\"$TENANT_ID\",\"collection\":\"e2e-purge\"}"
  rc="$(curl_sample "$RUNTIME_NS" memory-mcp /admin/v1/purge -X POST \
    -H "Authorization: Bearer $sample_admin" -H 'Content-Type: application/json' -d "$body")" || { err "admin purge failed"; return 1; }
  jq -e '.deleted >= 0' <<<"$rc" >/dev/null || { err "admin purge response unexpected"; return 1; }
  detail "admin purge ok (deleted=$(jq -r '.deleted' <<<"$rc"))"
  return 0
}

step_memory_actor_request() {
  require_request_context || return $?
  local agg marker resp id final status tools text
  agg="mcp-e2e-$(date +%s)"
  marker="vela-e2e-marker-${agg}"
  resp="$(submit_actor_request "$agg" \
    "Call the tool mcp_memory_remember with text exactly \"$marker\" and collection \"e2e\". Then call mcp_memory_recall with collection \"e2e\" and report the exact text you received, verbatim, including any surrounding tags. Do not invent results.")" \
    || { err "submit failed"; return 1; }
  id="$(jq -r '.request.id' <<<"$resp")"
  detail "request admitted id=$id aggregate=$agg"
  final="$(poll_request "$id")" || return 1
  status="$(jq -r '.request.status' <<<"$final")"
  [[ "$status" == "completed" ]] || { err "request ended as $status"; return 1; }
  tools="$(request_tools "$id")" || { err "cannot fetch tool history for $id"; return 1; }
  for t in mcp_memory_remember mcp_memory_recall; do
    jq -e --arg t "$t" '[.[] | select(.name == $t)] | length > 0' <<<"$tools" >/dev/null \
      || { err "tool history missing $t (model did not call it); request $id"; return 1; }
  done
  jq -e '[.[] | select((.name | startswith("mcp_memory_")) and .isError == true)] | length == 0' <<<"$tools" >/dev/null \
    || { err "an MCP memory tool call errored (request $id)"; return 1; }
  detail "tool history contains mcp_memory_remember + mcp_memory_recall with no errors"
  # Cross-check admin usage: scope for this aggregate must have >=1 entry.
  record_evidence "memory_request" "$id"
  record_evidence "memory_aggregate" "$agg"
  local usage
  usage="$(memory_admin_usage)" || { err "admin usage unavailable"; return 1; }
  jq -e --arg a "$agg" '[.scopes[] | select(.aggregate == $a and .entries >= 1)] | length >= 1' <<<"$usage" >/dev/null \
    || { err "admin usage shows no entries for aggregate $agg"; return 1; }
  detail "admin usage confirmed entries >=1 for aggregate $agg"
  record_evidence "memory_usage_entries_${agg}" "$(jq -r --arg a "$agg" '[.scopes[] | select(.aggregate == $a)] | map(.entries) | add // 0' <<<"$usage")"
  pass "memory actor request round-trip (remember+recall) verified"
  return 0
}

step_memory_suspend() {
  require_request_context || return $?
  require_ate || return 1
  if [[ $APPLY -eq 0 ]]; then err "--apply required to suspend/resume the shared Actor"; return 5; fi
  local agg marker tools out
  agg="mcp-suspend-$(date +%s)"
  marker="vela-e2e-suspend-${agg}"
  # 1. remember under this aggregate.
  submit_memory_remember "$agg" "$marker" >/dev/null || return 1
  # 2. suspend -> resume the target Actor (shared runtime-1 or dedicated actor).
  local actor_name
  if [[ "$EGRESS_PATH" == "shared" ]]; then
    actor_name="runtime-1"
  else
    # Dedicated actors are named per aggregate by the control plane; resolve via admin binding lookup.
    err "dedicated suspend/resume needs the provisioned actor name; use shared path (primary) for this check"
    return 4
  fi
  if ((DRY_RUN)); then log "  [dry-run] suspend+resume $actor_name"; return 0; fi
  ate suspend actor "$actor_name" -a "$RUNTIME_NS" || { err "suspend $actor_name failed"; return 1; }
  ate resume actor "$actor_name" -a "$RUNTIME_NS" || { err "resume $actor_name failed"; return 1; }
  detail "$actor_name suspended + resumed"
  # 3. recall must still return the marker.
  out="$(submit_memory_recall "$agg" "$marker")" || return 1
  printf '%s' "$out" | grep -q "$marker" || { err "recall after suspend/resume did not return marker $marker"; return 1; }
  detail "recall after suspend/resume returned the stored marker"
  record_evidence "suspend_resume" "$actor_name"
  pass "suspend -> resume recall verified"
  return 0
}

step_memory_isolation() {
  require_request_context || return $?
  local a1 a2 m1 m2 out usage
  a1="iso-a-$(date +%s)"
  a2="iso-b-$(date +%s)"
  m1="iso-marker-a-${a1}"
  m2="iso-marker-b-${a2}"
  # Write one entry in two different aggregates (deterministic: tool calls).
  submit_memory_remember "$a1" "$m1" >/dev/null || return 1
  submit_memory_remember "$a2" "$m2" >/dev/null || return 1
  # Recall from each aggregate must contain its own marker and not the other.
  out="$(submit_memory_recall "$a1" "$m1")" || return 1
  if printf '%s' "$out" | grep -q "$m1"; then detail "aggregate $a1 recalls its own marker"; else err "aggregate $a1 recall missing marker"; return 1; fi
  if printf '%s' "$out" | grep -q "$m2"; then err "aggregate $a1 recall LEAKED marker from $a2"; return 1; fi
  out="$(submit_memory_recall "$a2" "$m2")" || return 1
  if printf '%s' "$out" | grep -q "$m2"; then detail "aggregate $a2 recalls its own marker"; else err "aggregate $a2 recall missing marker"; return 1; fi
  if printf '%s' "$out" | grep -q "$m1"; then err "aggregate $a2 recall LEAKED marker from $a1"; return 1; fi
  # Server-side isolation: admin usage must list each aggregate as a separate scope.
  usage="$(memory_admin_usage)" || { err "admin usage unavailable"; return 1; }
  jq -e --arg a "$a1" --arg b "$a2" \
    '([.scopes[] | select(.aggregate == $a and .entries >= 1)] | length >= 1)
     and ([.scopes[] | select(.aggregate == $b and .entries >= 1)] | length >= 1)' <<<"$usage" >/dev/null \
    || { err "admin usage does not show separate scopes for $a1 and $a2"; return 1; }
  detail "admin usage shows separate per-aggregate scopes"
  record_evidence "isolation_a" "$a1"
  record_evidence "isolation_b" "$a2"
  pass "shared per-aggregate isolation verified"
  return 0
}

step_memory_fail_closed() {
  require_request_context || return $?
  if [[ $APPLY -eq 0 ]]; then err "--apply required to scale memory-mcp for this probe"; return 5; fi
  if ((DRY_RUN)); then log "  [dry-run] scale memory-mcp to 0, submit recall, assert tool error, restore"; return 0; fi
  local agg resp id final status tools
  # orig/restore_done must be visible to the EXIT trap, so do not mark them local.
  orig="$(kctl_ns get deploy memory-mcp -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 2)"
  restore_done=0
  # Restore on any exit path (EXIT so it also runs when errexit aborts the step).
  restore_deploy() {
    if [[ $restore_done -eq 0 ]]; then
      kctl_ns scale deploy memory-mcp --replicas="$orig" >/dev/null 2>&1 || true
      # Always wait ready so a later step never observes memory-mcp at 0 replicas.
      if ! kctl_ns rollout status deploy/memory-mcp --timeout="$TIMEOUT" >/dev/null 2>&1; then
        warn "memory-mcp did not become ready within $TIMEOUT after restore (check manually)"
      else
        info "memory-mcp restored to $orig replicas"
      fi
      restore_done=1
    fi
  }
  trap restore_deploy EXIT
  kctl_ns scale deploy memory-mcp --replicas=0 || { err "scale down failed"; return 1; }
  kctl_ns rollout status deploy/memory-mcp --timeout="$TIMEOUT" >/dev/null 2>&1 || detail "memory-mcp scaling down (may still be terminating)"
  agg="mcp-fail-$(date +%s)"
  resp="$(submit_actor_request "$agg" \
    "Call the tool mcp_memory_recall with collection \"e2e\". Report the result verbatim.")" || { err "submit failed while memory-mcp down"; restore_deploy; return 1; }
  id="$(jq -r '.request.id' <<<"$resp")"
  final="$(poll_request "$id")" || { err "request did not reach terminal state (hang!)"; restore_deploy; return 1; }
  status="$(jq -r '.request.status' <<<"$final")"
  detail "request $id reached terminal status=$status while memory-mcp was down"
  tools="$(request_tools "$id")" || { err "cannot fetch tools for $id"; restore_deploy; return 1; }
  jq -e '[.[] | select((.name | startswith("mcp_memory_")) and (.isError == true or .status == "error"))] | length >= 1' <<<"$tools" >/dev/null \
    || { err "no MCP tool error observed while memory-mcp was down (fail-closed violated?)"; restore_deploy; return 1; }
  detail "MCP tool call errored (isError/status=error) as expected"
  restore_deploy
  trap - EXIT
  kctl_ns rollout status deploy/memory-mcp --timeout="$TIMEOUT" || { err "memory-mcp did not become ready after restore"; return 1; }
  record_evidence "fail_closed_request" "$id"
  pass "memory fail-closed verified (tool error, terminal request, then restored)"
  return 0
}

step_obo_health() {
  local sample_admin resp
  sample_admin="$(kctl_ns get secret obo-proxy-secrets -o jsonpath='{.data.OBO_ADMIN_TOKEN}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  if [[ -z "$sample_admin" ]]; then
    if ((DRY_RUN)); then detail "dry-run: would check obo-proxy-secrets + /healthz /readyz + provider"; return 5; fi
    detail "obo-proxy-secrets missing"; return 5
  fi
  curl_sample "$RUNTIME_NS" obo-proxy /healthz | jq -e '.status == "ok"' >/dev/null || { err "obo-proxy /healthz not ok"; return 1; }
  detail "obo-proxy /healthz ok"
  curl_sample "$RUNTIME_NS" obo-proxy /readyz | jq -e '.status == "ready" or .status == "ok"' >/dev/null || { err "obo-proxy /readyz not ok"; return 1; }
  detail "obo-proxy /readyz ok"
  # Ensure provider docs exists (idempotent: conflict => already registered).
  resp="$(curl_sample "$RUNTIME_NS" obo-proxy /admin/v1/providers -X POST \
    -H "Authorization: Bearer $sample_admin" -H 'Content-Type: application/json' \
    -d "{\"id\":\"docs\",\"tenant\":\"$TENANT_ID\",\"tokenEndpoint\":\"https://$UPSTREAM_HOST/token\",\"clientId\":\"fake-client\",\"clientSecret\":\"fake-client-secret\",\"scopes\":[\"read:docs\"],\"agents\":[]}")" || true
  jq -e '.provider.hasSecret == true' <<<"$resp" >/dev/null 2>&1 || {
    # fall back: already-exists returns {"error":"provider already exists"} (409)
    if printf '%s' "$resp" | grep -q 'provider already exists'; then
      detail "provider docs already registered"
    else
      err "provider docs registration unexpected: $resp"; return 1
    fi
  }
  detail "provider docs registered/verified for tenant $TENANT_ID"
  return 0
}

obo_register_provider() {
  local agents_json="${1:-[]}"
  local sample_admin
  sample_admin="$(kctl_ns get secret obo-proxy-secrets -o jsonpath='{.data.OBO_ADMIN_TOKEN}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  [[ -n "$sample_admin" ]] || { err "obo-proxy-secrets missing"; return 1; }
  curl_sample "$RUNTIME_NS" obo-proxy /admin/v1/providers -X POST \
    -H "Authorization: Bearer $sample_admin" -H 'Content-Type: application/json' \
    -d "{\"id\":\"docs\",\"tenant\":\"$TENANT_ID\",\"tokenEndpoint\":\"https://$UPSTREAM_HOST/token\",\"clientId\":\"fake-client\",\"clientSecret\":\"fake-client-secret\",\"scopes\":[\"read:docs\"],\"agents\":$agents_json}"
}

obo_patch_provider_agents() {
  local agents_json="$1"
  local sample_admin
  sample_admin="$(kctl_ns get secret obo-proxy-secrets -o jsonpath='{.data.OBO_ADMIN_TOKEN}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  [[ -n "$sample_admin" ]] || { err "obo-proxy-secrets missing"; return 1; }
  curl_sample "$RUNTIME_NS" obo-proxy /admin/v1/providers/docs -X PATCH \
    -H "Authorization: Bearer $sample_admin" -H 'Content-Type: application/json' \
    -d "{\"agents\":$agents_json}"
}

obo_delete_provider() {
  local sample_admin code
  sample_admin="$(kctl_ns get secret obo-proxy-secrets -o jsonpath='{.data.OBO_ADMIN_TOKEN}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  [[ -n "$sample_admin" ]] || { err "obo-proxy-secrets missing"; return 1; }
  curl_sample "$RUNTIME_NS" obo-proxy /admin/v1/providers/docs -X DELETE \
    -H "Authorization: Bearer $sample_admin" >/dev/null || { err "delete provider request failed"; return 1; }
  code="$CURL_HTTP_CODE"
  record_evidence "obo_delete_status" "$code"
  # 200/204 => deleted; 404 => already absent (idempotent).
  case "$code" in
    200|204|404) return 0 ;;
    *) err "delete provider unexpected HTTP $code"; return 1 ;;
  esac
}

step_obo_exchange() {
  require_request_context || return $?
  local before_me before_valid before_ph agg id tools status
  status="$(upstream_status)" || { err "cannot read fake-upstream /status"; return 1; }
  before_me="$(jq -r '.counters.me // 0' <<<"$status")"
  before_valid="$(jq -r '.counters.me_valid_token // 0' <<<"$status")"
  before_ph="$(jq -r '.counters.me_placeholder // 0' <<<"$status")"
  agg="obo-ex-$(date +%s)"
  id="$(submit_upstream_probe "$agg")" || return 1
  tools="$(request_tools "$id")" || { err "cannot fetch tools for $id"; return 1; }
  jq -e --arg t bash '[.[] | select(.name == $t)] | length > 0' <<<"$tools" >/dev/null \
    || { err "Actor did not call bash to reach the upstream (request $id)"; return 1; }
  assert_actor_http_status "$id" "200" >/dev/null || { err "Actor upstream probe did not receive HTTP 200 (request $id)"; return 1; }
  local after_me after_valid after_ph
  status="$(upstream_status)" || { err "cannot re-read fake-upstream /status"; return 1; }
  after_me="$(jq -r '.counters.me // 0' <<<"$status")"
  after_valid="$(jq -r '.counters.me_valid_token // 0' <<<"$status")"
  after_ph="$(jq -r '.counters.me_placeholder // 0' <<<"$status")"
  if (( after_valid > before_valid )) && (( after_ph == before_ph )); then
    detail "me_valid_token increased $before_valid -> $after_valid; me_placeholder unchanged ($after_ph)"
  else
    err "exchange evidence failed: me_valid_token $before_valid -> $after_valid, me_placeholder $before_ph -> $after_ph"
    return 1
  fi
  # No exchanged token may appear in actor tool result/answer.
  local text
  text="$(jq -r '.request.answer.text // ""' <<<"$(poll_request "$id")" 2>/dev/null || true)"
  if printf '%s\n%s\n' "$tools" "$text" | grep -qE 'fake-[0-9a-f]{8,}'; then
    err "exchanged token leaked into actor tool output/answer"
    return 1
  fi
  detail "no token material observed in actor tool history/answer"
  record_evidence "obo_exchange_request" "$id"
  record_evidence "obo_me_valid_before" "$before_valid"
  record_evidence "obo_me_valid_after" "$after_valid"
  pass "OBO exchange verified (upstream received exchanged token, actor saw none)"
  return 0
}

step_obo_restrictions() {
  require_request_context || return $?
  local base_me agg id tools status reg out
  # 1. Agent-restriction round: clear any previous docs provider, register with
  #    a restriction that excludes this agent, then probe. Registration must
  #    succeed (hard assert); if it fails the round must not degrade silently.
  obo_delete_provider >/dev/null 2>&1 || { err "failed to clear docs provider before restriction test"; return 1; }
  reg="$(obo_register_provider '["agent-that-is-not-us"]')" || { err "agent-restricted provider registration request failed"; return 1; }
  jq -e '.provider.hasSecret == true' <<<"$reg" >/dev/null \
    || { err "agent-restricted provider registration did not return hasSecret=true: $reg"; return 1; }
  detail "provider docs registered with agents [agent-that-is-not-us]"
  detail "waiting ${OBO_TOKEN_CACHE_WAIT}s for any cached token-exchange result to expire"
  sleep "$OBO_TOKEN_CACHE_WAIT"
  status="$(upstream_status)" || { err "cannot read fake-upstream /status"; return 1; }
  base_me="$(jq -r '.counters.me // 0' <<<"$status")"
  agg="obo-restrict-$(date +%s)"
  id="$(submit_upstream_probe "$agg")" || return 1
  tools="$(request_tools "$id")" || { err "cannot fetch tools for $id"; return 1; }
  jq -e --arg t bash '[.[] | select(.name == $t)] | length > 0' <<<"$tools" >/dev/null \
    || { err "Actor did not call bash (request $id)"; return 1; }
  out="$(tool_result_text "$tools" bash)"
  [[ "$out" =~ ^[[:space:]]*403[[:space:]]*$ ]] || { err "Actor bash probe expected HTTP 403 invalid_target from the gateway (got: $(printf '%s' "$out" | head -c 120))"; return 1; }
  if (( $(upstream_me_counter) == base_me )); then
    detail "agent-restricted provider: upstream me counter unchanged ($base_me) as expected"
  else
    err "agent-restricted provider still reached the upstream (invalid_target not enforced)"; return 1
  fi
  # 2. Delete-provider round: the bash tool MUST have run for the counter check
  #    to be meaningful; assert it so a model that never executed curl cannot
  #    produce a false PASS.
  obo_delete_provider >/dev/null 2>&1 || { err "delete docs provider failed (status ${CURL_HTTP_CODE:-?})"; return 1; }
  sleep "$OBO_TOKEN_CACHE_WAIT"
  status="$(upstream_status)" || { err "cannot re-read fake-upstream /status"; return 1; }
  base_me="$(jq -r '.counters.me // 0' <<<"$status")"
  agg="obo-delete-$(date +%s)"
  id="$(submit_upstream_probe "$agg")" || return 1
  tools="$(request_tools "$id")" || { err "cannot fetch tools for $id"; return 1; }
  jq -e --arg t bash '[.[] | select(.name == $t)] | length > 0' <<<"$tools" >/dev/null \
    || { err "Actor did not call bash after provider delete (request $id)"; return 1; }
  out="$(tool_result_text "$tools" bash)"
  [[ "$out" =~ ^[[:space:]]*403[[:space:]]*$ ]] || { err "Actor bash probe after delete expected HTTP 403 invalid_target from the gateway (got: $(printf '%s' "$out" | head -c 120))"; return 1; }
  if (( $(upstream_me_counter) == base_me )); then
    detail "deleted provider: upstream me counter unchanged ($base_me) as expected"
  else
    err "deleted provider still reached the upstream"; return 1
  fi
  detail "restriction matrix verified (agent-restrict + delete => invalid_target, upstream untouched)"
  record_evidence "obo_restrict_request" "$id"
  pass "OBO restrictions verified"
  return 0
}

step_ca_hot_reload() {
  require_request_context || return $?
  if [[ $APPLY -eq 0 ]]; then err "--apply required to create/delete the sample CA CTB"; return 5; fi
  if [[ -z "$SAMPLE_CA_PEM_FILE" || ! -r "$SAMPLE_CA_PEM_FILE" ]]; then
    err "set --sample-ca-pem to the private CA PEM that signed the sample TLS certs"
    return 5
  fi
  require_tools || return 1
  local pem_block
  pem_block="$(sed 's/^/    /' "$SAMPLE_CA_PEM_FILE")"
  # ctmf / ca_removed are deliberately not `local`: the EXIT trap must see them
  # when it fires after the step subshell returns/aborts.
  ctmf="$(mktemp)"
  ca_removed=0
  cat > "$ctmf" <<EOF
apiVersion: certificates.k8s.io/v1beta1
kind: ClusterTrustBundle
metadata:
  name: $SAMPLE_CA_CTB
  labels:
    vela.dev/egress-upstream: "true"
spec:
  signerName: vela.dev/egress-upstream
  trustBundle: |
$pem_block
EOF
  # Failure safety: after removing the CTB, any later failure re-applies it so
  # memory-mcp is never left unreachable on an error path.
  ca_restore() {
    if (( ca_removed )); then
      if kctl apply -f "$ctmf" >/dev/null 2>&1; then
        detail "sample CA CTB re-applied (failure-safety restore)"
        ca_removed=0
      else
        warn "could not re-apply sample CA CTB on the failure path; re-apply from $ctmf"
      fi
    fi
  }
  trap ca_restore EXIT
  # 1. Ensure CA present; wait for the projected bundle, let Envoy reload,
  #    then restart the upstream pods to force a fresh upstream TLS handshake.
  kctl apply -f "$ctmf" || { err "apply sample CA CTB failed"; rm -f "$ctmf"; return 1; }
  ca_removed=0
  detail "CA present: waiting for the projected CA bundle to contain the sample CA"
  ca_wait_bundle_state present || return 1
  sleep "$CA_RELOAD_SETTLE_SECONDS"
  ca_refresh_upstream_connections || { err "failed to restart memory-mcp upstream"; return 1; }
  detail "CA present: polling for HTTP 200 (envoy hot reload, no envoy restart)"
  probe_ca_until "200" "on" >/dev/null || { err "CA present but upstream never reached 200 within ${CA_POLL_TIMEOUT}s"; return 1; }
  detail "CA present: actor probe observed HTTP 200"
  # 2. Remove CA; wait for the projected bundle to drop it, let Envoy reload
  #    (fail closed), then force fresh upstream TLS connections and poll 503.
  kctl delete clustertrustbundle "$SAMPLE_CA_CTB" --ignore-not-found=true || { err "delete CA CTB failed"; return 1; }
  ca_removed=1
  detail "CA removed: waiting for the projected CA bundle to drop the sample CA"
  ca_wait_bundle_state absent || return 1
  sleep "$CA_RELOAD_SETTLE_SECONDS"
  ca_refresh_upstream_connections || { err "failed to restart memory-mcp upstream"; return 1; }
  detail "CA removed: polling for HTTP 503 (no envoy restart)"
  probe_ca_until "503" "off" >/dev/null || { err "CA removed but upstream never reached 503 within ${CA_POLL_TIMEOUT}s"; return 1; }
  detail "CA removed: actor probe observed HTTP 503 (no envoy restart)"
  # 3. Re-add CA; wait for the bundle, settle, force fresh upstream connections,
  #    and poll until reachable again (200), with no envoy restart.
  kctl apply -f "$ctmf" || { err "re-apply CA CTB failed"; return 1; }
  ca_removed=0
  detail "CA re-added: waiting for the projected CA bundle to contain the sample CA again"
  ca_wait_bundle_state present || return 1
  sleep "$CA_RELOAD_SETTLE_SECONDS"
  ca_refresh_upstream_connections || { err "failed to restart memory-mcp upstream"; return 1; }
  detail "CA re-added: polling for HTTP 200 again"
  probe_ca_until "200" "on2" >/dev/null || { err "CA re-added but upstream never reached 200 again within ${CA_POLL_TIMEOUT}s"; return 1; }
  detail "CA re-added: actor probe observed HTTP 200 (hot reload, no envoy restart)"
  trap - EXIT
  rm -f "$ctmf"
  record_evidence "ca_hot_reload" "200/503/200 toggle verified"
  record_evidence "ca_ctl" "$SAMPLE_CA_CTB"
  pass "CA hot reload verified (remove -> 503, re-add -> 200, no restart)"
  return 0
}

step_aggregate_context() {
  require_request_context || return $?
  # Deterministic: submit a recall to a brand-new aggregate; the bridge must
  # resolve/write X-Vela-Aggregate from submission context (never from model
  # args). A submitted aggregate with no prior writes must return an empty
  # (not error) result *and* appear as a tool call, proving the header reached
  # memory-mcp and resolved to a scope.
  local agg id tools out
  agg="mcp-aggctx-$(date +%s)"
  resp="$(submit_actor_request "$agg" \
    "Call the tool mcp_memory_recall with collection \"e2e\" and report the result verbatim.")"
  id="$(jq -r '.request.id' <<<"$resp")"
  poll_request "$id" >/dev/null || return 1
  tools="$(request_tools "$id")" || { err "cannot fetch tools for $id"; return 1; }
  jq -e --arg t mcp_memory_recall '[.[] | select(.name == $t)] | length > 0' <<<"$tools" >/dev/null \
    || { err "recall tool not invoked (bridge/X-Vela-Aggregate broken?) request $id"; return 1; }
  jq -e --arg t mcp_memory_recall '[.[] | select(.name == $t and .isError == true)] | length == 0' <<<"$tools" >/dev/null \
    || { err "recall errored (missing/invalid X-Vela-Aggregate fails closed) request $id"; return 1; }
  detail "aggregate $agg resolved through bridge X-Vela-Aggregate without error"
  # Approval-gated MCP tools are only exercised when the operator configured
  # VELA_APPROVAL_TOOLS; check for that and skip the approval assertion when off.
  if [[ -n "$VELA_APPROVAL_TOOLS" ]]; then
    detail "approval-gated MCP tools configured ($VELA_APPROVAL_TOOLS); submit a forget and expect a pendingInput"
    local fresp fid ffinal wait
    fresp="$(submit_actor_request "$agg" "Call the tool mcp_memory_forget with collection \"e2e\".")"
    fid="$(jq -r '.request.id' <<<"$fresp")"
    sleep 3
    ffinal="$(curl -sS --fail -H "Authorization: Bearer $TENANT_KEY" "$(api_url)/v1/requests/$fid")" || { err "cannot read approval request $fid"; return 1; }
    wait="$(jq -r '[.request.pendingInputs[]? | select(.kind == "tool_approval")] | length' <<<"$ffinal")"
    if (( wait >= 1 )); then
      detail "tool_approval pendingInput observed for mcp_memory_forget"
      record_evidence "approval_request" "$fid"
    else
      err "expected a tool_approval pendingInput for mcp_memory_forget; observed none"
      return 1
    fi
  fi
  record_evidence "aggregate_context" "$agg"
  pass "aggregate context (X-Vela-Aggregate) verified"
  return 0
}

step_cleanup() {
  if [[ $CLEANUP -eq 0 ]]; then
    detail "--cleanup not set; leaving sample resources in place"
    return 5
  fi
  warn "deleting sample-scoped resources (never control-plane/runtime-1)"
  kctl_ns delete deploy memory-mcp obo-proxy fake-upstream samples-postgres cp-tls-proxy --ignore-not-found=true || true
  kctl_ns delete svc memory-mcp obo-proxy fake-upstream samples-postgres control-plane-tls --ignore-not-found=true || true
  kctl_ns delete cm memory-mcp-config obo-proxy-config fake-upstream-script obo-proxy-ca cp-tls-proxy --ignore-not-found=true || true
  kctl_ns delete clustertrustbundle "$SAMPLE_CA_CTB" --ignore-not-found=true || true
  revoke_tenant_key
  return 0
}

# --- rollback -----------------------------------------------------------------

# resolve the original template name for rollback: --evidence-file first, then
# --src-template override, else empty (callers degrade gracefully).
resolve_original_template() {
  local orig prof
  orig="$(read_evidence original_template)"
  if [[ -n "$orig" && "$orig" != "null" ]] && is_mcp_template "$orig"; then
    detail "recorded original template '$orig' is an MCP template; ignoring it"
    orig=""
  fi
  if [[ -z "$orig" || "$orig" == "null" ]]; then
    prof="$(profile_actor_template)"
    if [[ -n "$prof" && "$prof" != "null" ]]; then
      detail "using control-plane profile actorTemplate '$prof' as the baseline"
      orig="$prof"
    fi
  fi
  if [[ -z "$orig" || "$orig" == "null" ]]; then orig="${SRC_TEMPLATE:-}"; fi
  printf '%s' "$orig"
}

# shared: repoint runtime-1 back to its original template (suspend -> update
# --template -> resume). The original template is never deleted. Idempotent.
shared_template_rollback() {
  local orig cur
  orig="$(resolve_original_template)"
  cur="$(detect_src_template 2>/dev/null || true)"
  if [[ -z "$orig" || "$orig" == "null" ]]; then
    if [[ -n "$cur" && "$cur" != "$NEW_TEMPLATE" ]]; then
      detail "runtime-1 already on template '$cur' (no original recorded); no template restore needed"
      return 0
    fi
    warn "no original template recorded (use --evidence-file from the apply run, or --src-template); leaving runtime-1 on '${cur:-unknown}'"
    return 0
  fi
  if [[ -n "$cur" && "$cur" == "$orig" ]]; then
    detail "runtime-1 already on original template '$orig' (idempotent)"
    return 0
  fi
  detail "repointing runtime-1 back to original template '$orig' (suspend -> update -> resume)"
  ate suspend actor runtime-1 -a "$RUNTIME_NS" || { err "suspend runtime-1 failed"; return 1; }
  ate update actor runtime-1 -a "$RUNTIME_NS" --template "$orig" || { err "update actor --template $orig failed"; return 1; }
  ate resume actor runtime-1 -a "$RUNTIME_NS" || { err "resume runtime-1 failed"; return 1; }
  detail "runtime-1 restored to template '$orig' (original template not deleted)"
}

# dedicated: remove sample https egress rules from profiles.json and restore
# adapterTemplates["pi-durable"] (and actorTemplate when recorded), then restart
# the control plane. Idempotent: skips the patch when profiles.json is unchanged.
dedicated_rollback() {
  local profiles orig_pi orig_actor merged tmp_profiles tmp_patch frag before after
  profiles="$(kctl -n "$CONTROL_NS" get cm control-plane-routing -o jsonpath='{.data.profiles\.json}')" || return 1
  orig_pi="$(read_evidence original_pi_durable_template)"
  [[ -z "$orig_pi" || "$orig_pi" == "null" ]] && orig_pi="${SRC_TEMPLATE:-}"
  orig_actor="$(read_evidence original_actor_template)"
  frag="$(<"$EGRESS_RULES_FILE")"
  if [[ -n "$orig_pi" && "$orig_pi" != "null" ]]; then
    merged="$(jq -S --argjson frag "$frag" --arg pi "$orig_pi" \
      '.substrate.egressRules = ((.substrate.egressRules // []) | map(select((.https // null) == null
          or (.https.hostnames[0] as $h
              | ([ $frag[].https.hostnames[0] ] | index($h) | not)))))
       | .substrate.adapterTemplates["pi-durable"] = $pi' <<<"$profiles")" || return 1
  else
    warn "no original pi-durable template recorded; restoring egress rules only (adapters left as-is)"
    merged="$(jq -S --argjson frag "$frag" \
      '.substrate.egressRules = ((.substrate.egressRules // []) | map(select((.https // null) == null
          or (.https.hostnames[0] as $h
              | ([ $frag[].https.hostnames[0] ] | index($h) | not)))))' <<<"$profiles")" || return 1
  fi
  if [[ -n "$orig_actor" && "$orig_actor" != "null" ]]; then
    merged="$(jq -S --arg a "$orig_actor" '.substrate.actorTemplate = $a' <<<"$merged")" || return 1
  fi
  # Idempotency: skip the patch + restart when nothing changed.
  before="$(jq -S -c '.' <<<"$profiles")"
  after="$(jq -S -c '.' <<<"$merged")"
  if jq -en --argjson a "$before" --argjson b "$after" '$a == $b' >/dev/null; then
    info "profiles.json already matches rollback state (idempotent); nothing to do"
    return 0
  fi
  tmp_profiles="$(mktemp)"; tmp_patch="$(mktemp)"
  printf '%s' "$merged" > "$tmp_profiles"
  jq -n --rawfile doc "$tmp_profiles" '{data: {"profiles.json": $doc}}' > "$tmp_patch" || { rm -f "$tmp_profiles" "$tmp_patch"; return 1; }
  kctl -n "$CONTROL_NS" patch cm control-plane-routing --type=merge --patch-file="$tmp_patch" || { rm -f "$tmp_profiles" "$tmp_patch"; return 1; }
  rm -f "$tmp_profiles" "$tmp_patch"
  kctl -n "$CONTROL_NS" rollout restart deploy/control-plane-api deploy/control-plane-dispatcher deploy/control-plane-reconciler || return 1
  info "profiles.json restored (sample egress rules removed, adapterTemplates.pi-durable restored); control-plane restarting"
}

do_rollback() {
  if ((DRY_RUN)); then
    case "$EGRESS_PATH" in
      shared)
        log "  [dry-run] rollback shared: remove sample https rules from runtime-1 EgressPolicy (keep all other rules) + repoint runtime-1 back to original template" ;;
      dedicated)
        log "  [dry-run] rollback dedicated: remove sample https rules from profiles.json + restore adapterTemplates[pi-durable]/actorTemplate + restart control-plane" ;;
    esac
    return 0
  fi
  require_tools || return 1
  case "$EGRESS_PATH" in
    shared)
      require_ate || return 1
      local live target tmpf uid version live_rules target_rules
      live="$(ate get egress-policy runtime-1 -a "$RUNTIME_NS" -o json)" || { err "cannot read runtime-1 egress policy"; return 1; }
      uid="$(jq -r '.metadata.uid // empty' <<<"$live")"
      version="$(jq -r '.metadata.version // empty' <<<"$live")"
      [[ -n "$uid" && -n "$version" ]] || { err "runtime-1 egress policy lacks uid/version"; return 1; }
      target="$(shared_egress_target "$live" rollback)" || { err "jq rollback merge failed"; return 1; }
      live_rules="$(jq -c '.rules' <<<"$live")"
      target_rules="$(jq -c '.rules' <<<"$target")"
      if jq -en --argjson a "$live_rules" --argjson b "$target_rules" '$a == $b' >/dev/null; then
        info "runtime-1 egress policy already has no sample https rules (idempotent)"
      else
        tmpf="$(mktemp)"; printf '%s' "$target" > "$tmpf"
        ate update egress-policy runtime-1 -a "$RUNTIME_NS" -f "$tmpf" || { rm -f "$tmpf"; return 1; }
        rm -f "$tmpf"
        info "runtime-1 egress policy restored (sample https rules removed, all other rules kept)"
      fi
      shared_template_rollback || return 1
      ;;
    dedicated)
      dedicated_rollback || return 1
      ;;
    *) err "unknown --path $EGRESS_PATH"; return 1 ;;
  esac
  return 0
}

# --- offline self-test --------------------------------------------------------
step_self_test() {
  local rc=0
  info "self-test: offline validation (no cluster access)"
  if ! command -v jq >/dev/null 2>&1; then err "jq required for self-test"; return 1; fi
  jq empty "$EGRESS_RULES_FILE" >/dev/null || { err "egress-rules.json invalid JSON"; rc=1; }
  jq empty "$EGRESS_POLICY_REFERENCE" >/dev/null || { err "egress-policy.json invalid JSON"; rc=1; }
  # egress-rules.json must be two https rules with exact hostnames (no wildcard).
  jq -e 'length == 2 and all(.[]; (.https.hostnames | type == "array" and length >= 1))' "$EGRESS_RULES_FILE" >/dev/null \
    || { err "egress-rules.json must be two https rules"; rc=1; }
  jq -e '[.[].https.hostnames[]] | any(. | contains("*")) | not' "$EGRESS_RULES_FILE" >/dev/null \
    || { err "egress rules must not contain wildcards"; rc=1; }
  # Manifests must not carry legacy local mirror prefixes.
  if grep -nE 'localhost:5001/(offline|vendor)' "$POSTGRES_MANIFEST" "$FAKE_UPSTREAM_MANIFEST" "$MEMORY_MANIFEST" "$CP_TLS_PROXY_MANIFEST" >/dev/null 2>&1; then
    err "legacy offline/vendor image prefix found in sample manifests"; rc=1
  fi
  # Reference egress policy must be exactly two tlsPassthrough rules.
  jq -e '.rules | length == 2 and all(.[]; .tlsPassthrough != null)' "$EGRESS_POLICY_REFERENCE" >/dev/null \
    || { err "egress-policy.json must be two tlsPassthrough rules"; rc=1; }
  # Python syntax check for the fake upstream.
  if command -v python3 >/dev/null 2>&1; then
    python3 -m py_compile "$FAKE_UPSTREAM_PY" || { err "fake-upstream.py failed to compile"; rc=1; }
    detail "fake-upstream.py compiles"
    python3 -m py_compile "$CP_TLS_PROXY_PY" || { err "cp-tls-proxy/proxy.py failed to compile"; rc=1; }
    detail "cp-tls-proxy/proxy.py compiles"
  else
    warn "python3 missing; skipping fake-upstream compile"
  fi
  # YAML sanity for manifests when a YAML parser is available.
  if command -v python3 >/dev/null 2>&1; then
    python3 - "$POSTGRES_MANIFEST" "$FAKE_UPSTREAM_MANIFEST" "$MEMORY_MANIFEST" "$OBO_DEPLOYMENT" "$OBO_CONFIGMAP" "$OBO_SERVICE" "$CP_TLS_PROXY_MANIFEST" <<'PY'
import sys
try:
    import yaml
except ImportError:
    sys.exit(0)
for path in sys.argv[1:]:
    with open(path) as f:
        list(yaml.safe_load_all(f))
    print("yaml ok:", path)
PY
    [[ $? -eq 0 ]] || rc=1
  fi
  if ((rc == 0)); then info "self-test PASS"; else err "self-test FAIL"; fi
  return $rc
}

# --- registration -------------------------------------------------------------
register_step preflight
register_step substrate-egress-ca
register_step samples-apply
register_step egress-rules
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
while (($#)); do
  case "$1" in
    --context) CONTEXT="${2:?--context requires value}"; shift 2 ;;
    --steps) SELECTED_STEPS="${2:?--steps requires value}"; shift 2 ;;
    --skip) SKIP_STEPS="${2:?--skip requires value}"; shift 2 ;;
    --base-url) BASE_URL="${2:?--base-url requires value}"; shift 2 ;;
    --tenant) TENANT_ID="${2:?--tenant requires value}"; shift 2 ;;
    --agent-id) AGENT_ID="${2:?--agent-id requires value}"; shift 2 ;;
    --path) EGRESS_PATH="${2:?--path requires value}"; shift 2 ;;
    --src-template) SRC_TEMPLATE="$2"; shift 2 ;;
    --new-template) NEW_TEMPLATE="$2"; shift 2 ;;
    --sample-ca-pem) SAMPLE_CA_PEM_FILE="$2"; shift 2 ;;
    --evidence-file) EVIDENCE_FILE="$2"; shift 2 ;;
    --ca-poll-timeout) CA_POLL_TIMEOUT="$2"; shift 2 ;;
    --model-provider) MODEL_PROVIDER="$2"; shift 2 ;;
    --model-id) MODEL_ID="$2"; shift 2 ;;
    --timeout) TIMEOUT="$2"; shift 2 ;;
    --apply) APPLY=1; shift ;;
    --confirm-drift) CONFIRM_DRIFT=1; shift ;;
    --cleanup) CLEANUP=1; shift ;;
    --rollback) ROLLBACK=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --self-test) SELF_TEST=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) err "unknown argument: $1"; usage; exit 2 ;;
  esac
done

# --- summary + exit code ------------------------------------------------------
write_evidence() {
  if [[ -z "$EVIDENCE_FILE" ]]; then return 0; fi
  local out new_ev prev tmp
  new_ev="{}"
  if [[ -s "${EVIDENCE_LOG:-}" ]]; then
    new_ev="$(jq -s 'reduce .[] as $e ({}; .[$e.key] = $e.value)' "$EVIDENCE_LOG")"
  fi
  # Preserve previously recorded evidence (notably original_template from the
  # first apply run) across re-runs instead of replacing the whole file.
  prev="{}"
  if [[ -s "$EVIDENCE_FILE" ]] && jq -e '.evidence | type == "object"' "$EVIDENCE_FILE" >/dev/null 2>&1; then
    prev="$(jq -c '.evidence' "$EVIDENCE_FILE")"
  fi
  out="$(jq -n --arg run "$(date -u +%FT%TZ)" --arg ctx "$CONTEXT" --arg tenant "$TENANT_ID" \
    --argjson prev "$prev" --argjson new "$new_ev" \
    '{run: $run, context: $ctx, tenant: $tenant, evidence: ($prev + $new)}')"
  tmp="$(mktemp "${EVIDENCE_FILE}.tmp.XXXXXX" 2>/dev/null || mktemp)"
  printf '%s\n' "$out" > "$tmp" && mv "$tmp" "$EVIDENCE_FILE"
  log "evidence written to $EVIDENCE_FILE"
}

is_core_step() {
  local n
  for n in "${CORE_STEPS[@]}"; do [[ "$n" == "$1" ]] && return 0; done
  return 1
}

main() {
  if ((SELF_TEST)); then
    step_self_test; exit $?
  fi
  require_tools || { err "missing tools"; exit 1; }
  resolve_runtime_images || { err "failed to resolve image refs"; exit 1; }
  if [[ "$EGRESS_PATH" != "shared" && "$EGRESS_PATH" != "dedicated" ]]; then
    err "--path must be shared or dedicated"; exit 2
  fi
  if ((ROLLBACK)); then
    do_rollback; exit $?
  fi
  info "context=$CONTEXT dry_run=$DRY_RUN apply=$APPLY confirm_drift=$CONFIRM_DRIFT path=$EGRESS_PATH"
  if ((DRY_RUN)); then
    # dry-run: never requires cluster creds; admin token/API access are simulated.
    :
  else
    resolve_admin_token || { err "cannot resolve admin token"; exit 1; }
  fi
  ensure_api_access || { err "cannot reach control-plane API"; exit 1; }
  if [[ -z "$TENANT_KEY" ]]; then
    if ((DRY_RUN)); then
      log "  [dry-run] issue temporary tenant API key"
    else
      issue_tenant_key || warn "no tenant key available; model-dependent steps will fail/skip"
    fi
  fi

  local name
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
      egress-rules) run_step egress-rules step_egress_rules ;;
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

  write_evidence

  if [[ $SUMMARY_OK -eq 0 ]]; then
    err "one or more steps FAILED"
    exit 1
  fi

  # Count selected-step outcomes (steps explicitly --skip'ed have no result and
  # are not counted as selected work).
  local selected_total=0 passed_count=0 skipped_count=0 res
  for name in "${STEP_NAMES[@]}"; do
    [[ -n "${STEP_RESULTS[$name]:-}" ]] || continue
    if ! step_in_selection "$name"; then continue; fi
    # cleanup is an optional teardown action, not an acceptance check; when
    # --cleanup was not requested its SKIP must not make a passing run exit 4.
    if [[ "$name" == "cleanup" && $CLEANUP -eq 0 ]]; then continue; fi
    selected_total=$((selected_total + 1))
    res="${STEP_RESULTS[$name]}"
    case "$res" in
      PASS) passed_count=$((passed_count + 1)) ;;
      SKIP) skipped_count=$((skipped_count + 1)) ;;
    esac
  done

  # Under --apply, a core acceptance check that is MANUAL/SKIP means the lab run
  # is not yet accepted.
  if ((APPLY)); then
    local unverified=0
    for name in "${CORE_STEPS[@]}"; do
      if ! step_in_selection "$name"; then continue; fi
      res="${STEP_RESULTS[$name]:-}"
      if [[ -z "$res" || "$res" == "MANUAL" || "$res" == "SKIP" ]]; then
        err "core acceptance check '$name' is ${res:-SKIPPED via --skip} under --apply (not accepted)"
        unverified=1
      fi
    done
    if ((unverified)); then
      err "lab run NOT accepted: one or more core acceptance checks unverified. Exit code 4."
      exit 4
    fi
  fi

  # Exit 5: no checks ran (all selected steps skipped, or nothing selected).
  if (( selected_total == 0 || skipped_count == selected_total )); then
    info "no checks were run (all selected steps skipped); nothing asserted"
    exit 5
  fi

  # Exit 0 only when everything selected PASSed.
  if (( passed_count == selected_total )); then
    info "all selected steps passed"
    exit 0
  fi

  # Otherwise some selected step was MANUAL (no hard failure): incomplete.
  err "not all selected steps passed (manual follow-up required)"
  exit 4
}

main "$@"
