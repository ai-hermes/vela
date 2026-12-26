#!/usr/bin/env bash
# D1-D3 lab e2e: tenant quotas, harvest tool snapshots, agent artifacts,
# callbacks and subagent result injection. See samples/e2e/D1-D3-RUNBOOK.md.
#
# Safety: no cluster mutation without --apply. --dry-run prints the plan;
# --self-test runs offline checks only. Quota overrides, the callback endpoint
# and the callback receiver are removed on exit. The e2e tenant and its Agents
# are fixed-name fixtures and are intentionally retained for repeat runs.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
RECEIVER_PY="$SCRIPT_DIR/callback-receiver/receiver.py"
RECEIVER_MANIFEST="$SCRIPT_DIR/callback-receiver/deploy.yaml"

CONTEXT="${KUBE_CONTEXT:-kind-substrate}"
RUNTIME_NS="${RUNTIME_NS:-vela-runtime}"
CONTROL_NS="${CONTROL_NS:-vela-control-plane}"
BASE_URL="${VELA_BASE_URL:-}"
API_PORT="${API_PORT:-18081}"
CLUSTER_ID="${CLUSTER_ID:-d1-d3-lab}"
ATESPACE="${ATESPACE:-vela-runtime}"
CREDENTIAL_REF="${CREDENTIAL_REF:-vela}"
TENANT_ID="${TENANT_ID:-vela-e2e}"
PI_ACTOR_NAME="${PI_ACTOR_NAME:-e2e-probe-pi}"
PI_CHILD_ACTOR_NAME="${PI_CHILD_ACTOR_NAME:-e2e-probe-pi-child}"
OPENAI_ACTOR_NAME="${OPENAI_ACTOR_NAME:-e2e-probe-openai}"
LANGGRAPH_ARTIFACT_ACTOR_NAME="${LANGGRAPH_ARTIFACT_ACTOR_NAME:-e2e-probe-langgraph-artifacts}"
CALLBACK_HOST="${CALLBACK_HOST:-callback-receiver.vela-runtime.svc.cluster.local}"
CALLBACK_URL="https://$CALLBACK_HOST/callbacks"
CALLBACK_TLS_CERT="${CALLBACK_TLS_CERT:-/root/workspace/vela-e2-268e071/.lab-callback/tls.crt}"
CALLBACK_TLS_KEY="${CALLBACK_TLS_KEY:-/root/workspace/vela-e2-268e071/.lab-callback/tls.key}"
CALLBACK_IMAGE="${CALLBACK_IMAGE:-python:3.12-alpine}"
RUN_ID="${RUN_ID:-$(date +%s)}"
TIMEOUT="${E2E_TIMEOUT:-300}"
KEEP_FIXTURES="${KEEP_FIXTURES:-0}"
EVIDENCE_FILE="${EVIDENCE_FILE:-}"
STATE_FILE="${STATE_FILE:-/tmp/vela-e2e-state-${TENANT_ID}.log}"
RUNTIME_COMMIT="${RUNTIME_COMMIT:-268e071}"
LANGGRAPH_LAUNCHER="${LANGGRAPH_LAUNCHER:-lab-only identity launcher wrapping sdk/python/vela_langgraph_adapter; stock examples/langgraph_server.py lacks Substrate identity}"

APPLY=0
SELF_TEST=0
SELECTED_STEPS="all"
SKIP_STEPS=""
declare -a STEP_NAMES=()
declare -A STEP_RESULTS=()
SUMMARY_OK=1
EVIDENCE_LOG="$(mktemp)"
STATE_LOG="$STATE_FILE"
touch "$STATE_LOG"
HTTP_CODE=""
HTTP_BODY=""
HTTP_RETRY_AFTER=""
ADMIN_TOKEN=""
TENANT_KEY=""
TENANT_KEY_ID=""
ctl_port_forward_pid=""

log()    { printf '%s\n' "$*" >&2; }
info()   { printf '==> %s\n' "$*" >&2; }
detail() { printf '    %s\n' "$*" >&2; }
warn()   { printf 'WARN: %s\n' "$*" >&2; }
err()    { printf 'ERROR: %s\n' "$*" >&2; }
pass()   { log "PASS: $*"; }
mark_pass()   { STEP_RESULTS["$1"]="PASS"; }
mark_fail()   { STEP_RESULTS["$1"]="FAIL"; SUMMARY_OK=0; }
mark_skip()   { STEP_RESULTS["$1"]="SKIP"; }
mark_manual() { STEP_RESULTS["$1"]="MANUAL"; }
register_step() { STEP_NAMES+=("$1"); }
record_evidence() { printf '%s=%s\n' "$1" "${2:-}" >> "$EVIDENCE_LOG"; }
state_set() { printf '%s %s\n' "$1" "$(printf '%s' "${2:-}" | openssl base64 -A)" >> "$STATE_LOG"; }
state_get() {
  local v
  v="$(awk -v k="$1" '$1==k {v=$2} END{print v}' "$STATE_LOG")"
  [[ -n "$v" ]] && printf '%s' "$v" | openssl base64 -d -A 2>/dev/null || true
}

usage() {
  cat <<'EOF'
Usage: samples/e2e/run-d1-d3-e2e.sh [--apply] [--dry-run] [--self-test]
       [--steps csv|all] [--skip csv] [--base-url URL] [--tenant ID]
       [--context KUBE_CONTEXT] [--evidence-file FILE] [--keep-fixtures]

Defaults: clusterId=d1-d3-lab, atespace=vela-runtime, tenant=vela-e2e.
Actor probe names: PI_ACTOR_NAME, OPENAI_ACTOR_NAME, LANGGRAPH_ARTIFACT_ACTOR_NAME.
Callback TLS: CALLBACK_TLS_CERT / CALLBACK_TLS_KEY (or pre-create Secret
callback-receiver-tls in vela-runtime).
EOF
}

api_base() { printf '%s' "${BASE_URL:-http://127.0.0.1:$API_PORT}"; }
api_url() { printf '%s%s' "$(api_base)" "${1:-}"; }

api_call() {
  local method="$1" path="$2" token="$3" body="${4:-}" tmp hdr
  tmp="$(mktemp)"; hdr="$(mktemp)"
  if [[ -n "$body" ]]; then
    HTTP_CODE="$(curl -sS -D "$hdr" -o "$tmp" -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      --data "$body" "$(api_url)$path")" || { rm -f "$tmp" "$hdr"; return 1; }
  else
    HTTP_CODE="$(curl -sS -D "$hdr" -o "$tmp" -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $token" "$(api_url)$path")" || { rm -f "$tmp" "$hdr"; return 1; }
  fi
  HTTP_BODY="$(<"$tmp")"
  HTTP_RETRY_AFTER="$(awk 'tolower($1)=="retry-after:" {gsub("\r","",$2); print $2}' "$hdr" | tail -1)"
  rm -f "$tmp" "$hdr"
  return 0
}
admin()  { api_call "$1" "$2" "$ADMIN_TOKEN" "${3:-}"; }
tenant() { api_call "$1" "$2" "$TENANT_KEY" "${3:-}"; }
expect_http() {
  [[ "$HTTP_CODE" == "$1" ]] || { err "$2: HTTP $HTTP_CODE $(printf '%s' "$HTTP_BODY" | head -c 240)"; return 1; }
}

require_tools() {
  local t missing=()
  for t in kubectl jq curl openssl python3; do
    command -v "$t" >/dev/null 2>&1 || missing+=("$t")
  done
  ((${#missing[@]} == 0)) || { err "missing tools: ${missing[*]}"; return 1; }
}

ensure_api_access() {
  [[ -z "$BASE_URL" ]] || { info "using VELA_BASE_URL=$BASE_URL"; return 0; }
  if [[ -z "$ctl_port_forward_pid" ]]; then
    kubectl --context "$CONTEXT" -n "$CONTROL_NS" port-forward svc/control-plane "${API_PORT}:8080" >/dev/null 2>&1 &
    ctl_port_forward_pid=$!
  fi
  local i
  for i in $(seq 1 20); do
    curl -sS -o /dev/null "$(api_url)/healthz" 2>/dev/null && return 0
    sleep 1
  done
  err "control-plane API not reachable at $(api_base)"
  return 1
}
stop_api_access() {
  [[ -z "$ctl_port_forward_pid" ]] || { kill "$ctl_port_forward_pid" >/dev/null 2>&1 || true; ctl_port_forward_pid=""; }
}

resolve_admin_token() {
  if [[ -n "${CONTROL_ADMIN_TOKEN:-}" ]]; then ADMIN_TOKEN="$CONTROL_ADMIN_TOKEN"; return 0; fi
  if [[ -n "${ADMIN_TOKEN_FILE:-}" && -r "$ADMIN_TOKEN_FILE" ]]; then ADMIN_TOKEN="$(<"$ADMIN_TOKEN_FILE")"; return 0; fi
  ADMIN_TOKEN="$(kubectl --context "$CONTEXT" -n "$CONTROL_NS" get secret control-plane-secrets \
    -o jsonpath='{.data.admin-token}' | base64 -d)"
}

issue_tenant_key() {
  [[ -z "${TENANT_API_KEY:-}" ]] || { TENANT_KEY="$TENANT_API_KEY"; return 0; }
  admin POST "/admin/v1/tenants/$TENANT_ID/api-keys" || return 1
  expect_http 201 "issue tenant key" || return 1
  TENANT_KEY_ID="$(jq -r '.id' <<<"$HTTP_BODY")"
  TENANT_KEY="$(jq -r '.key' <<<"$HTTP_BODY")"
}
revoke_tenant_key() {
  [[ -n "$TENANT_KEY_ID" && -z "${TENANT_API_KEY:-}" ]] || return 0
  admin DELETE "/admin/v1/tenants/$TENANT_ID/api-keys/$TENANT_KEY_ID" >/dev/null 2>&1 || \
    warn "could not revoke tenant key $TENANT_KEY_ID"
}

pick_free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'; }
curl_receiver() {
  local path="$1" port pid body i
  port="$(pick_free_port)"
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" port-forward svc/callback-receiver "$port:443" >/dev/null 2>&1 &
  pid=$!
  for i in $(seq 1 20); do curl -sk -o /dev/null "https://127.0.0.1:$port/healthz" 2>/dev/null && break; sleep 1; done
  body="$(curl -sk "https://127.0.0.1:$port$path" 2>/dev/null || true)"
  kill "$pid" >/dev/null 2>&1 || true
  wait "$pid" 2>/dev/null || true
  printf '%s' "$body"
}

# --- fixtures ---------------------------------------------------------------
ensure_tenant() {
  admin POST "/admin/v1/tenants" "$(jq -cn --arg id "$TENANT_ID" '{id:$id}')" || return 1
  [[ "$HTTP_CODE" == "201" || "$HTTP_CODE" == "409" ]] || { err "create tenant: HTTP $HTTP_CODE $HTTP_BODY"; return 1; }
}

ensure_agent() {
  local name="$1" harness="$2" policy="$3" actor="$4" id body
  admin GET "/admin/v1/tenants/$TENANT_ID/agents" || return 1
  id="$(jq -r --arg n "$name" '.agents[]? | select(.agent.name == $n) | .agent.id' <<<"$HTTP_BODY" | head -1)"
  [[ -n "$id" && "$id" != "null" ]] && { printf '%s' "$id"; return 0; }
  body="$(jq -cn --arg n "$name" --arg h "$harness" --arg p "$policy" --arg a "$actor" \
    --arg c "$CLUSTER_ID" --arg s "$ATESPACE" --arg r "$CREDENTIAL_REF" \
    '{name:$n,actorName:$a,clusterId:$c,atespace:$s,credentialRef:$r,harnessAdapter:$h,isolationPolicy:$p}')"
  admin POST "/admin/v1/tenants/$TENANT_ID/agents" "$body" || return 1
  case "$HTTP_CODE" in
    201) jq -r '.agent.id' <<<"$HTTP_BODY"; return 0 ;;
    409|503) return 4 ;;
    *) err "register $name: HTTP $HTTP_CODE $(printf '%s' "$HTTP_BODY" | head -c 200)"; return 1 ;;
  esac
}

ensure_alias() {
  local parent="$1" child="$2" rev="e2e-alias-$RUN_ID" body
  body="$(jq -cn --arg c "$child" --arg r "$rev" '{revisionId:$r,config:{subagents:{worker:$c}}}')"
  admin POST "/admin/v1/tenants/$TENANT_ID/agents/$parent/config-revisions" "$body" || return 1
  [[ "$HTTP_CODE" == "201" || "$HTTP_CODE" == "409" ]] || { err "create alias revision: HTTP $HTTP_CODE $HTTP_BODY"; return 1; }
  admin POST "/admin/v1/tenants/$TENANT_ID/agents/$parent/config-revisions/$rev/activate" || return 1
  expect_http 200 "activate alias revision" || return 1
}

wait_rpm_clear() {
  local i usage
  for i in $(seq 1 35); do
    admin GET "/admin/v1/tenants/$TENANT_ID/quota" || return 1
    usage="$(jq -r '.usage.rpm // 0' <<<"$HTTP_BODY")"
    [[ "$usage" == "0" ]] && return 0
    sleep 2
  done
  err "rpm window did not clear"
  return 1
}
restore_quota() {
  admin PUT "/admin/v1/tenants/$TENANT_ID/quota" '{"maxConcurrent":null,"rpm":null,"dailyTokens":null}' >/dev/null 2>&1 || true
}
suspend_aggregate() {
  admin POST "/admin/v1/tenants/$TENANT_ID/agents/$1/aggregate-bindings/$2/suspend" >/dev/null 2>&1 || true
}

submit_request() {
  local agent="$1" agg="$2" prompt="$3" callback="${4:-}" rid="${5:-}"
  local body
  body="$(jq -cn --arg a "$agg" --arg p "$prompt" --arg c "$callback" --arg r "$rid" \
    '{aggregateId:$a,prompt:$p,callbackUrl:(if $c=="" then null else $c end),requestId:(if $r=="" then null else $r end)}')"
  tenant POST "/v1/agents/$agent/requests" "$body"
}

poll_request() {
  local id="$1" deadline=$((SECONDS + TIMEOUT)) status
  while ((SECONDS < deadline)); do
    tenant GET "/v1/requests/$id" || { sleep 2; continue; }
    status="$(jq -r '.request.status // empty' <<<"$HTTP_BODY")"
    if [[ "$status" == "completed" || "$status" == "failed" ]]; then printf '%s' "$HTTP_BODY"; return 0; fi
    sleep 3
  done
  err "request $id did not reach terminal state in ${TIMEOUT}s"
  return 1
}

request_tools() {
  local id="$1" cursor="" page tmp
  tmp="$(mktemp)"
  while :; do
    if [[ -z "$cursor" ]]; then
      tenant GET "/v1/requests/$id/tools?limit=200" || return 1
    else
      tenant GET "/v1/requests/$id/tools?limit=200&cursor=$(jq -rn --arg c "$cursor" '$c|@uri')" || return 1
    fi
    page="$HTTP_BODY"
    jq -c '.tools[]?' <<<"$page" >> "$tmp"
    cursor="$(jq -r '.nextCursor // empty' <<<"$page")"
    [[ -n "$cursor" ]] || break
  done
  jq -s '.' "$tmp"
  rm -f "$tmp"
}
# --- steps ------------------------------------------------------------------
step_preflight() {
  ((APPLY)) || { detail "dry-run: health, quota, artifact and callback TLS preflight"; return 5; }
  require_tools || return 1
  kubectl --context "$CONTEXT" -n "$CONTROL_NS" rollout status deploy/control-plane-api --timeout=60s >/dev/null \
    || { err "control-plane-api not ready"; return 1; }
  admin GET /healthz; expect_http 200 "healthz" || return 1
  admin GET /readyz; expect_http 200 "readyz" || return 1
  admin GET "/admin/v1/tenants/$TENANT_ID/quota"; expect_http 200 "admin quota" || return 1
  jq -e '.effective and .overrides and .usage' <<<"$HTTP_BODY" >/dev/null || { err "admin quota shape"; return 1; }
  tenant GET /v1/quota; expect_http 200 "tenant quota" || return 1
  jq -e 'has("overrides") | not' <<<"$HTTP_BODY" >/dev/null || { err "tenant quota leaked overrides"; return 1; }
  tenant GET "/v1/artifacts?limit=1"
  if [[ "$HTTP_CODE" == "200" ]]; then
    state_set artifact_ready 1; detail "artifact API ready (signing key + store)"
  else
    state_set artifact_ready 0
    warn "artifact API returned $HTTP_CODE; artifact steps will be MANUAL"
  fi
  if kubectl --context "$CONTEXT" -n "$RUNTIME_NS" get secret callback-receiver-tls >/dev/null 2>&1 \
    || { [[ -r "$CALLBACK_TLS_CERT" && -r "$CALLBACK_TLS_KEY" ]]; }; then
    state_set callback_tls_ready 1; detail "callback TLS material available"
  else
    state_set callback_tls_ready 0; warn "callback TLS secret/files missing; callback steps will be MANUAL"
  fi
  pass "preflight"
}

step_bootstrap() {
  ((APPLY)) || { detail "dry-run: would create tenant/key/agents/alias revision"; return 5; }
  local spec name harness policy actor id rc
  for spec in "parent:pi-durable:dedicated:$PI_ACTOR_NAME" "child:pi-durable:dedicated:$PI_CHILD_ACTOR_NAME" \
    "artifact-openai:openai-agents:dedicated:$OPENAI_ACTOR_NAME" \
    "artifact-langgraph-shared:langgraph:shared:$LANGGRAPH_ARTIFACT_ACTOR_NAME"; do
    IFS=: read -r name harness policy actor <<<"$spec"
    rc=0; id="$(ensure_agent "e2e-$name" "$harness" "$policy" "$actor")" || rc=$?
    if [[ "$rc" == "4" ]]; then
      detail "MANUAL: $harness probe Actor '$actor' unavailable; $name agent not registered"
      state_set "${name}_agent" ""
      continue
    fi
    [[ "$rc" == "0" && -n "$id" ]] || { err "could not ensure agent $name"; return 1; }
    state_set "${name}_agent" "$id"
    detail "agent $name = $id"
  done
  [[ -n "$(state_get parent_agent)" && -n "$(state_get child_agent)" ]] \
    || { err "core agents missing"; return 1; }
  state_set snapshot_agent "$(state_get parent_agent)"
  state_set artifact-pi_agent "$(state_get parent_agent)"
  state_set artifact-langgraph_agent "$(state_get artifact-langgraph-shared_agent)"
  ensure_alias "$(state_get parent_agent)" "$(state_get child_agent)" || return 1
  pass "bootstrap (tenant, key, agents, alias)"
}

step_quota_429() {
  ((APPLY)) || { detail "dry-run: rpm=1, second submit must be 429 + Retry-After"; return 5; }
  wait_rpm_clear || return 1
  admin PUT "/admin/v1/tenants/$TENANT_ID/quota" '{"rpm":1}'; expect_http 200 "set rpm=1" || return 1
  submit_request "$(state_get parent_agent)" "quota-$RUN_ID" "Reply with exactly OK." "" "quota-a-$RUN_ID" || return 1
  expect_http 202 "first request" || { restore_quota; return 1; }
  submit_request "$(state_get parent_agent)" "quota-$RUN_ID" "Reply with exactly OK." "" "quota-b-$RUN_ID" || return 1
  if [[ "$HTTP_CODE" != "429" ]]; then
    err "expected 429 for second request, got $HTTP_CODE: $HTTP_BODY"; restore_quota; return 1
  fi
  jq -e '.quota == "rpm"' <<<"$HTTP_BODY" >/dev/null || { err "429 body: $HTTP_BODY"; restore_quota; return 1; }
  [[ "$HTTP_RETRY_AFTER" =~ ^[0-9]+$ ]] && ((HTTP_RETRY_AFTER >= 1 && HTTP_RETRY_AFTER <= 60)) \
    || { err "Retry-After '$HTTP_RETRY_AFTER' outside 1..60"; restore_quota; return 1; }
  local retry_after="$HTTP_RETRY_AFTER"
  submit_request "$(state_get parent_agent)" "quota-$RUN_ID" "Reply with exactly OK." "" "quota-a-$RUN_ID" || return 1
  expect_http 202 "idempotent replay under quota" || { restore_quota; return 1; }
  jq -e '.created == false' <<<"$HTTP_BODY" >/dev/null || { err "replay created a new request"; restore_quota; return 1; }
  record_evidence "quota_429_retry_after" "$retry_after"
  restore_quota
  suspend_aggregate "$(state_get parent_agent)" "quota-$RUN_ID"
  pass "quota 429 + Retry-After + replay"
}

step_quota_child() {
  ((APPLY)) || { detail "dry-run: child dispatch must inject quota_exceeded"; return 5; }
  local child_agg="quota-child-$RUN_ID" warm
  submit_request "$(state_get child_agent)" "$child_agg" "Reply with exactly OK." "" "warm-child-$RUN_ID" || return 1
  expect_http 202 "warm child aggregate" || return 1
  warm="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  poll_request "$warm" >/dev/null || return 1
  wait_rpm_clear || return 1
  admin PUT "/admin/v1/tenants/$TENANT_ID/quota" '{"rpm":1}'; expect_http 200 "set rpm=1" || return 1
  local parent prompt final tools
  parent="$(state_get parent_agent)"
  prompt='Call the tool call_agent exactly once with agent "worker" and prompt "Reply with the single word done.". After the tool returns, reply with only the tool result text. Do not call any other tool.'
  submit_request "$parent" "$child_agg" "$prompt" "" "quota-child-$RUN_ID" || { restore_quota; return 1; }
  expect_http 202 "parent request" || { restore_quota; return 1; }
  local id; id="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  final="$(poll_request "$id")" || { restore_quota; return 1; }
  tools="$(request_tools "$id")" || { restore_quota; return 1; }
  jq -e '[.[] | select(.name == "call_agent" and .isError == true
      and ((.output // []) | map(.text // "") | join(" ") | contains("quota_exceeded")))] | length > 0' \
    <<<"$tools" >/dev/null \
    || { err "call_agent did not surface quota_exceeded; tools: $(printf '%s' "$tools" | head -c 300)"; restore_quota; return 1; }
  tenant GET "/v1/requests?agentId=$(state_get child_agent)&limit=100" || { restore_quota; return 1; }
  jq -e --arg p "$id" '[.items[]? | select(.parentRequestId == $p)] | length == 0' <<<"$HTTP_BODY" >/dev/null \
    || { err "quota rejection still created a child request"; restore_quota; return 1; }
  record_evidence "quota_child_parent" "$id"
  restore_quota
  suspend_aggregate "$parent" "$child_agg"
  suspend_aggregate "$(state_get child_agent)" "$child_agg"
  pass "child quota_exceeded injected to parent"
}

step_quota_ledger() {
  ((APPLY)) || { detail "dry-run: ledger delta must equal reported usage"; return 5; }
  local before after final expected used_before delta id
  admin GET "/admin/v1/tenants/$TENANT_ID/quota" || return 1
  before="$HTTP_BODY"; used_before="$(jq -r '.usage.dailyTokens' <<<"$before")"
  submit_request "$(state_get parent_agent)" "ledger-$RUN_ID" "Reply with exactly OK." "" "ledger-$RUN_ID" || return 1
  expect_http 202 "ledger request" || return 1
  id="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  final="$(poll_request "$id")" || return 1
  expected="$(jq -r '[.request.result.usage[]? | ((.inputTokens // 0) + (.outputTokens // 0))] | add // 0' <<<"$final")"
  local i
  for i in $(seq 1 20); do
    admin GET "/admin/v1/tenants/$TENANT_ID/quota" || return 1
    after="$HTTP_BODY"
    (( $(jq -r '.usage.dailyTokens' <<<"$after") >= used_before + expected )) && break
    sleep 1
  done
  delta=$(( $(jq -r '.usage.dailyTokens' <<<"$after") - used_before ))
  (( delta > 0 )) || { err "token ledger did not increase (usage reported: $expected)"; return 1; }
  if (( expected > 0 )); then
    (( delta == expected )) || { err "ledger delta $delta != reported usage $expected"; return 1; }
  else
    warn "runtime reported no usage[]; verified increase only"
  fi
  [[ "$(jq -r '.usage.day' <<<"$before")" == "$(jq -r '.usage.day' <<<"$after")" ]] \
    || { err "ledger day changed mid-run"; return 1; }
  tenant GET /v1/quota; expect_http 200 "tenant quota" || return 1
  [[ "$(jq -r '.usage.dailyTokens' <<<"$HTTP_BODY")" == "$(jq -r '.usage.dailyTokens' <<<"$after")" ]] \
    || { err "tenant/admin ledger mismatch"; return 1; }
  admin PUT "/admin/v1/tenants/$TENANT_ID/quota" "$(jq -cn --argjson n "$(jq -r '.usage.dailyTokens' <<<"$after")" '{dailyTokens:$n}')" || return 1
  expect_http 200 "set dailyTokens" || return 1
  submit_request "$(state_get parent_agent)" "ledger-limit-$RUN_ID" "Reply with exactly OK." "" "ledger-limit-$RUN_ID" || return 1
  [[ "$HTTP_CODE" == "429" && "$(jq -r '.quota' <<<"$HTTP_BODY")" == "daily_tokens" ]] \
    || { err "daily_tokens not rejected: $HTTP_CODE $HTTP_BODY"; restore_quota; return 1; }
  [[ "$HTTP_RETRY_AFTER" =~ ^[0-9]+$ ]] && ((HTTP_RETRY_AFTER >= 1 && HTTP_RETRY_AFTER <= 86400)) \
    || { err "daily Retry-After '$HTTP_RETRY_AFTER' invalid"; restore_quota; return 1; }
  record_evidence "token_ledger_delta" "$delta"
  restore_quota
  suspend_aggregate "$(state_get parent_agent)" "ledger-$RUN_ID"
  pass "token ledger accounting ($delta tokens) + daily_tokens 429"
}

step_snapshot() {
  ((APPLY)) || { detail "dry-run: suspend dedicated aggregate, /tools must use snapshot"; return 5; }
  local agent agg id final tools1 tools2 marker="snapshot-$RUN_ID"
  agent="$(state_get snapshot_agent)"; agg="snap-$RUN_ID"
  submit_request "$agent" "$agg" "Use the bash tool to run exactly \`echo $marker\` and reply with only the command's stdout." "" "snap-$RUN_ID" || return 1
  expect_http 202 "snapshot request" || return 1
  id="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  final="$(poll_request "$id")" || return 1
  tenant GET "/v1/requests/$id/tools?limit=200" || return 1
  tools1="$HTTP_BODY"
  [[ "$(jq -r '.source' <<<"$tools1")" == "snapshot" ]] || { err "terminal /tools source != snapshot"; return 1; }
  jq -e --arg m "$marker" '[.tools[] | select(.name == "bash" and ((.output // []) | map(.text // "") | join(" ") | contains($m)))] | length > 0' \
    <<<"$tools1" >/dev/null || { err "snapshot missing bash marker"; return 1; }
  admin POST "/admin/v1/tenants/$TENANT_ID/agents/$agent/aggregate-bindings/$agg/suspend" || true
  admin GET "/admin/v1/tenants/$TENANT_ID/agents/$agent/aggregate-bindings" || return 1
  jq -e --arg a "$agg" '.aggregateBindings[] | select(.aggregateId == $a) | .state == "suspended"' <<<"$HTTP_BODY" >/dev/null \
    || { err "aggregate $agg not suspended after suspend"; return 1; }
  tenant GET "/v1/requests/$id/tools?limit=200" || return 1
  tools2="$HTTP_BODY"
  [[ "$(jq -r '.source' <<<"$tools2")" == "snapshot" ]] || { err "/tools woke actor (source != snapshot)"; return 1; }
  jq -en --argjson a "$(jq -c '.tools' <<<"$tools1")" --argjson b "$(jq -c '.tools' <<<"$tools2")" '$a == $b' >/dev/null \
    || { err "snapshot changed after suspend"; return 1; }
  admin GET "/admin/v1/tenants/$TENANT_ID/agents/$agent/aggregate-bindings" || return 1
  jq -e --arg a "$agg" '.aggregateBindings[] | select(.aggregateId == $a) | .state == "suspended"' <<<"$HTTP_BODY" >/dev/null \
    || { err "GET /tools resumed the actor"; return 1; }
  state_set snapshot_agent "$agent"; state_set snapshot_agg "$agg"
  record_evidence "snapshot_request" "$id"
  pass "sleeping actor served /tools from snapshot without wake"
}

step_callback_receiver() {
  ((APPLY)) || { detail "dry-run: deploy receiver, register endpoint, /test"; return 5; }
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" get secret callback-receiver-tls >/dev/null 2>&1 \
    || [[ -r "$CALLBACK_TLS_CERT" && -r "$CALLBACK_TLS_KEY" ]] \
    || { detail "MANUAL: create callback-receiver-tls or provide CALLBACK_TLS_CERT/KEY"; return 4; }
  local secret_file callback_secret endpoint_id
  callback_secret="$(openssl rand -hex 32)"
  secret_file="$(mktemp)"; chmod 600 "$secret_file"
  printf '%s' "$callback_secret" > "$secret_file"
  if ! kubectl --context "$CONTEXT" -n "$RUNTIME_NS" get secret callback-receiver-tls >/dev/null 2>&1; then
    kubectl --context "$CONTEXT" -n "$RUNTIME_NS" create secret tls callback-receiver-tls \
      --cert="$CALLBACK_TLS_CERT" --key="$CALLBACK_TLS_KEY" --dry-run=client -o yaml \
      | kubectl --context "$CONTEXT" apply -f - || { rm -f "$secret_file"; return 1; }
  fi
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" create secret generic callback-receiver-secret \
    --from-file=secret="$secret_file" \
    --dry-run=client -o yaml | kubectl --context "$CONTEXT" apply -f - || { rm -f "$secret_file"; return 1; }
  rm -f "$secret_file"
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" create configmap callback-receiver-script \
    --from-file=receiver.py="$RECEIVER_PY" --dry-run=client -o yaml \
    | kubectl --context "$CONTEXT" apply -f - || return 1
  sed "s|python:3.12-alpine|$CALLBACK_IMAGE|" "$RECEIVER_MANIFEST" \
    | kubectl --context "$CONTEXT" apply -f - || return 1
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" rollout status deploy/callback-receiver --timeout=120s >/dev/null \
    || { err "callback receiver did not roll out"; return 1; }
  state_set callback_deployed 1
  [[ "$(curl_receiver "/healthz")" == *ok* ]] || { err "receiver healthz failed"; return 1; }
  admin GET "/admin/v1/tenants/$TENANT_ID/callback-endpoints" || return 1
  local old
  for old in $(jq -r --arg u "$CALLBACK_URL" '.endpoints[]? | select(.url == $u) | .id' <<<"$HTTP_BODY"); do
    admin DELETE "/admin/v1/tenants/$TENANT_ID/callback-endpoints/$old" >/dev/null 2>&1 || true
  done
  admin POST "/admin/v1/tenants/$TENANT_ID/callback-endpoints" \
    "$(jq -cn --arg u "$CALLBACK_URL" --arg s "$callback_secret" '{url:$u,secret:$s,events:["request.completed"],timeoutMs:5000}')" || return 1
  if [[ "$HTTP_CODE" == "503" ]]; then
    detail "MANUAL: callback endpoint encryption unavailable; set CONTROL_POLICY_SECRET_KEY"
    return 4
  fi
  expect_http 201 "create callback endpoint" || return 1
  endpoint_id="$(jq -r '.endpoint.id' <<<"$HTTP_BODY")"
  [[ -n "$endpoint_id" ]] || { err "callback endpoint id missing"; return 1; }
  state_set callback_endpoint "$endpoint_id"
  admin POST "/admin/v1/tenants/$TENANT_ID/callback-endpoints/$endpoint_id/test" '{}' || return 1
  expect_http 200 "callback /test" || return 1
  jq -e '.ok == true' <<<"$HTTP_BODY" >/dev/null \
    || { detail "MANUAL: callback /test failed: $(jq -c '{error,statusCode}' <<<"$HTTP_BODY") (check allowlist, CA trust, receiver TLS)"; return 4; }
  state_set callback_endpoint "$endpoint_id"
  state_set callback_url "$CALLBACK_URL"
  pass "callback receiver + endpoint registered and tested"
}

artifact_case() {
  local harness="$1" agent="$2" callback="${3:-}"
  [[ -n "$agent" ]] || { detail "MANUAL: no $harness Agent (probe Actor or adapter template missing)"; return 4; }
  tenant GET "/v1/artifacts?limit=1" || return 1
  [[ "$HTTP_CODE" == "200" ]] || { detail "MANUAL: artifact API HTTP $HTTP_CODE $(printf '%s' "$HTTP_BODY" | head -c 120)"; return 4; }
  local agg="art-$harness-$RUN_ID" name="e2e-$harness-$RUN_ID.txt" content="artifact-$harness-$RUN_ID"
  local prompt id final produced aid uri digest size meta list dl url file sha code hdr
  prompt="Use the write tool to create $name with exactly this content: $content. Then call publish_artifact with path $name, name $name, mediaType text/plain. Reply with only the publish_artifact tool result."
  submit_request "$agent" "$agg" "$prompt" "$callback" "art-$harness-$RUN_ID" || return 1
  expect_http 202 "artifact submit ($harness)" || return 1
  id="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  final="$(poll_request "$id")" || return 1
  [[ "$(jq -r '.request.status' <<<"$final")" == "completed" ]] \
    || { err "artifact request $id ended $(jq -r '.request.status' <<<"$final")"; return 1; }
  produced="$(jq -c '.request.producedArtifacts // []' <<<"$final")"
  jq -e 'length == 1' <<<"$produced" >/dev/null \
    || { err "expected 1 producedArtifact, got: $produced"; return 1; }
  aid="$(jq -r '.[0].artifact.id' <<<"$produced")"
  uri="$(jq -r '.[0].ref.uri' <<<"$produced")"
  digest="$(jq -r '.[0].artifact.digest' <<<"$produced")"
  size="$(jq -r '.[0].artifact.size' <<<"$produced")"
  [[ "$uri" == vela-artifact://* && "$digest" == sha256:* ]] || { err "bad producedArtifact shape: $produced"; return 1; }
  tenant GET "/v1/artifacts/$aid" || return 1
  meta="$HTTP_BODY"
  jq -e --arg id "$id" --arg d "$digest" --argjson s "$size" \
    '.artifact.source == "agent" and .artifact.requestId == $id and .artifact.digest == $d
     and .artifact.size == $s and .artifact.state == "uploaded"' <<<"$meta" >/dev/null \
    || { err "artifact metadata mismatch: $meta"; return 1; }
  tenant GET "/v1/artifacts?source=agent&requestId=$id&limit=100" || return 1
  jq -e --arg a "$aid" '[.items[]? | select(.artifact.id == $a)] | length == 1' <<<"$HTTP_BODY" >/dev/null \
    || { err "source=agent list missing artifact"; return 1; }
  tenant GET "/v1/artifacts?source=upload&requestId=$id&limit=100" || return 1
  jq -e '(.items // []) | length == 0' <<<"$HTTP_BODY" >/dev/null \
    || { err "source=upload filter leaked agent artifact"; return 1; }
  tenant GET "/v1/artifacts/$aid/download-url" || return 1
  dl="$HTTP_BODY"
  expect_http 200 "download-url" || return 1
  url="$(jq -r '.download.url' <<<"$dl")"
  file="$(mktemp)"; hdr="$(mktemp)"
  code="$(curl -sS -D "$hdr" -o "$file" -w '%{http_code}' "$(api_url)$url")"
  [[ "$code" == "200" ]] || { err "download HTTP $code"; rm -f "$file" "$hdr"; return 1; }
  sha="$(openssl dgst -sha256 -hex "$file" | awk '{print $NF}')"
  [[ "sha256:$sha" == "$digest" && "$(wc -c < "$file" | tr -d ' ')" == "$size" ]] \
    || { err "downloaded bytes/digest mismatch"; rm -f "$file" "$hdr"; return 1; }
  grep -qi '^content-type: text/plain' "$hdr" || { err "download Content-Type not text/plain"; rm -f "$file" "$hdr"; return 1; }
  rm -f "$file" "$hdr"
  state_set "${harness}_artifact_request" "$id"
  record_evidence "artifact_${harness}" "$id"
  suspend_aggregate "$agent" "$agg"
  detail "$harness artifact $aid downloaded and digest-verified"
}

step_artifacts_pi() {
  ((APPLY)) || { detail "dry-run: pi-durable publish/import/download"; return 5; }
  local cb=""
  [[ -n "$(state_get callback_endpoint)" ]] && cb="$(state_get callback_url)"
  artifact_case pi-durable "$(state_get artifact-pi_agent)" "$cb" || return $?
  pass "pi-durable artifact publish/import/download"
}
step_artifacts_openai() {
  ((APPLY)) || { detail "dry-run: openai-agents publish/import/download"; return 5; }
  artifact_case openai-agents "$(state_get artifact-openai_agent)" || return $?
  pass "openai-agents artifact publish/import/download"
}
step_artifacts_langgraph() {
  ((APPLY)) || { detail "dry-run: LangGraph publish/import/download"; return 5; }
  artifact_case langgraph "$(state_get artifact-langgraph_agent)" || return $?
  pass "LangGraph artifact publish/import/download (lab identity launcher)"
}

sse_completed() {
  { curl -sN --max-time 10 -H "Authorization: Bearer $TENANT_KEY" -H 'Accept: text/event-stream' \
      "$(api_url)/v1/requests/$1/events" 2>/dev/null || true; } \
    | awk '/^event: request/{req=1;next} /^event: /{req=0} req && /^data: /{sub(/^data: /,""); print}' \
    | jq -cs 'map(select(.status == "completed"))[0] // empty'
}

step_callback_sse() {
  ((APPLY)) || { detail "dry-run: callback + SSE producedArtifacts payloads"; return 5; }
  local id events frame uri
  id="$(state_get pi-durable_artifact_request)"
  [[ -n "$id" ]] || { detail "MANUAL: no pi artifact request available"; return 4; }
  tenant GET "/v1/requests/$id" || return 1
  uri="$(jq -r '.request.producedArtifacts[0].ref.uri' <<<"$HTTP_BODY")"
  local i
  for i in $(seq 1 20); do
    events="$(curl_receiver "/events?requestId=$id")"
    jq -e '.events[]? | select(.event == "request.completed")' <<<"$events" >/dev/null && break
    sleep 1
  done
  jq -e --arg u "$uri" '.events[] | select(.event == "request.completed")
      | .request.producedArtifacts[0].ref.uri == $u' <<<"$events" >/dev/null \
    || { err "callback payload missing producedArtifact $uri: $(printf '%s' "$events" | head -c 240)"; return 1; }
  tenant GET "/v1/callback-deliveries?requestId=$id&event=request.completed&limit=10" || return 1
  jq -e '[.items[]? | select(.status == "delivered")] | length >= 1' <<<"$HTTP_BODY" >/dev/null \
    || { err "callback delivery not delivered: $HTTP_BODY"; return 1; }
  frame="$(sse_completed "$id")"
  jq -e --arg u "$uri" '.status == "completed" and .producedArtifacts[0].ref.uri == $u' <<<"$frame" >/dev/null \
    || { err "SSE terminal frame missing producedArtifact: $frame"; return 1; }
  record_evidence "callback_sse_request" "$id"
  pass "callback + terminal SSE carry producedArtifacts"
}

step_artifact_child() {
  ((APPLY)) || { detail "dry-run: child artifact ref injected into parent call_agent result"; return 5; }
  local parent child child_prompt parent_prompt id final tools list child_id child_uri
  parent="$(state_get parent_agent)"; child="$(state_get child_agent)"
  submit_request "$child" "child-art-$RUN_ID" "Reply with exactly OK." "" "warm-child-art-$RUN_ID" || return 1
  expect_http 202 "warm child artifact aggregate" || return 1
  poll_request "$(jq -r '.request.id' <<<"$HTTP_BODY")" >/dev/null || return 1
  child_prompt="Use the write tool to create child-$RUN_ID.txt with exactly this content: child-$RUN_ID. Then call publish_artifact with path child-$RUN_ID.txt, name child-$RUN_ID.txt, mediaType text/plain. Reply with only the publish_artifact tool result."
  parent_prompt="Call the tool call_agent exactly once with agent \"worker\" and the following prompt: $child_prompt. After the tool returns, reply with only the tool result text. Do not call any other tool."
  submit_request "$parent" "child-art-$RUN_ID" "$parent_prompt" "" "child-art-$RUN_ID" || return 1
  expect_http 202 "child-artifact parent" || return 1
  id="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  final="$(poll_request "$id")" || return 1
  tenant GET "/v1/requests?agentId=$child&limit=100" || return 1
  list="$HTTP_BODY"
  child_id="$(jq -r --arg p "$id" '[.items[]? | select(.parentRequestId == $p)] | .[0].id' <<<"$list")"
  [[ -n "$child_id" && "$child_id" != "null" ]] || { err "child request not created for parent $id"; return 1; }
  tenant GET "/v1/requests/$child_id" || return 1
  jq -e '(.request.producedArtifacts // []) | length == 1' <<<"$HTTP_BODY" >/dev/null \
    || { err "child produced no artifact: $HTTP_BODY"; return 1; }
  child_uri="$(jq -r '.request.producedArtifacts[0].ref.uri' <<<"$HTTP_BODY")"
  jq -e '(.request.producedArtifacts // []) | length == 0' <<<"$final" >/dev/null \
    || { err "child artifact leaked into parent producedArtifacts"; return 1; }
  tools="$(request_tools "$id")" || return 1
  jq -e --arg u "$child_uri" '[.[] | select(.name == "call_agent")
      | ((.output // []) | map(.text // "") | join(" "))] | join(" ") | contains($u)' <<<"$tools" >/dev/null \
    || { err "parent call_agent result missing child ref $child_uri"; return 1; }
  record_evidence "artifact_child_parent" "$id"
  record_evidence "artifact_child_request" "$child_id"
  suspend_aggregate "$parent" "child-art-$RUN_ID"
  suspend_aggregate "$child" "child-art-$RUN_ID"
  pass "child artifact ref injected into parent subagent result"
}

step_self_test() {
  local rc=0
  info "self-test: offline validation"
  bash -n "${BASH_SOURCE[0]}" || rc=1
  python3 -m py_compile "$RECEIVER_PY" || rc=1
  rm -rf "$SCRIPT_DIR/callback-receiver/__pycache__"
  python3 "$RECEIVER_PY" --self-test || rc=1
  if python3 -c 'import yaml' 2>/dev/null; then
    python3 - "$RECEIVER_MANIFEST" <<'PY' || rc=1
import sys, yaml
with open(sys.argv[1]) as f:
    list(yaml.safe_load_all(f))
print("yaml ok:", sys.argv[1])
PY
  fi
  ((rc == 0)) && info "self-test PASS" || err "self-test FAIL"
  return $rc
}

step_in_selection() {
  [[ "$SELECTED_STEPS" == "all" ]] && return 0
  [[ ",$SELECTED_STEPS," == *",$1,"* ]]
}
run_step() {
  local name="$1"; shift
  step_in_selection "$name" || return 0
  [[ -z "$SKIP_STEPS" || ",$SKIP_STEPS," != *",$name,"* ]] || { log "SKIP (--skip): $name"; return 0; }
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

CORE_STEPS=(quota-429 quota-child quota-ledger snapshot callback-receiver artifacts-pi
  artifacts-openai artifacts-langgraph callback-sse artifact-child)

write_evidence() {
  [[ -n "$EVIDENCE_FILE" ]] || return 0
  local out ev
  ev="$(jq -Rn 'reduce inputs as $l ({}; ($l|split("=")) as $p | .[$p[0]] = ($p[1:]|join("=")))' "$EVIDENCE_LOG" 2>/dev/null || printf '{}')"
  out="$(jq -cn --arg run "$(date -u +%FT%TZ)" --arg ctx "$CONTEXT" --arg tenant "$TENANT_ID" \
    --arg cluster "$CLUSTER_ID" --arg rc "$RUNTIME_COMMIT" --arg lg "$LANGGRAPH_LAUNCHER" \
    --argjson ev "$ev" \
    '{run:$run,context:$ctx,tenant:$tenant,clusterId:$cluster,runtimeCommit:$rc,
      langgraphLauncher:$lg,evidence:$ev}')"
  printf '%s\n' "$out" > "$EVIDENCE_FILE"
  log "evidence written to $EVIDENCE_FILE"
}

cleanup() {
  set +e
  if ((APPLY)); then
    restore_quota
    local agent agg cb
    agent="$(state_get snapshot_agent)"; agg="$(state_get snapshot_agg)"
    if [[ -n "$agent" && -n "$agg" ]]; then
      admin POST "/admin/v1/tenants/$TENANT_ID/agents/$agent/aggregate-bindings/$agg/resume" >/dev/null 2>&1 || true
    fi
    cb="$(state_get callback_endpoint)"
    if [[ "$KEEP_FIXTURES" != "1" && -n "$cb" ]]; then
      admin DELETE "/admin/v1/tenants/$TENANT_ID/callback-endpoints/$cb" >/dev/null 2>&1 || true
      state_set callback_endpoint ""
      state_set callback_url ""
    fi
    if [[ "$KEEP_FIXTURES" != "1" && "$(state_get callback_deployed)" == "1" ]]; then
      kubectl --context "$CONTEXT" -n "$RUNTIME_NS" delete deploy/callback-receiver svc/callback-receiver \
        cm/callback-receiver-script secret/callback-receiver-secret --ignore-not-found=true >/dev/null 2>&1
    fi
    revoke_tenant_key
  fi
  stop_api_access
  rm -f "$EVIDENCE_LOG" "${EVIDENCE_LOG}.tools"
}
trap cleanup EXIT

main() {
  if ((SELF_TEST)); then step_self_test; exit $?; fi
  require_tools || exit 1
  if ((APPLY == 0)); then
    info "plan (no --apply): preflight, bootstrap, quota-429, quota-child, quota-ledger,"
    info "snapshot, callback-receiver, artifacts-pi/openai/langgraph, callback-sse, artifact-child"
    exit 5
  fi
  resolve_admin_token || { err "cannot resolve admin token"; exit 1; }
  ensure_api_access || exit 1
  ensure_tenant || exit 1
  issue_tenant_key || { err "cannot issue tenant key"; exit 1; }
  info "context=$CONTEXT cluster=$CLUSTER_ID tenant=$TENANT_ID run=$RUN_ID"
  run_step preflight step_preflight
  run_step bootstrap step_bootstrap
  run_step quota-429 step_quota_429
  run_step quota-child step_quota_child
  run_step quota-ledger step_quota_ledger
  run_step snapshot step_snapshot
  run_step callback-receiver step_callback_receiver
  run_step artifacts-pi step_artifacts_pi
  run_step artifacts-openai step_artifacts_openai
  run_step artifacts-langgraph step_artifacts_langgraph
  run_step callback-sse step_callback_sse
  run_step artifact-child step_artifact_child
  info "--- summary ---"
  local name res unverified=0 selected=0 passed=0 skipped=0
  for name in "${STEP_NAMES[@]}"; do
    [[ -n "${STEP_RESULTS[$name]:-}" ]] || continue
    printf '  %-22s %s\n' "$name" "${STEP_RESULTS[$name]}"
    selected=$((selected + 1))
    case "${STEP_RESULTS[$name]}" in PASS) passed=$((passed + 1));; SKIP) skipped=$((skipped + 1));; esac
  done
  write_evidence
  if ((SUMMARY_OK == 0)); then err "one or more steps FAILED"; exit 1; fi
  for name in "${CORE_STEPS[@]}"; do
    step_in_selection "$name" || continue
    res="${STEP_RESULTS[$name]:-}"
    [[ "$res" == "PASS" ]] || { err "core check '$name' is ${res:-SKIPPED} (not accepted)"; unverified=1; }
  done
  ((unverified)) && { err "lab run NOT accepted"; exit 4; }
  if ((selected == 0 || skipped == selected)); then info "no checks ran"; exit 5; fi
  ((passed == selected)) && { info "all selected steps passed"; exit 0; }
  err "not all selected steps passed"; exit 4
}

register_step preflight
register_step bootstrap
register_step quota-429
register_step quota-child
register_step quota-ledger
register_step snapshot
register_step callback-receiver
register_step artifacts-pi
register_step artifacts-openai
register_step artifacts-langgraph
register_step callback-sse
register_step artifact-child

while (($#)); do
  case "$1" in
    --apply) APPLY=1; shift ;;
    --dry-run) shift ;;
    --self-test) SELF_TEST=1; shift ;;
    --steps) SELECTED_STEPS="${2:?--steps requires value}"; shift 2 ;;
    --skip) SKIP_STEPS="${2:?--skip requires value}"; shift 2 ;;
    --base-url) BASE_URL="${2:?--base-url requires value}"; shift 2 ;;
    --tenant) TENANT_ID="${2:?--tenant requires value}"; shift 2 ;;
    --context) CONTEXT="${2:?--context requires value}"; shift 2 ;;
    --evidence-file) EVIDENCE_FILE="${2:?--evidence-file requires value}"; shift 2 ;;
    --keep-fixtures) KEEP_FIXTURES=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) err "unknown argument: $1"; usage; exit 2 ;;
  esac
done

main
