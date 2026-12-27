#!/usr/bin/env bash
# D1-D3 lab e2e: tenant quotas, harvest tool snapshots, agent artifacts,
# callbacks and subagent result injection. See samples/e2e/D1-D3-RUNBOOK.md.
#
# Safety: no cluster mutation without --apply. --dry-run prints the plan;
# --self-test runs offline checks only. Quota overrides, the callback endpoint
# and the callback receiver are restored or removed on exit. The e2e tenant and
# dedicated Agent registrations are retained for repeat runs.
set -euo pipefail

if ((BASH_VERSINFO[0] < 4)); then
  printf 'Bash 4 or later is required.\n' >&2
  exit 2
fi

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
LANGGRAPH_ARTIFACT_ACTOR_NAME="${LANGGRAPH_ARTIFACT_ACTOR_NAME:-e2e-probe-langgraph-stock}"
CALLBACK_HOST="${CALLBACK_HOST:-callback-receiver.vela-runtime.svc.cluster.local}"
CALLBACK_URL="https://$CALLBACK_HOST/callbacks"
CALLBACK_TLS_CERT="${CALLBACK_TLS_CERT:-}"
CALLBACK_TLS_KEY="${CALLBACK_TLS_KEY:-}"
CALLBACK_IMAGE="${CALLBACK_IMAGE:-python:3.12-alpine}"
RUN_ID="$(date -u +%Y%m%d-%H%M%S)-$(openssl rand -hex 4)"
TIMEOUT="${E2E_TIMEOUT:-300}"
KEEP_FIXTURES="${KEEP_FIXTURES:-0}"
EVIDENCE_FILE="${EVIDENCE_FILE:-}"
RUNTIME_COMMIT="${RUNTIME_COMMIT:-}"
RUNTIME_EXPECTED_DIGESTS="${RUNTIME_EXPECTED_DIGESTS:-"{}"}"
SNAPSHOT_DB_DEPLOYMENT="${SNAPSHOT_DB_DEPLOYMENT:-}"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/vela-d1-d3-$RUN_ID.XXXXXXXX")"

APPLY=0
SELF_TEST=0
SELECTED_STEPS="all"
SKIP_STEPS=""
declare -a STEP_NAMES=()
declare -A STEP_RESULTS=()
SUMMARY_OK=1
REPORT_READY=0
EVIDENCE_LOG="$WORK_DIR/evidence"
IMAGE_EVIDENCE_LOG="$WORK_DIR/runtime-images.jsonl"
STATE_LOG="$WORK_DIR/state"
touch "$EVIDENCE_LOG" "$IMAGE_EVIDENCE_LOG" "$STATE_LOG" "$WORK_DIR/aggregates" "$WORK_DIR/requests" "$WORK_DIR/callback-resources"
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

Apply requires RUNTIME_COMMIT (expected revision). Optionally set
RUNTIME_EXPECTED_DIGESTS to a JSON object mapping harnesses to trusted build digests.
The snapshot step needs SNAPSHOT_DB_DEPLOYMENT.
The LangGraph step uses the stock Actor (see D1-D3-RUNBOOK.md).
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
  admin DELETE "/admin/v1/tenants/$TENANT_ID/api-keys/$TENANT_KEY_ID" && expect_http 204 "revoke tenant key"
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
  local name="$1" harness="$2" policy="$3" actor="$4" uid="${5:-}" existing body id
  admin GET "/admin/v1/tenants/$TENANT_ID/agents" || return 1
  expect_http 200 "list Agents" || return 1
  existing="$(jq -c --arg n "$name" --arg uid "$uid" --arg cluster "$CLUSTER_ID" '
    first(.agents[] | select(.agent.name == $n or
      ($uid != "" and .binding.clusterId == $cluster and .binding.actorUid == $uid)))' <<<"$HTTP_BODY")" || return 1
  if [[ -n "$existing" ]]; then
    id="$(jq -er '.agent.id' <<<"$existing")" || return 1
    if [[ "$harness" == langgraph ]]; then
      langgraph_registration_matches "$actor" "$uid" <<<"$existing" \
        || { err "existing Agent $name does not match the configured LangGraph fixture"; return 1; }
      if ! jq -e '.agent.enabled == true' <<<"$existing" >/dev/null; then
        jq -e --arg name "$name" '.agent.name == $name and .agent.enabled == false' <<<"$existing" >/dev/null \
          || { err "the LangGraph Actor is bound to a disabled Agent outside this fixture"; return 1; }
        state_set langgraph_disable_agent "$id"
        admin PATCH "/admin/v1/tenants/$TENANT_ID/agents/$id" '{"enabled":true}' \
          && expect_http 200 "enable LangGraph Agent" || return 1
      fi
      record_evidence langgraph_registration reused
    fi
    printf '%s\n' "$id"
    return 0
  fi
  body="$(jq -cn --arg n "$name" --arg h "$harness" --arg p "$policy" --arg a "$actor" \
    --arg c "$CLUSTER_ID" --arg s "$ATESPACE" --arg r "$CREDENTIAL_REF" \
    '{name:$n,actorName:$a,clusterId:$c,atespace:$s,credentialRef:$r,harnessAdapter:$h,isolationPolicy:$p}')"
  admin POST "/admin/v1/tenants/$TENANT_ID/agents" "$body" || return 1
  case "$HTTP_CODE" in
    201)
      id="$(jq -er '.agent.id' <<<"$HTTP_BODY")" || return 1
      if [[ "$harness" == langgraph ]]; then
        state_set langgraph_disable_agent "$id"
        langgraph_registration_matches "$actor" "$uid" <<<"$HTTP_BODY" \
          && jq -e '.agent.enabled == true' <<<"$HTTP_BODY" >/dev/null \
          || { err "LangGraph registration response does not match the configured fixture"; return 1; }
        record_evidence langgraph_registration 201
      fi
      printf '%s\n' "$id"
      ;;
    503) return 4 ;;
    *) err "register $name: HTTP $HTTP_CODE $(printf '%s' "$HTTP_BODY" | head -c 200)"; return 1 ;;
  esac
}

langgraph_registration_matches() {
  jq -e --arg actor "$1" --arg uid "$2" --arg cluster "$CLUSTER_ID" --arg space "$ATESPACE" --arg cred "$CREDENTIAL_REF" '
    .agent.harnessAdapter == "langgraph" and .agent.isolationPolicy == "shared"
    and .binding.actorName == $actor and .binding.clusterId == $cluster
    and .binding.atespace == $space and .binding.credentialRef == $cred
    and $uid != "" and .binding.actorUid == $uid' >/dev/null
}

ensure_alias() {
  local parent="$1" child="$2" rev="e2e-worker-$2" body path="/admin/v1/tenants/$TENANT_ID/agents/$1/config-revisions"
  admin GET "$path/active" || return 1
  if [[ "$HTTP_CODE" == 200 ]] && jq -e --arg c "$child" '.revision.config.subagents == {worker:$c}' <<<"$HTTP_BODY" >/dev/null; then
    return 0
  fi
  [[ "$HTTP_CODE" == 200 || "$HTTP_CODE" == 404 ]] || { err "lookup active alias revision: HTTP $HTTP_CODE"; return 1; }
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
set_quota() {
  local path="/admin/v1/tenants/$TENANT_ID/quota" original changed first=0
  if [[ ! -f "$WORK_DIR/quota" ]]; then
    admin GET "$path" && expect_http 200 "read quota overrides" || return 1
    original="$(python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["overrides"]))' <<<"$HTTP_BODY")" || return 1
    changed="$(python3 -c 'import json, sys; before=json.load(sys.stdin); print(any(before[k] != v for k, v in json.loads(sys.argv[1]).items()))' \
      "$1" <<<"$original")" || return 1
    [[ "$changed" == True ]] || return 0
    printf '%s\n' "$original" > "$WORK_DIR/quota" || return 1
    first=1
  fi
  # Keep the original when a transport or server error leaves the outcome unknown.
  admin PUT "$path" "$1" || return 1
  if ((first)) && [[ "$HTTP_CODE" == 4?? ]]; then rm "$WORK_DIR/quota"; fi
  expect_http 200 "set quota overrides"
}

restore_quota() {
  [[ -f "$WORK_DIR/quota" ]] || return 0
  admin PUT "/admin/v1/tenants/$TENANT_ID/quota" "$(<"$WORK_DIR/quota")" && expect_http 200 "restore quota overrides" || return 1
  python3 -c 'import json, sys; sys.exit(json.load(sys.stdin)["overrides"] != json.load(open(sys.argv[1])))' \
    "$WORK_DIR/quota" <<<"$HTTP_BODY" || { err "restored quota overrides differ from the original"; return 1; }
  rm "$WORK_DIR/quota"
}

binding_path() { printf '/admin/v1/tenants/%s/agents/%s/aggregate-bindings' "$TENANT_ID" "$1"; }

submit_request() {
  local agent="$1" agg="$2" prompt="$3" callback="${4:-}" rid="${5:-}"
  local body
  body="$(jq -cn --arg a "$agg" --arg p "$prompt" --arg c "$callback" --arg r "$rid" \
    '{aggregateId:$a,prompt:$p,callbackUrl:(if $c=="" then null else $c end),requestId:(if $r=="" then null else $r end)}')"
  if [[ "$agent" != "$(state_get artifact-langgraph_agent)" ]]; then
    printf '%s %s\n' "$agent" "$agg" >> "$WORK_DIR/aggregates"
  fi
  tenant POST "/v1/agents/$agent/requests" "$body" || return 1
  if [[ "$HTTP_CODE" == 202 ]]; then
    jq -er '.request.id' <<<"$HTTP_BODY" >> "$WORK_DIR/requests" || return 1
  fi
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
    expect_http 200 "request tools" || { rm -f "$tmp"; return 1; }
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
    "artifact-openai:openai-agents:dedicated:$OPENAI_ACTOR_NAME"; do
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
  state_set artifact-pi_agent "$(state_get parent_agent)"
  ensure_alias "$(state_get parent_agent)" "$(state_get child_agent)" || return 1
  pass "bootstrap (tenant, key, agents, alias)"
}

step_quota_429() {
  local agent agg="quota-$RUN_ID" id retry_after
  local prompt='Use the bash tool to run exactly `sleep 20` once, then reply with exactly OK.'
  agent="$(state_get parent_agent)"
  wait_rpm_clear || return 1
  set_quota '{"maxConcurrent":1,"rpm":1}' || return 1
  submit_request "$agent" "$agg" "$prompt" "" "quota-a-$RUN_ID" || return 1
  expect_http 202 "first request" || return 1
  id="$(jq -er '.request.id' <<<"$HTTP_BODY")" || return 1
  submit_request "$agent" "$agg" "Reply with exactly OK." "" "quota-b-$RUN_ID" || return 1
  expect_http 429 "concurrent quota" && jq -e '.quota == "concurrent"' <<<"$HTTP_BODY" >/dev/null \
    && [[ "$HTTP_RETRY_AFTER" == 5 ]] || { err "expected concurrent quota and Retry-After 5"; return 1; }
  record_evidence concurrent_retry_after "$HTTP_RETRY_AFTER"
  set_quota '{"maxConcurrent":0}' || return 1
  submit_request "$agent" "$agg" "Reply with exactly OK." "" "quota-b-$RUN_ID" || return 1
  expect_http 429 "RPM quota" && jq -e '.quota == "rpm"' <<<"$HTTP_BODY" >/dev/null \
    || { err "expected rpm quota"; return 1; }
  [[ "$HTTP_RETRY_AFTER" =~ ^[0-9]+$ ]] && ((HTTP_RETRY_AFTER >= 1 && HTTP_RETRY_AFTER <= 60)) \
    || { err "Retry-After '$HTTP_RETRY_AFTER' outside 1..60"; return 1; }
  retry_after="$HTTP_RETRY_AFTER"
  submit_request "$agent" "$agg" "$prompt" "" "quota-a-$RUN_ID" || return 1
  expect_http 202 "idempotent replay under quota" || return 1
  jq -e --arg id "$id" '.created == false and .request.id == $id' <<<"$HTTP_BODY" >/dev/null \
    || { err "replay did not return the original request"; return 1; }
  poll_request "$id" >/dev/null || return 1
  record_evidence quota_429_retry_after "$retry_after"
  pass "concurrent and RPM quota 429 + Retry-After + replay"
}

step_quota_child() {
  ((APPLY)) || { detail "dry-run: child dispatch must inject quota_exceeded"; return 5; }
  local child_agg="quota-child-$RUN_ID" warm
  submit_request "$(state_get child_agent)" "$child_agg" "Reply with exactly OK." "" "warm-child-$RUN_ID" || return 1
  expect_http 202 "warm child aggregate" || return 1
  warm="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  poll_request "$warm" >/dev/null || return 1
  wait_rpm_clear || return 1
  set_quota '{"rpm":1}' || return 1
  local parent prompt tools
  parent="$(state_get parent_agent)"
  prompt='Call the tool call_agent exactly once with agent "worker" and prompt "Reply with the single word done.". After the tool returns, reply with only the tool result text. Do not call any other tool.'
  submit_request "$parent" "$child_agg" "$prompt" "" "quota-child-$RUN_ID" || return 1
  expect_http 202 "parent request" || return 1
  local id; id="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  poll_request "$id" >/dev/null || return 1
  tools="$(request_tools "$id")" || return 1
  jq -e '[.[] | select(.name == "call_agent" and .isError == true
      and ((.output // []) | map(.text // "") | join(" ") | contains("quota_exceeded") and contains("tenant quota exceeded: rpm")))] | length > 0' \
    <<<"$tools" >/dev/null \
    || { err "call_agent did not surface quota_exceeded; tools: $(printf '%s' "$tools" | head -c 300)"; return 1; }
  tenant GET "/v1/requests?agentId=$(state_get child_agent)&limit=100" || return 1
  jq -e --arg p "$id" '[.items[]? | select(.parentRequestId == $p)] | length == 0' <<<"$HTTP_BODY" >/dev/null \
    || { err "quota rejection still created a child request"; return 1; }
  record_evidence "quota_child_parent" "$id"
  record_evidence quota_child_dimension rpm
  pass "child quota_exceeded injected to parent"
}

step_quota_ledger() {
  ((APPLY)) || { detail "dry-run: ledger delta must equal reported usage"; return 5; }
  local before after final expected used_before delta id day start end retry lower upper view
  day="$(date -u +%F)"
  admin GET "/admin/v1/tenants/$TENANT_ID/quota" || return 1
  expect_http 200 "ledger baseline" || return 1
  before="$HTTP_BODY"; used_before="$(jq -r '.usage.dailyTokens' <<<"$before")"
  submit_request "$(state_get parent_agent)" "ledger-$RUN_ID" "Reply with exactly OK." "" "ledger-$RUN_ID" || return 1
  expect_http 202 "ledger request" || return 1
  id="$(jq -r '.request.id' <<<"$HTTP_BODY")"
  final="$(poll_request "$id")" || return 1
  expected="$(jq -r '[.request.result.usage[]? | ((.inputTokens // 0) + (.outputTokens // 0))] | add // 0' <<<"$final")"
  ((expected > 0)) || { err "runtime reported no positive usage[]"; return 1; }
  local i
  for i in $(seq 1 20); do
    admin GET "/admin/v1/tenants/$TENANT_ID/quota" || return 1
    after="$HTTP_BODY"
    (( $(jq -r '.usage.dailyTokens' <<<"$after") >= used_before + expected )) && break
    sleep 1
  done
  delta=$(( $(jq -r '.usage.dailyTokens' <<<"$after") - used_before ))
  ((delta == expected)) || { err "ledger delta $delta != reported usage $expected"; return 1; }
  tenant GET /v1/quota && expect_http 200 "tenant quota" || return 1
  for view in "$before" "$after" "$HTTP_BODY"; do
    jq -e --arg day "$day" '.usage.day == $day' <<<"$view" >/dev/null \
      || { err "ledger day does not equal UTC day $day"; return 1; }
  done
  [[ "$day" == "$(date -u +%F)" ]] || { err "UTC day changed during ledger test"; return 1; }
  local total
  total="$(jq -r '.usage.dailyTokens' <<<"$after")"
  jq -e --argjson total "$total" '.usage.dailyTokens == $total' <<<"$HTTP_BODY" >/dev/null \
    || { err "tenant/admin ledger mismatch"; return 1; }
  set_quota "{\"dailyTokens\":$total}" || return 1
  start="$(date -u +%s)"
  submit_request "$(state_get parent_agent)" "ledger-limit-$RUN_ID" "Reply with exactly OK." "" "ledger-limit-$RUN_ID" || return 1
  end="$(date -u +%s)"
  expect_http 429 "daily tokens quota" && jq -e '.quota == "daily_tokens"' <<<"$HTTP_BODY" >/dev/null \
    || { err "expected daily_tokens quota"; return 1; }
  retry="$HTTP_RETRY_AFTER"
  lower=$((86400 - end % 86400 - 2))
  upper=$((86400 - start % 86400 + 2))
  [[ "$retry" =~ ^[0-9]+$ ]] && ((start / 86400 == end / 86400 && retry >= 1 && retry <= 86400 && retry >= lower && retry <= upper)) \
    || { err "daily Retry-After '$retry' outside UTC-midnight bounds $lower..$upper"; return 1; }
  record_evidence token_ledger_delta "$delta"
  record_evidence token_ledger_day "$day"
  record_evidence daily_tokens_retry_after "$retry"
  pass "token ledger accounting ($delta tokens) + daily_tokens 429"
}

snapshot_sql() {
  kubectl --context "$CONTEXT" -n "$CONTROL_NS" exec -i "deployment/$SNAPSHOT_DB_DEPLOYMENT" -c postgres -- \
    sh -c 'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"' psql "$@"
}

actor_worker_state() {
  kubectl-ate get actor "$1" --context "$CONTEXT" -a "$ATESPACE" -o json | jq -ce '
    {phase:.status.state, pod:(.status.workerAssignment.workerPod // null),
     podUid:(.status.workerAssignment.workerPodUid // null), generation:.status.lastAssignedGeneration}'
}

runtime_template_image() {
  local actor="$1" uid="$2" ref template space
  ref="$(kubectl-ate get actor "$actor" --context "$CONTEXT" -a "$ATESPACE" -o json 2>/dev/null \
    | jq -ce --arg uid "$uid" '
      select($uid != "" and .metadata.uid == $uid) | (.actorTemplate // .actor_template)
      | select(.name and .atespace)')" || return 1
  template="$(jq -r '.name' <<<"$ref")"
  space="$(jq -r '.atespace' <<<"$ref")"
  kubectl-ate get actor-template "$template" --context "$CONTEXT" -a "$space" -o json 2>/dev/null \
    | jq -er '
      .containers | if length == 1 then .[0].image else .[] | select(.name == "runtime") | .image end
      | strings | select(test("^[a-zA-Z0-9._:/-]+@sha256:[0-9a-f]{64}$"))'
}

runtime_digest_comparison() {
  if [[ -z "$1" ]]; then
    printf '%s' "image-unavailable"
  elif [[ -z "$2" ]]; then
    printf '%s' "expected-digest-unavailable"
  elif [[ "$1" == "$2" ]]; then
    printf '%s' "match"
  else
    printf '%s' "mismatch"
  fi
}

check_runtime_image() {
  local harness="$1" agent="$2" agg="$3" request="$4"
  local binding actor="" uid="" image="" digest="" expected comparison
  if [[ "$harness" == langgraph ]]; then
    if admin GET "/admin/v1/tenants/$TENANT_ID/agents" && [[ "$HTTP_CODE" == 200 ]]; then
      binding="$(jq -c --arg id "$agent" '.agents[] | select(.agent.id == $id) | .binding' <<<"$HTTP_BODY")"
    fi
  elif admin GET "$(binding_path "$agent")" && [[ "$HTTP_CODE" == 200 ]]; then
    binding="$(jq -c --arg agg "$agg" '.aggregateBindings[] | select(.aggregateId == $agg)' <<<"$HTTP_BODY")"
  fi
  actor="$(jq -r '.actorName // empty' <<<"${binding:-}")"
  uid="$(jq -r '.actorUid // empty' <<<"${binding:-}")"
  expected="$(jq -r --arg h "$harness" '.[$h] // empty' <<<"$RUNTIME_EXPECTED_DIGESTS")" || return 1
  if [[ -n "$actor" ]] && image="$(runtime_template_image "$actor" "$uid")"; then
    digest="${image##*@}"
  fi
  comparison="$(runtime_digest_comparison "$digest" "$expected")"
  jq -cn --arg h "$harness" --arg request "$request" --arg revision "$RUNTIME_COMMIT" \
    --arg image "$image" --arg digest "$digest" --arg expected "$expected" --arg comparison "$comparison" '
      def optional: if . == "" then null else . end;
      {harness:$h,requestId:$request,source:"actor-template",expectedRevision:$revision,
       image:($image|optional),digest:($digest|optional),expectedDigest:($expected|optional),
       comparison:$comparison}' >> "$IMAGE_EVIDENCE_LOG" || return 1
  case "$comparison" in
    match) detail "$harness ActorTemplate digest matches the supplied digest for $RUNTIME_COMMIT" ;;
    mismatch) err "$harness ActorTemplate digest differs from the supplied digest for $RUNTIME_COMMIT"; return 1 ;;
    *) warn "$harness runtime revision unverified ($comparison)" ;;
  esac
}

step_snapshot() {
  [[ -n "$SNAPSHOT_DB_DEPLOYMENT" ]] || { err "set SNAPSHOT_DB_DEPLOYMENT to the lab PostgreSQL deployment"; return 1; }
  local agent agg="snap-$RUN_ID" id final tools1 tools2 marker="snapshot-$RUN_ID"
  local key="d1-d3-$RUN_ID" prompt deadline binding actor asleep response
  agent="$(state_get parent_agent)"
  prompt="Use bash to run exactly \`echo $marker\`. Then call wait_for_event with source webhook and key $key. After the event arrives, reply with exactly OK."
  submit_request "$agent" "$agg" "$prompt" "" "snap-$RUN_ID" || return 1
  expect_http 202 "snapshot request" || return 1
  id="$(jq -er '.request.id' <<<"$HTTP_BODY")" || return 1
  deadline=$((SECONDS + TIMEOUT))
  while :; do
    tenant GET "/v1/requests/$id" && expect_http 200 "waiting request" || return 1
    if jq -e '.request.status == "admitted" and any(.request.pendingInputs[]?; .kind == "event" and .name == "wait_for_event")' \
      <<<"$HTTP_BODY" >/dev/null; then break; fi
    ((SECONDS < deadline)) || { err "snapshot request never reached the admitted event wait"; return 1; }
    sleep 2
  done
  tenant GET "/v1/requests/$id/tools?limit=200" && expect_http 200 "live tools" || return 1
  tools1="$HTTP_BODY"
  jq -e --arg m "$marker" '.source == "live" and any(.tools[]; .name == "bash" and
    any(.output[]?; (.text // "") | contains($m)))' <<<"$tools1" >/dev/null \
    || { err "live tools missing bash marker"; return 1; }
  admin GET "$(binding_path "$agent")" && expect_http 200 "snapshot binding" || return 1
  binding="$(jq -ce --arg a "$agg" '.aggregateBindings[] | select(.aggregateId == $a and .state == "active")' <<<"$HTTP_BODY")" || return 1
  actor="$(jq -er '.actorName' <<<"$binding")" || return 1

  # Accelerate only this fixture's automatic idle path, keeping the normal suspend fence.
  response="$(snapshot_sql -v request_id="$id" <<'SQL'
UPDATE vela.aggregate_bindings AS b
SET last_activity_at = clock_timestamp() - interval '1 day'
FROM vela.agent_requests AS r
WHERE r.id = :'request_id'::uuid AND r.status = 'admitted' AND r.runtime_state = 'interrupted'
  AND b.active_binding_id = r.binding_id AND b.state = 'active'
RETURNING b.aggregate_id;
SQL
)" || return 1
  [[ "$response" == "$agg" ]] || { err "could not age the waiting fixture's idle clock"; return 1; }
  deadline=$((SECONDS + TIMEOUT))
  while :; do
    admin GET "$(binding_path "$agent")" && expect_http 200 "snapshot binding" || return 1
    if jq -e --arg a "$agg" 'any(.aggregateBindings[]; .aggregateId == $a and .state == "suspended")' \
      <<<"$HTTP_BODY" >/dev/null; then
      asleep="$(actor_worker_state "$actor")" || return 1
      if jq -e '.phase == "ACTOR_STATE_SUSPENDED" and .pod == null and .podUid == null' <<<"$asleep" >/dev/null; then break; fi
    fi
    ((SECONDS < deadline)) || { err "snapshot Actor did not suspend"; return 1; }
    sleep 2
  done
  tenant GET "/v1/requests/$id" && expect_http 200 "suspended waiting request" || return 1
  jq -e '.request.status == "admitted" and .request.waiting == true' <<<"$HTTP_BODY" >/dev/null || return 1
  tenant GET "/v1/requests/$id/tools?limit=200" && expect_http 200 "suspend snapshot" || return 1
  tools2="$HTTP_BODY"
  jq -e --argjson before "$tools1" '.source == "snapshot" and .tools == $before.tools' <<<"$tools2" >/dev/null \
    || { err "suspend snapshot differs from live tools"; return 1; }
  [[ "$(actor_worker_state "$actor")" == "$asleep" ]] || { err "Actor changed after reading fresh snapshot"; return 1; }

  # There is no time-based TTL. Simulate an older capture behind the current suspend claim.
  response="$(snapshot_sql -v request_id="$id" <<'SQL'
UPDATE vela.request_tool_snapshots AS s
SET captured_at = b.suspend_claimed_at - interval '1 second'
FROM vela.agent_requests AS r JOIN vela.aggregate_bindings AS b ON b.active_binding_id = r.binding_id
WHERE r.id = :'request_id'::uuid AND r.status = 'admitted' AND b.state = 'suspended'
  AND s.request_id = r.id AND s.kind = 'suspend' AND s.state = 'ok'
RETURNING s.request_id;
SQL
)" || return 1
  [[ "$response" == "$id" ]] || { err "could not age the fixture's suspend snapshot"; return 1; }
  tenant GET "/v1/requests/$id/tools?limit=200" && expect_http 503 "stale suspend snapshot" || return 1
  jq -e '.error == "tool history is unavailable"' <<<"$HTTP_BODY" >/dev/null || return 1
  [[ "$(actor_worker_state "$actor")" == "$asleep" ]] || { err "Actor changed after reading stale snapshot"; return 1; }
  record_evidence snapshot_actor_state "$asleep"
  record_evidence snapshot_stale_http 503

  tenant POST /v1/events "$(jq -cn --arg k "$key" '{key:$k,payload:"OK"}')" && expect_http 200 "release event wait" || return 1
  jq -e '.matched == 1' <<<"$HTTP_BODY" >/dev/null || return 1
  final="$(poll_request "$id")" || return 1
  jq -e '.request.status == "completed"' <<<"$final" >/dev/null || return 1
  tenant GET "/v1/requests/$id/tools?limit=200" && expect_http 200 "terminal snapshot" || return 1
  jq -e --arg m "$marker" '.source == "snapshot" and any(.tools[]; .name == "bash" and
    any(.output[]?; (.text // "") | contains($m)))' <<<"$HTTP_BODY" >/dev/null || return 1
  record_evidence snapshot_request "$id"
  pass "admitted wait served fresh snapshot and rejected stale snapshot without waking Actor; final snapshot retained"
}

step_callback_receiver() {
  ((APPLY)) || { detail "dry-run: deploy receiver, register endpoint, /test"; return 5; }
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" get secret callback-receiver-tls >/dev/null 2>&1 \
    || [[ -r "$CALLBACK_TLS_CERT" && -r "$CALLBACK_TLS_KEY" ]] \
    || { detail "MANUAL: create callback-receiver-tls or provide CALLBACK_TLS_CERT/KEY"; return 4; }
  local secret_file="$WORK_DIR/callback-secret" callback_secret endpoint_id tls
  local resources="$WORK_DIR/callback-resources"
  admin GET "/admin/v1/tenants/$TENANT_ID/callback-endpoints" && expect_http 200 "list callback endpoints" || return 1
  jq -e --arg u "$CALLBACK_URL" 'all(.endpoints[]?; .url != $u)' <<<"$HTTP_BODY" >/dev/null \
    || { err "callback URL already registered on this tenant"; return 1; }
  tls="$(kubectl --context "$CONTEXT" -n "$RUNTIME_NS" get secret callback-receiver-tls --ignore-not-found -o name)" || return 1
  if [[ -z "$tls" ]]; then
    kubectl --context "$CONTEXT" -n "$RUNTIME_NS" create secret tls callback-receiver-tls \
      --cert="$CALLBACK_TLS_CERT" --key="$CALLBACK_TLS_KEY" -o name >> "$resources" || return 1
  fi
  callback_secret="$(openssl rand -hex 32)" || return 1
  printf '%s' "$callback_secret" > "$secret_file"
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" create secret generic callback-receiver-secret \
    --from-file=secret="$secret_file" -o name >> "$resources" || return 1
  rm -f "$secret_file"
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" create configmap callback-receiver-script \
    --from-file=receiver.py="$RECEIVER_PY" -o name >> "$resources" || return 1
  sed -e "s|python:3.12-alpine|$CALLBACK_IMAGE|" -e "s|namespace: vela-runtime|namespace: $RUNTIME_NS|" "$RECEIVER_MANIFEST" \
    | kubectl --context "$CONTEXT" -n "$RUNTIME_NS" create -f - -o name >> "$resources" || return 1
  kubectl --context "$CONTEXT" -n "$RUNTIME_NS" rollout status deploy/callback-receiver --timeout=120s >/dev/null \
    || { err "callback receiver did not roll out"; return 1; }
  [[ "$(curl_receiver "/healthz")" == *ok* ]] || { err "receiver healthz failed"; return 1; }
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
  check_runtime_image "$harness" "$agent" "$agg" "$id" || return 1
  produced="$(jq -c '.request.producedArtifacts // []' <<<"$final")"
  jq -e 'length == 1' <<<"$produced" >/dev/null \
    || { err "expected 1 producedArtifact, got: $produced"; return 1; }
  aid="$(jq -r '.[0].artifact.id' <<<"$produced")"
  if [[ "$harness" == langgraph ]]; then
    [[ "$aid" =~ ^[0-9a-fA-F-]{36}$ ]] || { err "invalid LangGraph artifact ID"; return 1; }
    state_set langgraph_delete_artifact "$aid"
  fi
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
  url="$(jq -er '.download.url | strings | select(length > 0)' <<<"$dl")" || return 1
  url="$(python3 -c 'from urllib.parse import urljoin; import sys; print(urljoin(sys.argv[1], sys.argv[2]))' "$(api_url)/" "$url")" || return 1
  file="$(mktemp)"; hdr="$(mktemp)"
  code="$(curl -sS -D "$hdr" -o "$file" -w '%{http_code}' "$url")"
  [[ "$code" == "200" ]] || { err "download HTTP $code"; rm -f "$file" "$hdr"; return 1; }
  sha="$(openssl dgst -sha256 -hex "$file" | awk '{print $NF}')"
  [[ "sha256:$sha" == "$digest" && "$(wc -c < "$file" | tr -d ' ')" == "$size" ]] \
    || { err "downloaded bytes/digest mismatch"; rm -f "$file" "$hdr"; return 1; }
  grep -Fq -- "$content" "$file" || { err "downloaded artifact marker missing"; rm -f "$file" "$hdr"; return 1; }
  grep -qi '^content-type: text/plain' "$hdr" || { err "download Content-Type not text/plain"; rm -f "$file" "$hdr"; return 1; }
  rm -f "$file" "$hdr"
  state_set "${harness}_artifact_request" "$id"
  record_evidence "artifact_${harness}" "$id"
  if [[ "$harness" == langgraph ]]; then
    record_evidence langgraph_artifact_id "$aid"
    record_evidence langgraph_artifact_sha256 "$sha"
    record_evidence langgraph_artifact_bytes "$size"
  fi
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
  ((APPLY)) || { detail "dry-run: register stock LangGraph Actor and publish/import/download"; return 5; }
  local actor="$LANGGRAPH_ARTIFACT_ACTOR_NAME" agent uid
  uid="$(kubectl-ate get actor "$actor" --context "$CONTEXT" -a "$ATESPACE" -o json |
    jq -er '.metadata.uid | strings | select(length > 0)')" || return 1
  agent="$(ensure_agent "e2e-langgraph-$uid" langgraph shared "$actor" "$uid")" \
    || { err "could not register stock LangGraph Actor '$actor'; see D1-D3-RUNBOOK.md"; return 1; }
  state_set artifact-langgraph_agent "$agent"
  record_evidence langgraph_agent "$agent"
  artifact_case langgraph "$agent" || return $?
  pass "stock LangGraph artifact publish/import/download"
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
  pass "child artifact ref injected into parent subagent result"
}

step_self_test() {
  local rc=0 summary name
  info "self-test: offline validation"
  [[ "art-openai-agents-$RUN_ID" =~ ^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$ ]] || rc=1
  bash -n "${BASH_SOURCE[0]}" || rc=1
  python3 -m py_compile "$RECEIVER_PY" || rc=1
  rm -rf "$SCRIPT_DIR/callback-receiver/__pycache__"
  python3 "$RECEIVER_PY" --self-test || rc=1
  [[ "$(runtime_digest_comparison "" "sha256:expected")" == image-unavailable ]] || rc=1
  [[ "$(runtime_digest_comparison "sha256:actual" "")" == expected-digest-unavailable ]] || rc=1
  [[ "$(runtime_digest_comparison "sha256:actual" "sha256:actual")" == match ]] || rc=1
  [[ "$(runtime_digest_comparison "sha256:actual" "sha256:expected")" == mismatch ]] || rc=1
  (
    local digest image
    printf -v digest 'sha256:%064d' 0
    image="registry.test/vela-runtime@$digest"
    kubectl-ate() {
      case "$2/$3" in
        actor/probe) printf '%s\n' '{"metadata":{"uid":"probe-id"},"actorTemplate":{"name":"test","atespace":"test-space"}}' ;;
        actor-template/test) jq -cn --arg image "$image" '{containers:[{name:"runtime",image:$image}]}' ;;
        *) return 1 ;;
      esac
    }
    [[ "$(runtime_template_image probe probe-id)" == "$image" ]] &&
      ! runtime_template_image probe other-id
  ) || rc=1
  (
    local fixture agent listed_agents='{"agents":[]}' fixture_name=e2e-langgraph-test-uid
    STATE_LOG="$WORK_DIR/langgraph-self-test-state"
    EVIDENCE_LOG="$WORK_DIR/langgraph-self-test-evidence"
    touch "$STATE_LOG" "$EVIDENCE_LOG"
    fixture="$(jq -cn --arg n "$LANGGRAPH_ARTIFACT_ACTOR_NAME" --arg c "$CLUSTER_ID" \
      --arg s "$ATESPACE" --arg r "$CREDENTIAL_REF" --arg name "$fixture_name" '
      {agent:{name:$name,id:"test-id",enabled:true,harnessAdapter:"langgraph",isolationPolicy:"shared"},
       binding:{actorName:$n,clusterId:$c,atespace:$s,credentialRef:$r,actorUid:"test-uid"}}')"
    admin() {
      case "$1" in
        GET) HTTP_CODE=200; HTTP_BODY="$listed_agents" ;;
        POST)
          jq -e --arg actor "$LANGGRAPH_ARTIFACT_ACTOR_NAME" --arg name "$fixture_name" '
            .name == $name and .actorName == $actor and .harnessAdapter == "langgraph"
            and .isolationPolicy == "shared"' <<<"$3" >/dev/null || return 1
          HTTP_CODE=201; HTTP_BODY="$fixture"
          ;;
        PATCH)
          [[ "$2" == "/admin/v1/tenants/$TENANT_ID/agents/test-id" ]] || return 1
          record_evidence agent_patched "$3"
          HTTP_CODE=200
          ;;
        *) return 1 ;;
      esac
    }
    tenant() {
      [[ "$1" == DELETE && "$2" == /v1/artifacts/test-artifact ]] || return 1
      record_evidence artifact_deleted test-artifact
      HTTP_CODE=204
    }
    agent="$(ensure_agent "$fixture_name" langgraph shared "$LANGGRAPH_ARTIFACT_ACTOR_NAME" test-uid)" &&
      [[ "$agent" == test-id && "$(<"$EVIDENCE_LOG")" == langgraph_registration=201 ]] &&
      [[ "$(state_get langgraph_disable_agent)" == test-id ]] &&
      ! langgraph_registration_matches "$LANGGRAPH_ARTIFACT_ACTOR_NAME" wrong-uid <<<"$fixture" || exit 1
    state_set langgraph_delete_artifact test-artifact
    cleanup_langgraph &&
      grep -Fxq 'agent_patched={"enabled":false}' "$EVIDENCE_LOG" &&
      grep -Fxq 'artifact_deleted=test-artifact' "$EVIDENCE_LOG" || exit 1
    : > "$STATE_LOG"
    listed_agents="$(jq -c --arg legacy "$LANGGRAPH_ARTIFACT_ACTOR_NAME" \
      '{agents:[. | .agent.name = $legacy]}' <<<"$fixture")"
    agent="$(ensure_agent "$fixture_name" langgraph shared "$LANGGRAPH_ARTIFACT_ACTOR_NAME" test-uid)" &&
      [[ "$agent" == test-id && -z "$(state_get langgraph_disable_agent)" ]] || exit 1
    listed_agents="$(jq -c '{agents:[. | .agent.enabled = false]}' <<<"$fixture")"
    agent="$(ensure_agent "$fixture_name" langgraph shared "$LANGGRAPH_ARTIFACT_ACTOR_NAME" test-uid)" &&
      [[ "$agent" == test-id && "$(state_get langgraph_disable_agent)" == test-id ]] &&
      grep -Fxq 'agent_patched={"enabled":true}' "$EVIDENCE_LOG"
  ) || rc=1
  summary="$(
    SELECTED_STEPS=all
    EVIDENCE_FILE="$WORK_DIR/self-test-evidence.json"
    for name in "${STEP_NAMES[@]}"; do mark_pass "$name"; done
    summarize_steps 2>&1 && write_evidence 0 PASS &&
      jq -e '.steps["artifacts-langgraph"] == "PASS"
        and .langgraphLauncher == "sdk/python/examples/langgraph_server.py"
        and .exitCode == 0 and .source == "runner" and .runtimeImages == []' "$EVIDENCE_FILE" >/dev/null ||
      exit 1
    mark_manual artifacts-langgraph
    rc=0
    summarize_steps 2>&1 || rc=$?
    [[ "$rc" == 4 ]]
  )" || rc=1
  [[ "$summary" == *"core check 'artifacts-langgraph' is MANUAL"* ]] || rc=1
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
  restore_quota || rc=1
  cleanup_aggregates || rc=1
  case "$rc" in
    0) mark_pass "$name" ;;
    4) mark_manual "$name" ;;
    5) mark_skip "$name" ;;
    *) mark_fail "$name"; err "step $name FAILED (exit $rc)" ;;
  esac
}

CORE_STEPS=(quota-429 quota-child quota-ledger snapshot callback-receiver artifacts-pi
  artifacts-openai callback-sse artifact-child artifacts-langgraph)

write_evidence() {
  [[ -n "$EVIDENCE_FILE" ]] || return 0
  local ev name launcher=""
  if [[ "${STEP_RESULTS[artifacts-langgraph]:-}" == PASS ]]; then
    launcher="sdk/python/examples/langgraph_server.py"
  fi
  ev="$(jq -Rn 'reduce inputs as $l ({}; ($l|split("=")) as $p | .[$p[0]] = ($p[1:]|join("=")))' "$EVIDENCE_LOG")" || return 1
  for name in "${STEP_NAMES[@]}"; do
    [[ -z "${STEP_RESULTS[$name]:-}" ]] || printf '%s=%s\n' "$name" "${STEP_RESULTS[$name]}"
  done | jq -Rn --arg run "$RUN_ID" --arg ctx "$CONTEXT" --arg tenant "$TENANT_ID" \
    --arg cluster "$CLUSTER_ID" --arg revision "$RUNTIME_COMMIT" --arg lg "$launcher" \
    --slurpfile images "$IMAGE_EVIDENCE_LOG" \
    --argjson ev "$ev" --argjson exitCode "$1" --arg cleanup "$2" '
      {run:$run,context:$ctx,tenant:$tenant,clusterId:$cluster,expectedRuntimeRevision:$revision,
       runtimeImages:$images,
       source:"runner",cleanupScope:"runner-managed fixtures",
       langgraphLauncher:(if $lg == "" then null else $lg end),exitCode:$exitCode,cleanup:$cleanup,evidence:$ev,
       steps:(reduce inputs as $l ({}; ($l|split("=")) as $p | .[$p[0]] = $p[1]))}' > "$EVIDENCE_FILE" || return 1
  log "evidence written to $EVIDENCE_FILE"
}

cleanup_requests() {
  local id deadline status failed=0
  while read -r id; do
    deadline=$((SECONDS + TIMEOUT))
    while :; do
      if tenant GET "/v1/requests/$id" && [[ "$HTTP_CODE" == 200 ]]; then
        status="$(jq -r '.request.status' <<<"$HTTP_BODY")"
        [[ "$status" == completed || "$status" == failed ]] && break
        if [[ "$status" == admitted ]] && tenant POST "/v1/requests/$id/cancel" '{}' \
          && [[ "$HTTP_CODE" == 200 || "$HTTP_CODE" == 202 ]]; then
          poll_request "$id" >/dev/null || failed=1
          break
        fi
      fi
      if ((SECONDS >= deadline)); then err "could not settle request $id during cleanup"; failed=1; break; fi
      sleep 2
    done
  done < <(sort -u "$WORK_DIR/requests")
  return "$failed"
}

cleanup_aggregates() {
  local agent agg failed=0
  cleanup_requests || failed=1
  while read -r agent agg; do
    if admin POST "$(binding_path "$agent")/$agg/retire"; then
      [[ "$HTTP_CODE" == 404 ]] && continue
      if [[ "$HTTP_CODE" == 200 ]] && jq -e '.aggregateBinding.state == "retired"' <<<"$HTTP_BODY" >/dev/null; then
        continue
      fi
    fi
    err "could not retire $agent/$agg: HTTP $HTTP_CODE"
    failed=1
  done < <(sort -u "$WORK_DIR/aggregates")
  ((failed == 0)) || return 1
  : > "$WORK_DIR/requests"
  : > "$WORK_DIR/aggregates"
}

cleanup_langgraph() {
  local agent artifact failed=0
  artifact="$(state_get langgraph_delete_artifact)"
  if [[ -n "$artifact" ]]; then
    tenant DELETE "/v1/artifacts/$artifact" && expect_http 204 "delete LangGraph artifact" || failed=1
  fi
  agent="$(state_get langgraph_disable_agent)"
  if [[ -n "$agent" ]]; then
    admin PATCH "/admin/v1/tenants/$TENANT_ID/agents/$agent" '{"enabled":false}' \
      && expect_http 200 "disable LangGraph Agent" || failed=1
  fi
  return "$failed"
}

cleanup() {
  local rc=$? failed=0 cb resource cleanup_result=PASS
  trap - EXIT
  set +e
  if ((APPLY)); then
    restore_quota || failed=1
    cleanup_aggregates || failed=1
    if [[ "$KEEP_FIXTURES" != 1 ]]; then
      cleanup_langgraph || failed=1
      cb="$(state_get callback_endpoint)"
      if [[ -n "$cb" ]]; then
        admin DELETE "/admin/v1/tenants/$TENANT_ID/callback-endpoints/$cb" && expect_http 204 "delete callback endpoint" || failed=1
      fi
      while read -r resource; do
        kubectl --context "$CONTEXT" -n "$RUNTIME_NS" delete "$resource" --ignore-not-found >/dev/null || failed=1
      done < "$WORK_DIR/callback-resources"
    fi
    revoke_tenant_key || failed=1
  fi
  stop_api_access
  rm -f "$WORK_DIR/callback-secret"
  if ((failed)); then
    rc=1
    cleanup_result=FAIL
    err "cleanup failed; recovery state retained in $WORK_DIR"
  fi
  if ((REPORT_READY)); then write_evidence "$rc" "$cleanup_result" || rc=1; fi
  if ((!failed)); then rm -rf "$WORK_DIR"; fi
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

summarize_steps() {
  info "--- summary ---"
  local name res unverified=0 selected=0 passed=0 skipped=0
  for name in "${STEP_NAMES[@]}"; do
    [[ -n "${STEP_RESULTS[$name]:-}" ]] || continue
    printf '  %-22s %s\n' "$name" "${STEP_RESULTS[$name]}"
    selected=$((selected + 1))
    case "${STEP_RESULTS[$name]}" in PASS) passed=$((passed + 1));; SKIP) skipped=$((skipped + 1));; esac
  done
  REPORT_READY=1
  if ((SUMMARY_OK == 0)); then err "one or more steps FAILED"; return 1; fi
  for name in "${CORE_STEPS[@]}"; do
    step_in_selection "$name" || continue
    res="${STEP_RESULTS[$name]:-}"
    [[ "$res" == "PASS" ]] || { err "core check '$name' is ${res:-SKIPPED} (not accepted)"; unverified=1; }
  done
  ((unverified)) && { err "lab run NOT accepted"; return 4; }
  if ((selected == 0 || skipped == selected)); then info "no checks ran"; return 5; fi
  if ((passed == selected)); then
    info "all selected steps passed"
    return 0
  fi
  err "not all selected steps passed"; return 4
}

main() {
  if ((SELF_TEST)); then step_self_test; exit $?; fi
  require_tools || exit 1
  if ((APPLY == 0)); then
    info "plan (no --apply): preflight, bootstrap, quota-429, quota-child, quota-ledger,"
    info "snapshot, callback-receiver, artifacts-pi/openai/langgraph, callback-sse, artifact-child"
    exit 5
  fi
  [[ "$RUNTIME_COMMIT" =~ ^[0-9a-f]{7,40}$ ]] || { err "set RUNTIME_COMMIT to the expected revision"; exit 2; }
  jq -e 'type == "object" and all(to_entries[];
    (.key == "pi-durable" or .key == "openai-agents" or .key == "langgraph") and
    (.value | type == "string" and test("^sha256:[0-9a-f]{64}$")))' <<<"$RUNTIME_EXPECTED_DIGESTS" >/dev/null 2>&1 \
    || { err "RUNTIME_EXPECTED_DIGESTS must map supported harness names to SHA-256 digests"; exit 2; }
  resolve_admin_token || { err "cannot resolve admin token"; exit 1; }
  ensure_api_access || exit 1
  ensure_tenant || exit 1
  issue_tenant_key || { err "cannot issue tenant key"; exit 1; }
  info "context=$CONTEXT cluster=$CLUSTER_ID tenant=$TENANT_ID run=$RUN_ID"
  run_step preflight step_preflight
  # Selected checks still need their Agent fixtures in this run.
  if ! step_in_selection bootstrap && [[ "$SELECTED_STEPS" != preflight && "$SELECTED_STEPS" != artifacts-langgraph ]]; then
    step_bootstrap || exit 1
  fi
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
  summarize_steps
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
