#!/usr/bin/env bash
# Restore/drill the Vela control-plane PostgreSQL backup.
#
# Usage:
#   restore-postgres.sh --drill <dumpfile> [options]
#   restore-postgres.sh --live <dumpfile> --yes [options]
#
# Modes:
#   --drill <dumpfile>   Restore into a temporary database
#                        vela_restore_drill_<UTC timestamp>, run sanity
#                        queries (schema version, agent/request counts), print
#                        results, and DROP the temporary database. Never touches
#                        the live `vela` database. Cleans up on failure too.
#   --live <dumpfile>    DANGEROUS live restore. Requires --yes. Refuses to run
#                        while control-plane deployments still have replicas or
#                        running pods (scale them to 0 first, or pass
#                        --allow-running if you really know what you are doing).
#                        Restores into a staging database, sanity-checks it,
#                        then swaps it in as `vela` (renaming the old database to
#                        vela_pre_restore_<timestamp> for manual rollback/drop).
#
# Options:
#   --context CTX        kubectl context (default: kind-substrate)
#   --namespace NS       Kubernetes namespace (default: vela-control-plane)
#   --deploy NAME        StatefulSet/pod label app=<NAME> (default: postgres;
#                        selects the stable pod postgres-0)
#   --container NAME     Container name in the pod (default: postgres)
#   --yes                Required for --live
#   --allow-running      Allow --live even if control-plane workloads are up
#   -h, --help           Show this help
#
# Prerequisites:
#   kubectl configured for the target context, a running postgres-0 pod
#   (StatefulSet postgres, label app=postgres) with
#   psql/pg_restore, a custom-format dump from backup-postgres.sh.
set -euo pipefail

CONTEXT="kind-substrate"
NAMESPACE="vela-control-plane"
DEPLOY="postgres"
CONTAINER="postgres"
MODE=""
DUMPFILE=""
YES=0
ALLOW_RUNNING=0
PG_USER="vela"
PG_DB="vela"

usage() {
  cat <<'EOF'
Restore/drill the Vela control-plane PostgreSQL backup.

Usage:
  restore-postgres.sh --drill <dumpfile> [options]
  restore-postgres.sh --live  <dumpfile> --yes [options]

Modes:
  --drill <dumpfile>  Restore into temporary database
                      vela_restore_drill_<timestamp>, run sanity queries
                      (vela.schema_migrations max version, agents/requests
                      counts), print results, then DROP the temporary database.
                      Never touches the live `vela` database.
  --live <dumpfile>   Live restore (requires --yes). Refuses to run if
                      control-plane deployments have replicas or running pods
                      unless --allow-running is passed. Restores into a staging
                      database, verifies it, then swaps it in as `vela`; the
                      old database is renamed to vela_pre_restore_<timestamp>
                      for manual rollback and later DROP.

Options:
  --context CTX        kubectl context (default: kind-substrate)
  --namespace NS       Kubernetes namespace (default: vela-control-plane)
  --deploy NAME        Pod label app=<NAME> (default: postgres; selects postgres-0)
  --container NAME     Container name (default: postgres)
  --yes                Required for --live
  --allow-running      Allow --live while control-plane workloads are running
  -h, --help           Show this help
EOF
}

die() { echo "ERROR: $*" >&2; exit 1; }
log() { echo "==> $*"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --drill)
      [[ $# -ge 2 ]] || die "--drill requires a dump file"
      [[ -z "$MODE" ]] || die "choose only one of --drill / --live"
      MODE="drill"; DUMPFILE="$2"; shift 2 ;;
    --drill=*)
      [[ -z "$MODE" ]] || die "choose only one of --drill / --live"
      MODE="drill"; DUMPFILE="${1#*=}"; shift ;;
    --live)
      [[ $# -ge 2 ]] || die "--live requires a dump file"
      [[ -z "$MODE" ]] || die "choose only one of --drill / --live"
      MODE="live"; DUMPFILE="$2"; shift 2 ;;
    --live=*)
      [[ -z "$MODE" ]] || die "choose only one of --drill / --live"
      MODE="live"; DUMPFILE="${1#*=}"; shift ;;
    --context)
      [[ $# -ge 2 ]] || die "--context requires a value"
      CONTEXT="$2"; shift 2 ;;
    --context=*) CONTEXT="${1#*=}"; shift ;;
    --namespace)
      [[ $# -ge 2 ]] || die "--namespace requires a value"
      NAMESPACE="$2"; shift 2 ;;
    --namespace=*) NAMESPACE="${1#*=}"; shift ;;
    --deploy)
      [[ $# -ge 2 ]] || die "--deploy requires a value"
      DEPLOY="$2"; shift 2 ;;
    --deploy=*) DEPLOY="${1#*=}"; shift ;;
    --container)
      [[ $# -ge 2 ]] || die "--container requires a value"
      CONTAINER="$2"; shift 2 ;;
    --container=*) CONTAINER="${1#*=}"; shift ;;
    --yes) YES=1; shift ;;
    --allow-running) ALLOW_RUNNING=1; shift ;;
    --) shift; break ;;
    -*) echo "ERROR: unknown option: $1" >&2; usage >&2; exit 2 ;;
    *) die "unexpected argument: $1" ;;
  esac
done

[[ -n "$MODE" ]] || { usage >&2; exit 2; }
[[ -f "$DUMPFILE" ]] || die "dump file not found: $DUMPFILE"
[[ -s "$DUMPFILE" ]] || die "dump file is empty: $DUMPFILE"
command -v kubectl >/dev/null 2>&1 || die "kubectl not found in PATH"

TS="$(date -u +%Y%m%dT%H%M%SZ)"
# PostgreSQL identifiers must be lowercase alnum/underscore only.
TS_DB="$(date -u +%Y%m%d_%H%M%S)"
TEMP_DB=""

find_pod() {
  local pod
  pod="$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods \
    -l "app=${DEPLOY}" \
    --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  [[ -n "$pod" ]] || die "no Running pod found for label app=${DEPLOY} in namespace ${NAMESPACE} (context ${CONTEXT})"
  printf '%s\n' "$pod"
}

psql_pod() {
  local pod="$1"; shift
  kubectl --context "$CONTEXT" -n "$NAMESPACE" exec "$pod" -c "$CONTAINER" -- \
    psql -q -U "$PG_USER" -v ON_ERROR_STOP=1 "$@"
}

drop_temp_db() {
  local pod="$1" db="$2"
  # Terminate any leftover sessions, then drop. Best-effort, never fatal.
  kubectl --context "$CONTEXT" -n "$NAMESPACE" exec "$pod" -c "$CONTAINER" -- \
    psql -U "$PG_USER" -d postgres -v ON_ERROR_STOP=0 \
    -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '${db}' AND pid <> pg_backend_pid();" \
    >/dev/null 2>&1 || true
  if ! kubectl --context "$CONTEXT" -n "$NAMESPACE" exec "$pod" -c "$CONTAINER" -- \
      psql -U "$PG_USER" -d postgres -v ON_ERROR_STOP=1 \
      -c "DROP DATABASE IF EXISTS \"${db}\";" >/dev/null; then
    echo "WARN: failed to drop temporary database ${db}; drop it manually." >&2
    return 1
  fi
  return 0
}

cleanup() {
  local rc=$?
  if [[ -n "$TEMP_DB" ]]; then
    log "cleaning up temporary database ${TEMP_DB}"
    drop_temp_db "$POD" "$TEMP_DB" || true
  fi
  trap - EXIT
  exit "$rc"
}

pg_restore_pod() {
  local pod="$1"; shift
  kubectl --context "$CONTEXT" -n "$NAMESPACE" exec -i "$pod" -c "$CONTAINER" -- \
    pg_restore -U "$PG_USER" "$@"
}

preflight_roles() {
  local pod="$1" file="$2" archive_roles cluster_roles missing
  RESTORE_ROLE="$(pg_restore_pod "$pod" --list < "$file" |
    sed -nE 's/^[0-9]+; [0-9]+ [0-9]+ SCHEMA - vela (.+)$/\1/p')"
  [[ -n "$RESTORE_ROLE" && "$RESTORE_ROLE" != *$'\n'* ]] || die "cannot identify the vela schema owner in the archive"

  # The TOC records the schema owner, but the grantees and grantors are in the ACL SQL.
  archive_roles="$(pg_restore_pod "$pod" --schema-only --no-owner --file=- < "$file" |
    LC_ALL=C awk '
      /^-- Name: / {
        acl = /; Type: (ACL|DEFAULT ACL); Schema: /
        policy = /; Type: POLICY; Schema: /
        next
      }
      (acl && /^(GRANT |REVOKE |ALTER DEFAULT PRIVILEGES |SET SESSION AUTHORIZATION )/) ||
      (policy && /^CREATE POLICY /) {
        # Keep quoted identifiers intact even when they contain SQL keywords.
        next_is_role = 0
        while (match($0, /"([^"]|"")*"|[a-zA-Z_][a-zA-Z_0-9$]*|,/)) {
          word = substr($0, RSTART, RLENGTH)
          $0 = substr($0, RSTART + RLENGTH)
          if (policy && (word == "USING" || word == "WITH")) break
          if (next_is_role && word != ",") {
            if (word != "PUBLIC") {
              sub(/^"/, "", word)
              sub(/"$/, "", word)
              gsub(/""/, "\"", word)
              print word
            }
            next_is_role = policy
            continue
          }
          if (word == "TO" || word == "FROM" || word == "ROLE" || word == "AUTHORIZATION")
            next_is_role = 1
        }
      }
    ')"
  cluster_roles="$(psql_pod "$pod" -d postgres -At -c "SELECT rolname FROM pg_roles;")"
  missing="$(LC_ALL=C comm -23 \
    <(printf '%s\n' "$RESTORE_ROLE" "$archive_roles" | sed '/^$/d' | LC_ALL=C sort -u) \
    <(printf '%s\n' "$cluster_roles" | LC_ALL=C sort -u))"
  [[ -z "$missing" ]] || die "required archive roles missing from target PostgreSQL cluster:"$'\n'"$missing"
}

restore_into() {
  local pod="$1" db="$2" file="$3" role="$RESTORE_ROLE"
  # With --no-owner, SET ROLE makes the migration owner own the restored objects.
  if [[ "$role" != "$PG_USER" ]]; then
    psql_pod "$pod" -d "$db" -c "GRANT CONNECT, CREATE ON DATABASE \"${db}\" TO \"${role//\"/\"\"}\";"
  fi
  pg_restore_pod "$pod" -d "$db" --no-owner --role="$role" --exit-on-error < "$file"
}

sanity_check() {
  local pod="$1" db="$2"
  local version app_can_login agents requests tenants bindings sessions
  version="$(psql_pod "$pod" -d "$db" -At -c "SELECT COALESCE(max(version),0)::text FROM vela.schema_migrations;")"
  if (( version >= 41 )); then
    [[ "$(psql_pod "$pod" -d "$db" -At -c "SELECT has_schema_privilege(oid, 'vela', 'USAGE') FROM pg_roles WHERE rolname = 'vela_control_runtime';")" == t ]] \
      || die "restored schema lacks USAGE for vela_control_runtime; use an archive containing runtime grants"
  fi
  # Database ACLs are outside the dump. Grant CONNECT explicitly even if PUBLIC has it.
  app_can_login="$(psql_pod "$pod" -d "$db" -At -c "SELECT rolcanlogin FROM pg_roles WHERE rolname = 'vela_control_app';")"
  if [[ "$app_can_login" == t ]]; then
    psql_pod "$pod" -d "$db" -c "GRANT CONNECT ON DATABASE \"${db}\" TO vela_control_app;"
  elif (( version >= 41 )); then
    die "target PostgreSQL cluster requires the login role vela_control_app for database CONNECT"
  fi
  agents="$(psql_pod "$pod" -d "$db" -At -c "SELECT count(*)::text FROM vela.agents;")"
  requests="$(psql_pod "$pod" -d "$db" -At -c "SELECT count(*)::text FROM vela.agent_requests;")"
  tenants="$(psql_pod "$pod" -d "$db" -At -c "SELECT count(*)::text FROM vela.tenants;" 2>/dev/null || echo "n/a")"
  bindings="$(psql_pod "$pod" -d "$db" -At -c "SELECT count(*)::text FROM vela.aggregate_bindings;" 2>/dev/null || echo "n/a")"
  sessions="$(psql_pod "$pod" -d "$db" -At -c "SELECT count(*)::text FROM vela.console_sessions;" 2>/dev/null || echo "n/a")"
  echo "sanity check on database ${db}:"
  echo "  vela.schema_migrations max version: ${version}"
  echo "  vela.agents count:                  ${agents}"
  echo "  vela.agent_requests count:          ${requests}"
  echo "  vela.tenants count:                 ${tenants}"
  echo "  vela.aggregate_bindings count:      ${bindings}"
  echo "  vela.console_sessions count:        ${sessions}"
}

check_workloads_stopped() {
  local pod="$1" d repl running
  running="$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods \
    -l app=vela-control-plane --field-selector=status.phase=Running \
    -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true)"
  if [[ -n "$running" ]]; then
    echo "ERROR: control-plane pods are still running: ${running}" >&2
    return 1
  fi
  for d in control-plane-api control-plane-relay control-plane-dispatcher control-plane-reconciler; do
    repl="$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get deployment "$d" \
      -o jsonpath='{.spec.replicas}' 2>/dev/null || true)"
    repl="${repl:-0}"
    if [[ "$repl" =~ ^[0-9]+$ ]] && (( repl > 0 )); then
      echo "ERROR: deployment/${d} still has replicas=${repl}" >&2
      return 1
    fi
  done
  return 0
}

POD="$(find_pod)"
trap cleanup EXIT

if [[ "$MODE" == "drill" ]]; then
  preflight_roles "$POD" "$DUMPFILE"
  DRILL_DB="vela_restore_drill_${TS_DB}"
  [[ "$DRILL_DB" =~ ^[a-z0-9_]+$ ]] || die "invalid generated database name: $DRILL_DB"
  log "drill restore of $DUMPFILE into temporary database ${DRILL_DB} (pod ${POD})"
  log "live database '${PG_DB}' will NOT be touched"

  TEMP_DB="$DRILL_DB"
  psql_pod "$POD" -d postgres -c "CREATE DATABASE \"${DRILL_DB}\" OWNER ${PG_USER};"
  log "restoring archive into ${DRILL_DB}"
  restore_into "$POD" "$DRILL_DB" "$DUMPFILE"
  sanity_check "$POD" "$DRILL_DB"

  log "drill succeeded; dropping temporary database ${DRILL_DB}"
  if drop_temp_db "$POD" "$DRILL_DB"; then
    TEMP_DB=""
    log "drill complete; live database '${PG_DB}' untouched"
  else
    die "drill passed but cleanup of ${DRILL_DB} failed; drop it manually"
  fi
  exit 0
fi

# ---- --live mode ----
if (( YES == 0 )); then
  cat >&2 <<EOF
DANGER: --live will REPLACE the live database '${PG_DB}' in namespace ${NAMESPACE}
using dump: ${DUMPFILE}

Before running:
  1. Take a fresh backup:
       control-plane/deploy/scripts/backup-postgres.sh
  2. Scale the control-plane workloads to 0 so nothing writes to PostgreSQL:
       kubectl --context ${CONTEXT} -n ${NAMESPACE} scale deployment \\
         control-plane-api control-plane-relay control-plane-dispatcher control-plane-reconciler --replicas=0
  3. Re-run this command with --yes:
       $0 --live '${DUMPFILE}' --yes

No changes were made.
EOF
  exit 1
fi

if (( ALLOW_RUNNING == 0 )); then
  if ! check_workloads_stopped "$POD"; then
    cat >&2 <<EOF
Refusing --live restore while control-plane workloads are running.
Scale them to 0 and wait for pods to terminate:
  kubectl --context ${CONTEXT} -n ${NAMESPACE} scale deployment \\
    control-plane-api control-plane-relay control-plane-dispatcher control-plane-reconciler --replicas=0
  kubectl --context ${CONTEXT} -n ${NAMESPACE} wait --for=delete pod -l app=vela-control-plane --timeout=120s
Or pass --allow-running if you have verified no writes can occur.
EOF
    exit 2
  fi
fi

preflight_roles "$POD" "$DUMPFILE"
STAGE_DB="vela_restore_live_${TS_DB}"
[[ "$STAGE_DB" =~ ^[a-z0-9_]+$ ]] || die "invalid generated database name: $STAGE_DB"
TEMP_DB="$STAGE_DB"

log "live restore: staging archive $DUMPFILE into temporary database ${STAGE_DB}"
psql_pod "$POD" -d postgres -c "CREATE DATABASE \"${STAGE_DB}\" OWNER ${PG_USER};"
restore_into "$POD" "$STAGE_DB" "$DUMPFILE"
sanity_check "$POD" "$STAGE_DB"

log "staging restore verified; swapping databases"
# Terminate any remaining connections to the target databases.
psql_pod "$POD" -d postgres -c \
  "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname IN ('${PG_DB}', '${STAGE_DB}') AND pid <> pg_backend_pid();" \
  >/dev/null

LIVE_EXISTS="$(psql_pod "$POD" -d postgres -At -c "SELECT 1 FROM pg_database WHERE datname = '${PG_DB}';")"
OLD_DB=""
if [[ "$LIVE_EXISTS" == "1" ]]; then
  OLD_DB="vela_pre_restore_${TS_DB}"
  [[ "$OLD_DB" =~ ^[a-z0-9_]+$ ]] || die "invalid generated database name: $OLD_DB"
  psql_pod "$POD" -d postgres -c "ALTER DATABASE \"${PG_DB}\" RENAME TO \"${OLD_DB}\";"
  if ! psql_pod "$POD" -d postgres -c "ALTER DATABASE \"${STAGE_DB}\" RENAME TO \"${PG_DB}\";"; then
    echo "ERROR: failed to rename staging database into ${PG_DB}; attempting rollback" >&2
    psql_pod "$POD" -d postgres -c "ALTER DATABASE \"${OLD_DB}\" RENAME TO \"${PG_DB}\";" || true
    exit 1
  fi
else
  psql_pod "$POD" -d postgres -c "ALTER DATABASE \"${STAGE_DB}\" RENAME TO \"${PG_DB}\";"
fi
# Staging DB is now named vela; prevent cleanup from dropping it.
TEMP_DB=""

log "live restore complete; database '${PG_DB}' now serves the restored archive"
if [[ -n "$OLD_DB" ]]; then
  echo "previous database preserved as: ${OLD_DB}"
  echo "  verify the new database, then drop the old one manually with:"
  echo "  kubectl --context ${CONTEXT} -n ${NAMESPACE} exec ${POD} -c ${CONTAINER} -- psql -U ${PG_USER} -d postgres -c 'DROP DATABASE \"${OLD_DB}\";'"
fi
cat <<EOF

Next steps:
  - If the restored dump has an older schema than the running binary expects, run the migration Job
    (control-plane/deploy/kubernetes/migrate.yaml) before starting the API/workers.
  - Scale the control-plane deployments back up (previous lab values: api=2, relay=1, dispatcher=2, reconciler=1):
      kubectl --context ${CONTEXT} -n ${NAMESPACE} scale deployment control-plane-api --replicas=2
      kubectl --context ${CONTEXT} -n ${NAMESPACE} scale deployment control-plane-relay --replicas=1
      kubectl --context ${CONTEXT} -n ${NAMESPACE} scale deployment control-plane-dispatcher --replicas=2
      kubectl --context ${CONTEXT} -n ${NAMESPACE} scale deployment control-plane-reconciler --replicas=1
  - Verify: kubectl --context ${CONTEXT} -n ${NAMESPACE} rollout status deployment/control-plane-api
EOF
