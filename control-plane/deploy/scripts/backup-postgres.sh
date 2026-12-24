#!/usr/bin/env bash
# Back up the Vela control-plane PostgreSQL database from inside the postgres pod.
#
# Usage:
#   backup-postgres.sh [options]
#
# Options:
#   --context CTX        kubectl context (default: kind-substrate)
#   --namespace NS       Kubernetes namespace (default: vela-control-plane)
#   --deploy NAME        StatefulSet/pod label app=<NAME> (default: postgres;
#                        selects the stable pod postgres-0)
#   --container NAME     Container name in the pod (default: postgres)
#   --dir DIR            Host backup directory (default: /root/workspace/vela-deploy/backup)
#   --keep N             Keep the newest N backups, prune older ones (default: 7)
#   --dry-run            Print what would be done; do not contact the cluster
#   -h, --help           Show this help
#
# Produces a binary-safe PostgreSQL custom-format dump (pg_dump -Fc) at
#   DIR/vela-<UTC timestamp>.dump
# The dump is written via `kubectl exec ... > file` (never through terminal
# text encoding), verified non-empty and validated with `pg_restore --list`
# inside the postgres pod, then chmod 600. Old backups beyond --keep are pruned.
#
# Prerequisites:
#   kubectl configured for the target context, a running postgres-0 pod
#   (StatefulSet postgres, label app=postgres) with
#   pg_dump/pg_restore, and bash/coreutils. Does not modify the live database.
set -euo pipefail

CONTEXT="kind-substrate"
NAMESPACE="vela-control-plane"
DEPLOY="postgres"
CONTAINER="postgres"
BACKUP_DIR="/root/workspace/vela-deploy/backup"
KEEP=7
DRY_RUN=0
PG_USER="vela"
PG_DB="vela"

usage() {
  cat <<'EOF'
Back up the Vela control-plane PostgreSQL database from inside the postgres pod.

Usage:
  backup-postgres.sh [options]

Options:
  --context CTX        kubectl context (default: kind-substrate)
  --namespace NS       Kubernetes namespace (default: vela-control-plane)
  --deploy NAME        StatefulSet/pod label app=<NAME> (default: postgres;
                       selects the stable pod postgres-0)
  --container NAME     Container name in the pod (default: postgres)
  --dir DIR            Host backup directory (default: /root/workspace/vela-deploy/backup)
  --keep N             Keep the newest N backups, prune older ones (default: 7)
  --dry-run            Print what would be done; do not contact the cluster
  -h, --help           Show this help

Output: DIR/vela-<UTC timestamp>.dump (pg_dump custom format, mode 600),
verified with `pg_restore --list`. Old files matching vela-*.dump beyond
--keep are deleted. Does not touch the running database.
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
    --deploy)
      [[ $# -ge 2 ]] || die "--deploy requires a value"
      DEPLOY="$2"; shift 2 ;;
    --deploy=*) DEPLOY="${1#*=}"; shift ;;
    --container)
      [[ $# -ge 2 ]] || die "--container requires a value"
      CONTAINER="$2"; shift 2 ;;
    --container=*) CONTAINER="${1#*=}"; shift ;;
    --dir)
      [[ $# -ge 2 ]] || die "--dir requires a value"
      BACKUP_DIR="$2"; shift 2 ;;
    --dir=*) BACKUP_DIR="${1#*=}"; shift ;;
    --keep)
      [[ $# -ge 2 ]] || die "--keep requires a value"
      KEEP="$2"; shift 2 ;;
    --keep=*) KEEP="${1#*=}"; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --) shift; break ;;
    -*) echo "ERROR: unknown option: $1" >&2; usage >&2; exit 2 ;;
    *) die "unexpected argument: $1" ;;
  esac
done

[[ "$KEEP" =~ ^[0-9]+$ ]] && (( KEEP >= 1 )) || die "--keep must be a positive integer"
command -v kubectl >/dev/null 2>&1 || die "kubectl not found in PATH"

TS="$(date -u +%Y%m%dT%H%M%SZ)"
FILE="${BACKUP_DIR%/}/vela-${TS}.dump"

if (( DRY_RUN == 1 )); then
  echo "[dry-run] would back up database ${PG_DB} (user ${PG_USER}) from pod label app=${DEPLOY} in ${NAMESPACE} (context ${CONTEXT})"
  echo "[dry-run] would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} exec -i <pod> -c ${CONTAINER} -- pg_dump -U ${PG_USER} -d ${PG_DB} -Fc -Z 6 --no-owner --no-privileges > ${FILE}"
  echo "[dry-run] would verify with pg_restore --list, chmod 600, prune to the newest ${KEEP} backup(s) in ${BACKUP_DIR}"
  exit 0
fi

umask 077
mkdir -p "$BACKUP_DIR"
chmod 700 "$BACKUP_DIR" || true

POD="$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods \
  -l "app=${DEPLOY}" \
  --field-selector=status.phase=Running \
  -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
if [[ -z "$POD" ]]; then
  die "no Running pod found for label app=${DEPLOY} in namespace ${NAMESPACE} (context ${CONTEXT})"
fi
log "backing up ${PG_DB} from pod ${POD} (context ${CONTEXT}, namespace ${NAMESPACE})"

TMP="${FILE}.tmp.$$"
cleanup() {
  rm -f -- "$TMP"
}
trap cleanup EXIT

# Binary-safe: custom format goes from pod stdout straight to the host file.
if ! kubectl --context "$CONTEXT" -n "$NAMESPACE" exec -i "$POD" -c "$CONTAINER" -- \
    pg_dump -U "$PG_USER" -d "$PG_DB" -Fc -Z 6 --no-owner --no-privileges > "$TMP"; then
  die "pg_dump failed (partial file removed)"
fi

[[ -s "$TMP" ]] || die "pg_dump produced an empty file"

log "validating archive with pg_restore --list"
if ! kubectl --context "$CONTEXT" -n "$NAMESPACE" exec -i "$POD" -c "$CONTAINER" -- \
    pg_restore --list < "$TMP" > /dev/null; then
  die "pg_restore --list failed: archive is not readable (partial file removed)"
fi

mv -f -- "$TMP" "$FILE"
chmod 600 "$FILE"
trap - EXIT

BYTES="$(wc -c < "$FILE" | tr -d ' ')"
HUMAN="$(du -h "$FILE" | awk '{print $1}')"
echo "backup written: $FILE"
echo "size: ${BYTES} bytes (${HUMAN})"
if command -v openssl >/dev/null 2>&1; then
  echo "sha256: $(openssl dgst -sha256 "$FILE" | awk '{print $NF}')"
fi

# Retention: filenames are UTC timestamps, so lexical sort is chronological.
backups=()
while IFS= read -r name; do
  [[ -n "$name" ]] && backups+=("$name")
done < <(find "$BACKUP_DIR" -maxdepth 1 -type f -name 'vela-*.dump' -exec basename {} \; | LC_ALL=C sort)

total="${#backups[@]}"
if (( total > KEEP )); then
  remove_count=$((total - KEEP))
  for ((i = 0; i < remove_count; i++)); do
    old="${BACKUP_DIR%/}/${backups[$i]}"
    rm -f -- "$old"
    echo "pruned old backup: $old"
  done
fi
echo "retention: keeping newest ${KEEP} backup(s); current count: $(( total > KEEP ? KEEP : total ))"
