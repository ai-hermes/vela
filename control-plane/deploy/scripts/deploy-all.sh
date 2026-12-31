#!/usr/bin/env bash
# One-shot, idempotent deployment for the Vela lab stack:
#   preflight -> postgres/redis StatefulSets + migration Job -> control-plane
#   -> console -> gateway/TLS -> monitoring
#
# Safety properties:
#   - Never creates/overwrites the operational Secrets `control-plane-secrets`,
#     `pg-tls`, or `vela-tls` (vela-tls is created only when missing).
#   - Never overwrites the live `control-plane-routing` ConfigMap (profiles /
#     bootstrap are operational data). The manifest is filtered before apply.
#   - Never applies any `Secret` resource from the repository manifests.
#   - `--dry-run` prints the plan and does not contact or modify the cluster.
#
# Prerequisites: kubectl, python3 (manifest filtering), bash; openssl only if a
# self-signed certificate must be generated. See
# control-plane/deploy/kubernetes/README.md for initial Secret/ConfigMap setup.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/../../.." && pwd)"
K8S_DIR="$REPO_ROOT/control-plane/deploy/kubernetes"
CONTROL_PLANE_MANIFEST="$K8S_DIR/control-plane.yaml"
MIGRATE_MANIFEST="$K8S_DIR/migrate.yaml"
GATEWAY_MANIFEST="$K8S_DIR/gateway.yaml"
MONITORING_MANIFEST="$K8S_DIR/monitoring.yaml"
CONSOLE_MANIFEST="$REPO_ROOT/console/deploy/kubernetes/console.yaml"
GEN_CERT_SCRIPT="$SCRIPT_DIR/gen-self-signed-cert.sh"

CONTEXT="${KUBE_CONTEXT:-kind-substrate}"
NAMESPACE="${VELA_NAMESPACE:-vela-control-plane}"
IMAGE_REGISTRY="${IMAGE_REGISTRY:-}"
IMAGE_PREFIX="${IMAGE_PREFIX:-}"
CONTROL_PLANE_IMAGE="${CONTROL_PLANE_IMAGE:-}"
CONSOLE_IMAGE="${CONSOLE_IMAGE:-ghcr.io/ai-hermes/vela-console:main}"
GATEWAY_IMAGE="${GATEWAY_IMAGE:-nginx:1.27-alpine}"
PROMETHEUS_IMAGE="${PROMETHEUS_IMAGE:-prometheus:v3.15.1@sha256:d445d1806b38f85b5c394a1b87f94113fde0473b45245922c2e8b1bd41fa68ae}"
TLS_CERT_DIR="${TLS_CERT_DIR:-/root/workspace/vela-deploy/secrets/tls}"
TIMEOUT="${DEPLOY_TIMEOUT:-180s}"

DRY_RUN=0
NO_SELF_SIGNED_TLS=0
SKIP_CONTROL_PLANE=0
SKIP_CONSOLE=0
SKIP_GATEWAY=0
SKIP_MONITORING=0
SKIP_MIGRATE=0

usage() {
  cat <<EOF
Deploy the Vela stack to a Kubernetes context in a safe, idempotent order.

Usage:
  deploy-all.sh [options]

Options (CLI overrides environment, environment overrides defaults):
  --context CTX                 kubectl context (default: ${CONTEXT}; env KUBE_CONTEXT)
  --namespace NS                namespace (default: ${NAMESPACE}; env VELA_NAMESPACE)
  --image-registry REG          image registry to prepend to canonical image
                                refs, e.g. registry.example.com
                                (default: ${IMAGE_REGISTRY:-<none>}; env IMAGE_REGISTRY)
  --image-prefix PREFIX         optional path prefix under the registry, e.g.
                                /container (default: ${IMAGE_PREFIX:-<none>}; env IMAGE_PREFIX)
  --control-plane-image IMAGE   control-plane image (default: control-plane.yaml
                                app image, rewritten by registry/prefix; env CONTROL_PLANE_IMAGE)
  --console-image IMAGE         console image (default: ${CONSOLE_IMAGE};
                                env CONSOLE_IMAGE)
  --gateway-image IMAGE         gateway nginx image (default: ${GATEWAY_IMAGE};
                                env GATEWAY_IMAGE)
  --prometheus-image IMAGE      Prometheus image (default: ${PROMETHEUS_IMAGE};
                                env PROMETHEUS_IMAGE)
  --tls-cert-dir DIR            directory holding tls.crt/tls.key
                                (default: ${TLS_CERT_DIR}; env TLS_CERT_DIR)
  --no-self-signed-tls          if Secret vela-tls is missing and DIR has no
                                cert/key, fail instead of generating a self-signed cert
  --skip-control-plane          skip control-plane base apply (incl. postgres/redis
                                StatefulSets), migration Job and app rollouts
                                (also allows omitting --control-plane-image)
  --skip-migrate                skip the migration Job (still rolls control-plane)
  --skip-console                skip console deployment
  --skip-gateway                skip TLS gateway/vela-tls deployment
  --skip-monitoring             skip vela-monitoring Prometheus deployment
  --timeout DURATION            rollout / Job timeout, e.g. 180s or 5m
                                (default: ${TIMEOUT}; env DEPLOY_TIMEOUT)
  --dry-run                     print the planned steps/commands only; never
                                contacts or modifies the cluster
  -h, --help                    show this help

Deployment order:
  1. Preflight: kubectl/context reachable; namespace, required Secrets
     (control-plane-secrets, pg-tls) and ConfigMap control-plane-routing exist.
  2. Control-plane base resources from control-plane.yaml (everything except
     ConfigMap control-plane-routing, Secrets, and the four app Deployments),
     including the postgres and redis StatefulSets and their volumeClaimTemplates.
     Waits for statefulset/postgres and statefulset/redis rollouts before
     migration. Refuses to apply over legacy postgres/redis Deployments (or
     orphan postgres-data/redis-data PVCs) until migrated per the README.
  3. Migration Job from migrate.yaml (control-plane-migrate-v12), image replaced
     with --control-plane-image; waits for completion and prints logs.
  4. Control-plane app Deployments (api/relay/dispatcher/reconciler) with
     --control-plane-image, then waits for rollout.
  5. Console from console/deploy/kubernetes/console.yaml with --console-image.
  6. Gateway/TLS: reuse Secret vela-tls if present; otherwise use
     DIR/tls.crt+DIR/tls.key or generate a self-signed cert, create the Secret,
     then apply gateway.yaml with --gateway-image.
  7. Monitoring: apply monitoring.yaml with --prometheus-image (its own
     vela-monitoring namespace) and wait for deployment/prometheus.

Image mirroring:
  - Repository manifests use canonical upstream/ghcr refs (postgres:18-alpine,
    redis:7-alpine, nginx:1.27-alpine, prometheus:v3.15.1, python:3.12-alpine,
    ghcr.io/ai-hermes/vela-*). --image-registry/--image-prefix rewrite those
    canonical refs, e.g. registry registry.example.com +
    prefix /container -> registry.example.com/container/<repo>.
    Explicit refs that already contain another registry (or the target registry)
    are left unchanged.

Notes:
  - Existing control-plane-routing profiles/bootstrap and all Secrets are
    preserved; the script filters them out of the manifests before apply.
  - Existing Secret vela-tls is reused and never overwritten.
  - All steps are idempotent and safe to re-run.
EOF
}

die() { echo "ERROR: $*" >&2; exit 1; }
log() { echo "==> $*"; }
warn() { echo "WARN: $*" >&2; }

require_value() {
  [[ $# -ge 2 && -n "$2" ]] || die "$1 requires a value"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --context)
      require_value "$1" "${2:-}"; CONTEXT="$2"; shift 2 ;;
    --context=*) CONTEXT="${1#*=}"; shift ;;
    --namespace)
      require_value "$1" "${2:-}"; NAMESPACE="$2"; shift 2 ;;
    --namespace=*) NAMESPACE="${1#*=}"; shift ;;
    --image-registry)
      require_value "$1" "${2:-}"; IMAGE_REGISTRY="$2"; shift 2 ;;
    --image-registry=*) IMAGE_REGISTRY="${1#*=}"; shift ;;
    --image-prefix)
      require_value "$1" "${2:-}"; IMAGE_PREFIX="$2"; shift 2 ;;
    --image-prefix=*) IMAGE_PREFIX="${1#*=}"; shift ;;
    --control-plane-image)
      require_value "$1" "${2:-}"; CONTROL_PLANE_IMAGE="$2"; shift 2 ;;
    --control-plane-image=*) CONTROL_PLANE_IMAGE="${1#*=}"; shift ;;
    --console-image)
      require_value "$1" "${2:-}"; CONSOLE_IMAGE="$2"; shift 2 ;;
    --console-image=*) CONSOLE_IMAGE="${1#*=}"; shift ;;
    --gateway-image)
      require_value "$1" "${2:-}"; GATEWAY_IMAGE="$2"; shift 2 ;;
    --gateway-image=*) GATEWAY_IMAGE="${1#*=}"; shift ;;
    --prometheus-image)
      require_value "$1" "${2:-}"; PROMETHEUS_IMAGE="$2"; shift 2 ;;
    --prometheus-image=*) PROMETHEUS_IMAGE="${1#*=}"; shift ;;
    --tls-cert-dir)
      require_value "$1" "${2:-}"; TLS_CERT_DIR="$2"; shift 2 ;;
    --tls-cert-dir=*) TLS_CERT_DIR="${1#*=}"; shift ;;
    --no-self-signed-tls) NO_SELF_SIGNED_TLS=1; shift ;;
    --skip-control-plane) SKIP_CONTROL_PLANE=1; shift ;;
    --skip-console) SKIP_CONSOLE=1; shift ;;
    --skip-gateway) SKIP_GATEWAY=1; shift ;;
    --skip-monitoring) SKIP_MONITORING=1; shift ;;
    --skip-migrate) SKIP_MIGRATE=1; shift ;;
    --timeout)
      require_value "$1" "${2:-}"; TIMEOUT="$2"; shift 2 ;;
    --timeout=*) TIMEOUT="${1#*=}"; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --) shift; break ;;
    -*) echo "ERROR: unknown option: $1" >&2; usage >&2; exit 2 ;;
    *) die "unexpected argument: $1" ;;
  esac
done

[[ -n "$CONTEXT" ]] || die "--context must not be empty"
[[ -n "$NAMESPACE" ]] || die "--namespace must not be empty"
command -v python3 >/dev/null 2>&1 || die "python3 not found in PATH (required for manifest/image rendering)"
IMAGE_REGISTRY="${IMAGE_REGISTRY%/}"
IMAGE_PREFIX="${IMAGE_PREFIX#/}"
IMAGE_PREFIX="${IMAGE_PREFIX%/}"

# Parse timeout (integer seconds, <N>s, or <N>m) into TIMEOUT_SECS.
parse_timeout_secs() {
  local raw="$1"
  if [[ "$raw" =~ ^([0-9]+)s?$ ]]; then
    echo "${BASH_REMATCH[1]}"
  elif [[ "$raw" =~ ^([0-9]+)m$ ]]; then
    echo "$((BASH_REMATCH[1] * 60))"
  else
    die "invalid --timeout '${raw}' (use e.g. 180s, 5m, or a number of seconds)"
  fi
}
TIMEOUT_SECS="$(parse_timeout_secs "$TIMEOUT")"
(( TIMEOUT_SECS > 0 )) || die "--timeout must be positive"

# Effective toggles. Skipping control-plane includes its migration Job.
RUN_CONTROL_PLANE=$((1 - SKIP_CONTROL_PLANE))
RUN_MIGRATE=$(( SKIP_CONTROL_PLANE == 1 ? 0 : 1 - SKIP_MIGRATE ))
RUN_CONSOLE=$((1 - SKIP_CONSOLE))
RUN_GATEWAY=$((1 - SKIP_GATEWAY))
RUN_MONITORING=$((1 - SKIP_MONITORING))

# Resolve the migration Job name from the manifest (fallback to the v12 name).
JOB_NAME="$(awk '
  /^kind:[[:space:]]*Job[[:space:]]*$/ { in_job=1; next }
  in_job && /^[[:space:]]+name:[[:space:]]*/ {
    sub(/^[[:space:]]+name:[[:space:]]*/, "")
    print
    exit
  }
' "$MIGRATE_MANIFEST" 2>/dev/null || true)"
[[ -n "$JOB_NAME" ]] || JOB_NAME="control-plane-migrate-v12"

require_manifest() {
  local f="$1"
  [[ -f "$f" ]] || die "manifest not found: $f"
}
rewrite_image_ref() {
  python3 "$REPO_ROOT/scripts/image_refs.py" --registry "$IMAGE_REGISTRY" --prefix "$IMAGE_PREFIX" --ref "$1"
}
default_control_plane_image() {
  python3 - "$CONTROL_PLANE_MANIFEST" <<'PY'
import re
import sys

text = open(sys.argv[1], encoding="utf-8").read()
for m in re.finditer(r"(?m)^\s*image:\s*(\S+)\s*$", text):
    if "vela-control-plane" in m.group(1):
        print(m.group(1))
        break
else:
    print("ghcr.io/ai-hermes/vela-control-plane:main")
PY
}
if (( RUN_CONTROL_PLANE == 1 )); then
  require_manifest "$CONTROL_PLANE_MANIFEST"
  (( RUN_MIGRATE == 1 )) && require_manifest "$MIGRATE_MANIFEST"
  [[ -n "$CONTROL_PLANE_IMAGE" ]] || CONTROL_PLANE_IMAGE="$(default_control_plane_image)"
fi
(( RUN_CONSOLE == 1 )) && require_manifest "$CONSOLE_MANIFEST"
if (( RUN_GATEWAY == 1 )); then
  require_manifest "$GATEWAY_MANIFEST"
  [[ -x "$GEN_CERT_SCRIPT" ]] || [[ -f "$GEN_CERT_SCRIPT" ]] || die "certificate script not found: $GEN_CERT_SCRIPT"
fi
(( RUN_MONITORING == 1 )) && require_manifest "$MONITORING_MANIFEST"

CONTROL_PLANE_IMAGE="$(rewrite_image_ref "$CONTROL_PLANE_IMAGE")"
CONSOLE_IMAGE="$(rewrite_image_ref "$CONSOLE_IMAGE")"
GATEWAY_IMAGE="$(rewrite_image_ref "$GATEWAY_IMAGE")"
PROMETHEUS_IMAGE="$(rewrite_image_ref "$PROMETHEUS_IMAGE")"

k() { kubectl --context "$CONTEXT" "$@"; }
kn() { kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"; }

# Render a repository manifest with safe filtering and image overrides.
# Usage: render_manifest <file> <base|apps|migrate|all> [image]
#   base    - control-plane.yaml minus Secrets, ConfigMap control-plane-routing
#             and the four control-plane app Deployments (keeps postgres/redis
#             StatefulSets + volumeClaimTemplates, control-plane-config,
#             Services, ServiceAccounts, NetworkPolicies)
#   apps    - only control-plane-{api,relay,dispatcher,reconciler} Deployments,
#             with all image lines replaced by [image]
#   migrate - all docs (Job image replaced by [image], NetworkPolicies kept)
#   all     - all docs except Secrets and ConfigMap control-plane-routing;
#             image lines replaced by [image] when given
render_manifest() {
  local file="$1" mode="$2" image="${3:-}" registry="${4:-}" prefix="${5:-}"
  python3 - "$file" "$mode" "$image" "$registry" "$prefix" "$REPO_ROOT" <<'PY'
import os
import re
import sys

path, mode, image, registry, prefix, repo_root = sys.argv[1:7]
sys.path.insert(0, os.path.join(repo_root, "scripts"))
from image_refs import rewrite_ref

with open(path, "r", encoding="utf-8") as fh:
    text = fh.read()

docs = re.split(r"(?m)^---[ \t]*$", text)
APP_DEPLOYS = {
    "control-plane-api",
    "control-plane-relay",
    "control-plane-dispatcher",
    "control-plane-reconciler",
}
IMAGE_RE = re.compile(r"(?m)^([ \t]*image:\s*)(\S+)([ \t]*)$")


def kind(doc):
    m = re.search(r"(?m)^kind:\s*(\S+)\s*$", doc)
    return m.group(1) if m else ""


def meta_name(doc):
    m = re.search(
        r"(?ms)^metadata:\s*\n(?:[ \t]+.*\n)*?[ \t]+name:\s*(\S+)\s*$", doc
    )
    return m.group(1) if m else ""


def rewrite_images(doc):
    return IMAGE_RE.sub(
        lambda m: m.group(1) + rewrite_ref(m.group(2), registry, prefix) + m.group(3),
        doc,
    )


def replace_images(doc):
    if not image:
        return rewrite_images(doc)
    return re.sub(
        r"(?m)^([ \t]*image:\s*).*$",
        lambda m: m.group(1) + image,
        doc,
    )


out = []
for raw in docs:
    doc = raw.strip("\n")
    if not doc.strip():
        continue
    k = kind(doc)
    name = meta_name(doc)
    if not k:
        # Comment-only document (e.g. header before the first `---`).
        continue
    # Never apply Secrets from repository manifests.
    if k == "Secret":
        continue
    # Operational data: never overwrite live routing profiles/bootstrap.
    if k == "ConfigMap" and name == "control-plane-routing":
        continue
    if mode == "base":
        if k == "Deployment" and name in APP_DEPLOYS:
            continue
        out.append(rewrite_images(doc))
    elif mode == "apps":
        if k == "Deployment" and name in APP_DEPLOYS:
            out.append(replace_images(doc))
    elif mode == "migrate":
        out.append(replace_images(doc))
    elif mode == "all":
        out.append(replace_images(doc))
    else:
        raise SystemExit(f"unknown render mode: {mode}")

if out:
    sys.stdout.write("---\n" + "\n---\n".join(out) + "\n")
PY
}

preflight() {
  log "preflight: context=${CONTEXT} namespace=${NAMESPACE}"
  if (( DRY_RUN == 1 )); then
    log "[dry-run] would require kubectl in PATH and a reachable context"
    if (( RUN_CONTROL_PLANE == 1 )); then
      echo "[dry-run] would check namespace ${NAMESPACE}, Secrets ${NAMESPACE}/{control-plane-secrets,pg-tls}, ConfigMap ${NAMESPACE}/control-plane-routing"
      if (( RUN_MIGRATE == 1 )); then
        echo "[dry-run] would check for migrate-database-url in ${NAMESPACE}/control-plane-secrets"
      fi
      echo "[dry-run] would NOT create or overwrite those Secrets/ConfigMap"
      echo "[dry-run] would refuse legacy postgres/redis Deployments or orphan postgres-data/redis-data PVCs; migrate per control-plane/deploy/kubernetes/README.md"
    elif (( RUN_CONSOLE == 1 || RUN_GATEWAY == 1 )); then
      echo "[dry-run] would check namespace ${NAMESPACE} exists"
    fi
    return 0
  fi
  command -v kubectl >/dev/null 2>&1 || die "kubectl not found in PATH"
  command -v python3 >/dev/null 2>&1 || die "python3 not found in PATH (required to render manifests safely)"
  kubectl --context "$CONTEXT" get ns >/dev/null 2>&1 \
    || die "cannot reach cluster context '${CONTEXT}' with kubectl"
  if (( RUN_CONTROL_PLANE || RUN_CONSOLE || RUN_GATEWAY )); then
    k get ns "$NAMESPACE" >/dev/null 2>&1 \
      || die "namespace '${NAMESPACE}' not found in context '${CONTEXT}' (initialize the lab namespace first; see control-plane/deploy/kubernetes/README.md)"
  fi
  if (( RUN_CONTROL_PLANE == 1 )); then
    local item
    for item in control-plane-secrets pg-tls; do
      kn get secret "$item" >/dev/null 2>&1 \
        || die "required Secret '${NAMESPACE}/${item}' not found; initialize it per control-plane/deploy/kubernetes/README.md (this script never creates or overwrites it)"
    done
    if (( RUN_MIGRATE == 1 )); then
      [[ "$(kn get secret control-plane-secrets -o go-template='{{if index .data "migrate-database-url"}}present{{end}}' 2>/dev/null)" == present ]] \
        || die "required key 'migrate-database-url' is missing or empty in Secret '${NAMESPACE}/control-plane-secrets'; see control-plane/deploy/kubernetes/README.md"
    fi
    kn get configmap control-plane-routing >/dev/null 2>&1 \
      || die "ConfigMap '${NAMESPACE}/control-plane-routing' not found; initialize routing profiles/bootstrap first (see control-plane/deploy/kubernetes/README.md). The script will not overwrite existing control-plane-routing data."
    # Legacy Deployments share the app=postgres/redis labels with the new
    # StatefulSets and their standalone PVCs are not referenced by the new
    # volumeClaimTemplates. Refuse instead of creating duplicate pods or
    # silently starting from empty StatefulSet PVCs (data-postgres-0/redis-0).
    local legacy
    for legacy in postgres redis; do
      if kn get deployment "$legacy" >/dev/null 2>&1; then
        die "legacy Deployment '${NAMESPACE}/${legacy}' still exists; remove it and migrate to StatefulSet ${legacy} (pod ${legacy}-0, PVC data-${legacy}-0) per control-plane/deploy/kubernetes/README.md before running deploy-all.sh"
      fi
    done
    if kn get pvc postgres-data >/dev/null 2>&1 && ! kn get statefulset postgres >/dev/null 2>&1; then
      die "legacy PVC '${NAMESPACE}/postgres-data' exists without StatefulSet postgres; migrate/backup-restore to data-postgres-0 per control-plane/deploy/kubernetes/README.md before running deploy-all.sh"
    fi
    if kn get pvc redis-data >/dev/null 2>&1 && ! kn get statefulset redis >/dev/null 2>&1; then
      die "legacy PVC '${NAMESPACE}/redis-data' exists without StatefulSet redis; migrate/backup-restore to data-redis-0 per control-plane/deploy/kubernetes/README.md before running deploy-all.sh"
    fi
  fi
  log "preflight: ok"
}

control_plane_base() {
  log "control-plane: applying base resources from control-plane.yaml (routing ConfigMap, Secrets and app Deployments excluded)"
  if (( DRY_RUN == 1 )); then
    echo "[dry-run] would run: render control-plane.yaml base (incl. StatefulSets postgres/redis + volumeClaimTemplates) | kubectl --context ${CONTEXT} -n ${NAMESPACE} apply -f -"
    echo "[dry-run] would preserve existing ConfigMap ${NAMESPACE}/control-plane-routing and all Secrets"
    if (( RUN_MIGRATE == 1 )); then
      echo "[dry-run] would wait for statefulset/postgres and statefulset/redis rollout before migration"
    fi
    return 0
  fi
  render_manifest "$CONTROL_PLANE_MANIFEST" base "" "$IMAGE_REGISTRY" "$IMAGE_PREFIX" | kn apply -f -
  if (( RUN_MIGRATE == 1 )); then
    log "control-plane: waiting for statefulset/postgres and statefulset/redis before migration"
    kn rollout status statefulset/postgres --timeout="$TIMEOUT"
    kn rollout status statefulset/redis --timeout="$TIMEOUT"
  fi
}

wait_for_job() {
  local name="$1"
  local deadline=$((SECONDS + TIMEOUT_SECS))
  local succeeded failed
  while :; do
    succeeded="$(kn get job "$name" -o jsonpath='{.status.succeeded}' 2>/dev/null || true)"
    failed="$(kn get job "$name" -o jsonpath='{.status.failed}' 2>/dev/null || true)"
    [[ "$succeeded" =~ ^[0-9]+$ ]] || succeeded=0
    [[ "$failed" =~ ^[0-9]+$ ]] || failed=0
    if (( succeeded >= 1 )); then
      return 0
    fi
    if (( failed >= 1 )); then
      echo "ERROR: migration Job ${name} failed (failed=${failed}); logs (tail):" >&2
      kn logs "job/${name}" --tail=100 >&2 2>/dev/null || true
      exit 1
    fi
    if (( SECONDS >= deadline )); then
      echo "ERROR: timed out waiting for Job ${name} after ${TIMEOUT}; logs (tail):" >&2
      kn logs "job/${name}" --tail=100 >&2 2>/dev/null || true
      exit 1
    fi
    sleep 2
  done
}

run_migration() {
  log "migration: running Job ${JOB_NAME} with image ${CONTROL_PLANE_IMAGE}"
  if (( DRY_RUN == 1 )); then
    echo "[dry-run] would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} delete job ${JOB_NAME} --ignore-not-found"
    echo "[dry-run] would run: render migrate.yaml (image=${CONTROL_PLANE_IMAGE}) | kubectl --context ${CONTEXT} -n ${NAMESPACE} apply -f -"
    echo "[dry-run] would wait up to ${TIMEOUT} for Job ${JOB_NAME} to complete; print logs and abort on failure"
    return 0
  fi
  kn delete job "$JOB_NAME" --ignore-not-found >/dev/null
  render_manifest "$MIGRATE_MANIFEST" migrate "$CONTROL_PLANE_IMAGE" "$IMAGE_REGISTRY" "$IMAGE_PREFIX" | kn apply -f -
  wait_for_job "$JOB_NAME"
  log "migration: Job ${JOB_NAME} completed; logs (tail):"
  kn logs "job/${JOB_NAME}" --tail=50 2>/dev/null || true
}

control_plane_rollout() {
  log "control-plane: applying app Deployments with image ${CONTROL_PLANE_IMAGE}"
  local container dep
  if (( DRY_RUN == 1 )); then
    echo "[dry-run] would run: render control-plane.yaml apps (image=${CONTROL_PLANE_IMAGE}) | kubectl --context ${CONTEXT} -n ${NAMESPACE} apply -f -"
    for container in api relay dispatcher reconciler; do
      dep="control-plane-${container}"
      echo "[dry-run] would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} set image deployment/${dep} ${container}=${CONTROL_PLANE_IMAGE}"
    done
    echo "[dry-run] would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} rollout status deployment/<api,relay,dispatcher,reconciler> --timeout=${TIMEOUT}"
    return 0
  fi
  render_manifest "$CONTROL_PLANE_MANIFEST" apps "$CONTROL_PLANE_IMAGE" "$IMAGE_REGISTRY" "$IMAGE_PREFIX" | kn apply -f -
  for container in api relay dispatcher reconciler; do
    dep="control-plane-${container}"
    kn set image "deployment/${dep}" "${container}=${CONTROL_PLANE_IMAGE}" >/dev/null
  done
  for container in api relay dispatcher reconciler; do
    dep="control-plane-${container}"
    log "waiting for deployment/${dep} rollout (timeout ${TIMEOUT})"
    kn rollout status "deployment/${dep}" --timeout="$TIMEOUT"
  done
}

deploy_console() {
  log "console: deploying image ${CONSOLE_IMAGE}"
  if (( DRY_RUN == 1 )); then
    echo "[dry-run] would run: render console/deploy/kubernetes/console.yaml (image=${CONSOLE_IMAGE}) | kubectl --context ${CONTEXT} -n ${NAMESPACE} apply -f -"
    echo "[dry-run] would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} set image deployment/console console=${CONSOLE_IMAGE}"
    echo "[dry-run] would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} rollout status deployment/console --timeout=${TIMEOUT}"
    return 0
  fi
  render_manifest "$CONSOLE_MANIFEST" all "$CONSOLE_IMAGE" "$IMAGE_REGISTRY" "$IMAGE_PREFIX" | kn apply -f -
  kn set image deployment/console "console=${CONSOLE_IMAGE}" >/dev/null
  kn rollout status deployment/console --timeout="$TIMEOUT"
}

deploy_gateway() {
  log "gateway/TLS: ensuring Secret vela-tls and deploying gateway image ${GATEWAY_IMAGE}"
  local cert="$TLS_CERT_DIR/tls.crt" key="$TLS_CERT_DIR/tls.key"
  if (( DRY_RUN == 1 )); then
    echo "[dry-run] would check Secret ${NAMESPACE}/vela-tls and reuse it if present"
    if (( NO_SELF_SIGNED_TLS == 1 )); then
      echo "[dry-run] if missing: use ${cert} + ${key} if present, otherwise fail (--no-self-signed-tls)"
    else
      echo "[dry-run] if missing: use ${cert} + ${key} if present, otherwise run ${GEN_CERT_SCRIPT} ${TLS_CERT_DIR}"
    fi
    echo "[dry-run] would create/apply Secret vela-tls only when missing"
    echo "[dry-run] would run: render gateway.yaml (image=${GATEWAY_IMAGE}) | kubectl --context ${CONTEXT} -n ${NAMESPACE} apply -f -"
    echo "[dry-run] would run: kubectl --context ${CONTEXT} -n ${NAMESPACE} rollout status deployment/gateway --timeout=${TIMEOUT}"
    return 0
  fi
  if kn get secret vela-tls >/dev/null 2>&1; then
    log "gateway/TLS: reusing existing Secret ${NAMESPACE}/vela-tls"
  else
    if [[ -f "$cert" && -f "$key" ]]; then
      log "gateway/TLS: creating Secret vela-tls from existing files in ${TLS_CERT_DIR}"
    elif (( NO_SELF_SIGNED_TLS == 1 )); then
      die "Secret ${NAMESPACE}/vela-tls is missing and --no-self-signed-tls was set; provide ${cert} and ${key} (or drop --no-self-signed-tls to generate a self-signed certificate)"
    else
      log "gateway/TLS: Secret vela-tls missing; generating self-signed certificate in ${TLS_CERT_DIR}"
      # The generator prints manual kubectl next steps; this script applies the
      # Secret itself, so keep its stdout out of the deployment log.
      bash "$GEN_CERT_SCRIPT" "$TLS_CERT_DIR" >/dev/null
    fi
    [[ -f "$cert" && -f "$key" ]] || die "TLS certificate/key not found: ${cert} / ${key}"
    kn create secret tls vela-tls --cert="$cert" --key="$key" --dry-run=client -o yaml | kn apply -f -
  fi
  render_manifest "$GATEWAY_MANIFEST" all "$GATEWAY_IMAGE" "$IMAGE_REGISTRY" "$IMAGE_PREFIX" | kn apply -f -
  kn rollout status deployment/gateway --timeout="$TIMEOUT"
}

deploy_monitoring() {
  log "monitoring: applying monitoring.yaml (namespace vela-monitoring, image ${PROMETHEUS_IMAGE})"
  if (( DRY_RUN == 1 )); then
    echo "[dry-run] would run: render monitoring.yaml (image=${PROMETHEUS_IMAGE}) | kubectl --context ${CONTEXT} apply -f -"
    echo "[dry-run] would run: kubectl --context ${CONTEXT} -n vela-monitoring rollout status deployment/prometheus --timeout=${TIMEOUT}"
    return 0
  fi
  render_manifest "$MONITORING_MANIFEST" all "$PROMETHEUS_IMAGE" "$IMAGE_REGISTRY" "$IMAGE_PREFIX" | k apply -f -
  k -n vela-monitoring rollout status deployment/prometheus --timeout="$TIMEOUT"
}

print_summary() {
  echo
  log "deployment summary"
  printf '  context:        %s\n' "$CONTEXT"
  printf '  namespace:      %s\n' "$NAMESPACE"
  printf '  image registry: %s\n' "${IMAGE_REGISTRY:-<default>}"
  printf '  image prefix:   %s\n' "${IMAGE_PREFIX:-<none>}"
  printf '  control-plane:  %s\n' "$( ((RUN_CONTROL_PLANE)) && echo "$CONTROL_PLANE_IMAGE" || echo skipped )"
  printf '  migration job:  %s\n' "$( ((RUN_MIGRATE)) && echo "$JOB_NAME" || echo skipped )"
  printf '  console:        %s\n' "$( ((RUN_CONSOLE)) && echo "$CONSOLE_IMAGE" || echo skipped )"
  printf '  gateway:        %s\n' "$( ((RUN_GATEWAY)) && echo "$GATEWAY_IMAGE" || echo skipped )"
  printf '  prometheus:     %s\n' "$( ((RUN_MONITORING)) && echo "$PROMETHEUS_IMAGE" || echo skipped )"

  if (( DRY_RUN == 1 )); then
    echo
    log "[dry-run] no cluster changes were made"
    return 0
  fi

  echo
  log "current deployments/images:"
  local dep imgs
  while IFS= read -r dep; do
    [[ -n "$dep" ]] || continue
    imgs="$(kn get deployment "$dep" -o jsonpath='{range .spec.template.spec.containers[*]}{.name}={.image}{" "}{end}' 2>/dev/null || true)"
    printf '  %-32s %s\n' "$dep" "$imgs"
  done < <(kn get deployments -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true)

  echo
  log "current statefulsets/images:"
  local sts
  while IFS= read -r sts; do
    [[ -n "$sts" ]] || continue
    imgs="$(kn get statefulset "$sts" -o jsonpath='{range .spec.template.spec.containers[*]}{.name}={.image}{" "}{end}' 2>/dev/null || true)"
    printf '  %-32s %s\n' "$sts" "$imgs"
  done < <(kn get statefulsets -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true)

  echo
  log "pods (${NAMESPACE} and vela-monitoring):"
  kn get pods -o wide 2>/dev/null || true
  k -n vela-monitoring get pods -o wide 2>/dev/null || true

  cat <<EOF

Next steps:
  - Gateway check: kubectl --context ${CONTEXT} -n ${NAMESPACE} port-forward svc/gateway 8443:443
    curl --cacert ${TLS_CERT_DIR}/tls.crt https://127.0.0.1:8443/healthz
  - Prometheus UI: kubectl --context ${CONTEXT} -n vela-monitoring port-forward svc/prometheus 9090:9090
  - Console E2E:   cd console && E2E_BASE_URL=https://<host> E2E_TENANT_KEY=... E2E_ADMIN_TOKEN=... npm run test:e2e
  - Runbook:       docs/operations-runbook.md (deployment, TLS, monitoring, backup/rotation)
EOF
}

main() {
  log "Vela deploy-all: context=${CONTEXT} namespace=${NAMESPACE} image_registry=${IMAGE_REGISTRY:-<default>} image_prefix=${IMAGE_PREFIX:-<none>} dry-run=${DRY_RUN}"
  preflight
  if (( RUN_CONTROL_PLANE == 1 )); then
    control_plane_base
    if (( RUN_MIGRATE == 1 )); then
      run_migration
    fi
    control_plane_rollout
  fi
  if (( RUN_CONSOLE == 1 )); then
    deploy_console
  fi
  if (( RUN_GATEWAY == 1 )); then
    deploy_gateway
  fi
  if (( RUN_MONITORING == 1 )); then
    deploy_monitoring
  fi
  print_summary
}

main "$@"
