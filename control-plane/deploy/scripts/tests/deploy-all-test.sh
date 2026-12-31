#!/usr/bin/env bash
# Offline checks for the StatefulSet topology and deploy-all.sh dry-run.
#
# No cluster or kubectl access is used: a fake kubectl fails the test if the
# script invokes it during --dry-run.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
DEPLOY_ALL="$DEPLOY_DIR/scripts/deploy-all.sh"
MANIFEST="$DEPLOY_DIR/kubernetes/control-plane.yaml"

TMPDIR="$(mktemp -d)"
cleanup() { rm -rf -- "$TMPDIR"; }
trap cleanup EXIT

pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }

command -v python3 >/dev/null 2>&1 || fail "python3 not found"

# --- Test 1: manifest uses StatefulSets with volumeClaimTemplates -----------
python3 - "$MANIFEST" <<'PY'
import re, sys
text = open(sys.argv[1], encoding="utf-8").read()
docs = [d for d in re.split(r"(?m)^---[ \t]*$", text) if d.strip()]

def kind(doc):
    m = re.search(r"(?m)^kind:\s*(\S+)\s*$", doc)
    return m.group(1) if m else ""

def name(doc):
    m = re.search(r"(?ms)^metadata:\s*\n(?:[ \t]+.*\n)*?[ \t]+name:\s*(\S+)\s*$", doc)
    return m.group(1) if m else ""

by_kind = {}
for d in docs:
    by_kind.setdefault(kind(d), []).append(d)

for wl, size in (("postgres", "5Gi"), ("redis", "2Gi")):
    sts = [d for d in by_kind.get("StatefulSet", []) if name(d) == wl]
    assert len(sts) == 1, f"expected one StatefulSet/{wl}, got {len(sts)}"
    doc = sts[0]
    assert re.search(rf"(?m)^\s*serviceName:\s*{wl}-headless\s*$", doc), f"{wl} missing serviceName {wl}-headless"
    assert re.search(r"(?ms)^\s*persistentVolumeClaimRetentionPolicy:\s*\n\s*whenDeleted:\s*Retain\s*\n\s*whenScaled:\s*Retain\s*$", doc), f"{wl} missing Retain PVC retention policy"
    assert re.search(r"(?m)^\s*replicas:\s*1\s*$", doc), f"{wl} replicas must be 1"
    assert re.search(r"(?m)^\s*app:\s*" + wl + r"\s*$", doc), f"{wl} selector/labels missing"
    assert re.search(r"(?ms)^\s*volumeClaimTemplates:\s*\n(?:.*\n)*?\s*name:\s*data\s*$", doc), f"{wl} missing data volumeClaimTemplate"
    assert re.search(rf"(?m)^\s*storage:\s*{size}\s*$", doc), f"{wl} claim size {size} missing"
    assert not re.search(rf"claimName:\s*{wl}-data\b", doc), f"{wl} still references legacy PVC"
    assert "updateStrategy:" in doc, f"{wl} missing updateStrategy"
    svcs = [d for d in by_kind.get("Service", []) if name(d) == wl]
    assert len(svcs) == 1, f"expected one Service/{wl}"
    assert re.search(rf"(?m)^\s*app:\s*{wl}\s*$", svcs[0]), f"Service/{wl} selector changed"
    headless = [d for d in by_kind.get("Service", []) if name(d) == f"{wl}-headless"]
    assert len(headless) == 1, f"expected one headless Service/{wl}-headless"
    assert re.search(r"(?m)^\s*clusterIP:\s*None\s*$", headless[0]), f"Service/{wl}-headless must be headless"
    assert re.search(rf"(?m)^\s*app:\s*{wl}\s*$", headless[0]), f"Service/{wl}-headless selector changed"

for d in by_kind.get("Deployment", []):
    assert name(d) not in ("postgres", "redis"), f"legacy Deployment/{name(d)} still present"
assert not re.search(r"claimName:\s*(postgres|redis)-data\b", text), "legacy claimName found"
for np_name, wl in (("allow-postgres", "postgres"), ("allow-redis", "redis")):
    nps = [d for d in by_kind.get("NetworkPolicy", []) if name(d) == np_name]
    assert len(nps) == 1, f"missing NetworkPolicy/{np_name}"
    assert re.search(rf"(?m)^\s*app:\s*{wl}\s*$", nps[0]), f"NetworkPolicy/{np_name} selector changed"
PY
pass "manifest declares StatefulSets postgres/redis with data volumeClaimTemplates"

# --- Test 2: no stale workload/PVC references in deploy scripts ------------
for f in "$DEPLOY_DIR"/scripts/*.sh; do
  if grep -nE 'deployment/(postgres|redis)|claimName:\s*(postgres|redis)-data' "$f" >/dev/null; then
    fail "stale deployment/PVC reference in ${f}"
  fi
done
pass "deploy scripts have no stale deployment/postgres|redis or claimName refs"

# --- Test 3: deploy-all.sh --dry-run is pure output and shows StatefulSets ---
mkdir -p "$TMPDIR/bin"
cat > "$TMPDIR/bin/kubectl" <<'FAKE'
#!/usr/bin/env bash
echo "unexpected kubectl call: $*" >> "${FAKE_KUBECTL_LOG:?}"
exit 99
FAKE
chmod +x "$TMPDIR/bin/kubectl"
export FAKE_KUBECTL_LOG="$TMPDIR/kubectl.log"

set +e
out="$(PATH="$TMPDIR/bin:$PATH" bash "$DEPLOY_ALL" --dry-run \
  --context kind-substrate --namespace vela-control-plane \
  --control-plane-image localhost:5001/vela/vela-control-plane:test \
  --console-image localhost:5001/vela/vela-console:test 2>&1)"
rc=$?
set -e
[[ $rc -eq 0 ]] || { echo "$out" >&2; fail "deploy-all.sh --dry-run exited ${rc}"; }
[[ ! -s "$FAKE_KUBECTL_LOG" ]] || { cat "$FAKE_KUBECTL_LOG" >&2; fail "dry-run invoked kubectl"; }
grep -q "statefulset/postgres" <<<"$out" || { echo "$out" >&2; fail "dry-run missing statefulset/postgres"; }
grep -q "statefulset/redis" <<<"$out" || { echo "$out" >&2; fail "dry-run missing statefulset/redis"; }
if grep -qE "deployment/(postgres|redis)" <<<"$out"; then
  echo "$out" >&2; fail "dry-run still mentions deployment/postgres|redis"
fi
pass "deploy-all.sh --dry-run prints StatefulSet plan without contacting kubectl"

# --- Test 4: help mentions StatefulSet migration guard ----------------------
help_out="$(bash "$DEPLOY_ALL" --help)"
grep -q "StatefulSet" <<<"$help_out" || fail "--help missing StatefulSet description"
grep -q "legacy postgres/redis Deployments" <<<"$help_out" || fail "--help missing legacy migration note"
pass "--help documents StatefulSet topology and legacy migration guard"

# --- Test 5: canonical images and configurable registry/prefix ---------------
REPO_ROOT="$(cd "$DEPLOY_DIR/../.." && pwd)"
IMAGE_HELPER="$REPO_ROOT/scripts/image_refs.py"
[[ -f "$IMAGE_HELPER" ]] || fail "missing scripts/image_refs.py"
for f in "$DEPLOY_DIR/kubernetes/control-plane.yaml" "$DEPLOY_DIR/kubernetes/gateway.yaml"          "$DEPLOY_DIR/kubernetes/monitoring.yaml"; do
  if grep -nE 'localhost:5001/(offline|vendor)' "$f" >/dev/null; then
    fail "legacy offline/vendor image prefix still in $f"
  fi
done
grep -q 'image: postgres:18-alpine@sha256:b6a16ed0' "$DEPLOY_DIR/kubernetes/control-plane.yaml" \
  || fail "control-plane.yaml postgres image is not canonical"
grep -q 'image: redis:7-alpine@sha256:ca0acbb1' "$DEPLOY_DIR/kubernetes/control-plane.yaml" \
  || fail "control-plane.yaml redis image is not canonical"
grep -q 'image: nginx:1.27-alpine' "$DEPLOY_DIR/kubernetes/gateway.yaml" \
  || fail "gateway.yaml nginx image is not canonical"
grep -q 'image: prometheus:v3.15.1@sha256:d445d180' "$DEPLOY_DIR/kubernetes/monitoring.yaml" \
  || fail "monitoring.yaml prometheus image is not canonical"

rewritten="$(python3 "$IMAGE_HELPER" --registry registry.example.com --prefix /container \
  --ref 'postgres:18-alpine@sha256:abc')"
[[ "$rewritten" == "registry.example.com/container/postgres:18-alpine@sha256:abc" ]] \
  || fail "canonical image rewrite = $rewritten"
rewritten="$(python3 "$IMAGE_HELPER" --registry registry.example.com --prefix /container \
  --ref 'ghcr.io/ai-hermes/vela-control-plane@sha256:abc')"
[[ "$rewritten" == "registry.example.com/container/vela-control-plane@sha256:abc" ]] \
  || fail "ghcr image rewrite = $rewritten"
rewritten="$(python3 "$IMAGE_HELPER" --registry registry.example.com --prefix /container \
  --ref 'localhost:5001/vela/vela-control-plane:test')"
[[ "$rewritten" == "localhost:5001/vela/vela-control-plane:test" ]] \
  || fail "explicit registry image should be left unchanged: $rewritten"
rewritten_manifest="$(python3 "$IMAGE_HELPER" --registry registry.example.com --prefix /container \
  "$DEPLOY_DIR/kubernetes/control-plane.yaml")"
grep -q 'image: registry.example.com/container/postgres:18-alpine@sha256:b6a16ed0' <<<"$rewritten_manifest" \
  || fail "manifest postgres rewrite missing"
grep -q 'image: registry.example.com/container/redis:7-alpine@sha256:ca0acbb1' <<<"$rewritten_manifest" \
  || fail "manifest redis rewrite missing"
pass "image refs are canonical and registry/prefix rewriting works"

# --- Test 6: deploy-all --dry-run applies registry/prefix to defaults --------
set +e
out="$(PATH="$TMPDIR/bin:$PATH" bash "$DEPLOY_ALL" --dry-run \
  --context kind-substrate --namespace vela-control-plane \
  --image-registry registry.example.com --image-prefix /container 2>&1)"
rc=$?
set -e
[[ $rc -eq 0 ]] || { echo "$out" >&2; fail "deploy-all.sh --dry-run with registry/prefix exited ${rc}"; }
[[ ! -s "$FAKE_KUBECTL_LOG" ]] || { cat "$FAKE_KUBECTL_LOG" >&2; fail "dry-run with registry/prefix invoked kubectl"; }
grep -q 'registry.example.com/container/vela-control-plane@sha256:' <<<"$out" \
  || { echo "$out" >&2; fail "dry-run did not prefix control-plane default image"; }
grep -q 'registry.example.com/container/nginx:1.27-alpine' <<<"$out" \
  || { echo "$out" >&2; fail "dry-run did not prefix gateway default image"; }
grep -q 'registry.example.com/container/prometheus:v3.15.1@sha256:' <<<"$out" \
  || { echo "$out" >&2; fail "dry-run did not prefix prometheus default image"; }
pass "deploy-all --dry-run rewrites default images with registry/prefix"

# --- Test 7: migration preflight requires the Secret key --------------------
cat > "$TMPDIR/bin/kubectl" <<'FAKE'
#!/usr/bin/env bash
case " $* " in
  *" get secret control-plane-secrets -o "*)
    printf '%s' "${FAKE_MIGRATE_KEY:-}"
    ;;
  *" get "*) ;;
  *) exit 99 ;;
esac
FAKE
for scenario in missing present skip; do
  flags=(--skip-console --skip-gateway --skip-monitoring)
  key=""
  expected="required key 'migrate-database-url' is missing or empty"
  case "$scenario" in
    present) key=present; expected="legacy Deployment" ;;
    skip) flags+=(--skip-migrate); expected="legacy Deployment" ;;
  esac
  if out="$(PATH="$TMPDIR/bin:$PATH" FAKE_MIGRATE_KEY="$key" bash "$DEPLOY_ALL" "${flags[@]}" 2>&1)"; then
    fail "expected preflight to stop for scenario $scenario"
  fi
  grep -qF "$expected" <<<"$out" || { echo "$out" >&2; fail "unexpected preflight result for $scenario"; }
done
pass "migration preflight checks the URL key only when running the Job"
