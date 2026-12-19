#!/usr/bin/env bash
# End-to-end tests for gc-registry.sh against a local in-memory fake registry.
#
# No real registry, Docker daemon, or cluster is used: fake-registry.py binds
# 127.0.0.1 on an ephemeral port and exits when this script finishes.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GC="${SCRIPT_DIR}/../gc-registry.sh"
FAKE="${SCRIPT_DIR}/fake-registry.py"

TMPDIR="$(mktemp -d)"
SERVER_PID=""
cleanup() {
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf -- "$TMPDIR"
}
trap cleanup EXIT

command -v curl >/dev/null 2>&1 || { echo "curl not found" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "python3 not found" >&2; exit 1; }

PORT_FILE="$TMPDIR/port"
python3 "$FAKE" "$PORT_FILE" &
SERVER_PID=$!
for _ in $(seq 1 100); do
  [[ -s "$PORT_FILE" ]] && break
  sleep 0.05
done
[[ -s "$PORT_FILE" ]] || { echo "fake registry did not start" >&2; exit 1; }
PORT="$(cat "$PORT_FILE")"
BASE="http://127.0.0.1:${PORT}"

reset_state() {
  curl -fsS -X POST "${BASE}/_test/reset" >/dev/null
}

fetch_state() {
  curl -fsS "${BASE}/_test/state" > "$TMPDIR/state.json"
}

run_gc() {
  local out rc
  set +e
  out="$(bash "$GC" --registry "$BASE" "$@" 2>&1)"
  rc=$?
  set -e
  printf '%s\n' "$out" > "$TMPDIR/out.txt"
  if [[ $rc -ne 0 ]]; then
    echo "FAIL: gc-registry.sh exited ${rc} with args: $*" >&2
    cat "$TMPDIR/out.txt" >&2
    exit 1
  fi
}

pass() { echo "PASS: $*"; }

# --- Test 1: --help lists all three default repositories --------------------
help_out="$(bash "$GC" --help)"
for repo in vela/vela-control-plane vela/vela-runtime vela/vela-console; do
  if ! grep -q "$repo" <<<"$help_out"; then
    echo "FAIL: --help missing default repo ${repo}" >&2
    exit 1
  fi
done
pass "--help lists all three default repositories"

# --- Test 2: default repos dry-run includes console, sends no DELETE --------
reset_state
run_gc \
  --keep vela/vela-control-plane:sha-new \
  --keep vela/vela-runtime:sha-new \
  --keep vela/vela-console:sha-new \
  --dry-run
for repo in vela/vela-control-plane vela/vela-runtime vela/vela-console; do
  grep -q "=== repository: ${repo}" "$TMPDIR/out.txt" || {
    echo "FAIL: dry-run did not process default repo ${repo}" >&2
    exit 1
  }
done
grep -q "would delete .* (tags: old)" "$TMPDIR/out.txt" || {
  echo "FAIL: dry-run did not list console old tag for deletion" >&2
  cat "$TMPDIR/out.txt" >&2
  exit 1
}
fetch_state
python3 - "$TMPDIR/state.json" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))
assert s["deletes"] == [], f"dry-run sent DELETE: {s['deletes']}"
assert not any(r[0] == "DELETE" for r in s["requests"]), "dry-run sent DELETE request"
paths = [r[1] for r in s["requests"] if r[0] in ("GET", "HEAD")]
assert any("/v2/vela/vela-console/tags/list" in p for p in paths), "console tags not queried"
PY
pass "default dry-run processes three repos incl. console and sends no DELETE"

# --- Test 3: --apply deletes only unkept digests, protects shared digest,
#             and skips a repo with no matching keep tag ---------------------
reset_state
run_gc \
  --keep vela/vela-control-plane:sha-new \
  --keep vela/vela-runtime:no-such-tag \
  --keep vela/vela-console:sha-new \
  --keep vela/vela-console:sha-old \
  --apply
grep -q "no matching kept tag for vela/vela-runtime" "$TMPDIR/out.txt" || {
  echo "FAIL: runtime should be skipped when keep tag does not exist" >&2
  cat "$TMPDIR/out.txt" >&2
  exit 1
}
fetch_state
python3 - "$TMPDIR/state.json" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))
initial = s["initial_tags"]
tags = s["tags"]
deleted = {(d["repo"], d["digest"]) for d in s["deletes"]}

cp_old = initial["vela/vela-control-plane"]["sha-old"]
cp_latest = initial["vela/vela-control-plane"]["latest"]
cp_new = initial["vela/vela-control-plane"]["sha-new"]
assert ("vela/vela-control-plane", cp_old) in deleted, deleted
assert ("vela/vela-control-plane", cp_latest) in deleted, deleted
assert ("vela/vela-control-plane", cp_new) not in deleted, deleted

# runtime keep spec matches nothing -> repository skipped, nothing deleted
assert not any(r == "vela/vela-runtime" for r, _ in deleted), deleted
assert set(tags["vela/vela-runtime"]) == {"latest", "sha-new", "sha-old"}, tags["vela/vela-runtime"]

con_old = initial["vela/vela-console"]["old"]
con_new = initial["vela/vela-console"]["sha-new"]
con_shared = initial["vela/vela-console"]["sha-old"]
assert con_shared == initial["vela/vela-console"]["shared-alias"]
assert ("vela/vela-console", con_old) in deleted, deleted
assert ("vela/vela-console", con_new) not in deleted, deleted
assert ("vela/vela-console", con_shared) not in deleted, deleted
# shared digest protected via kept sha-old: alias/latest still present
assert set(tags["vela/vela-console"]) == {"latest", "sha-new", "sha-old", "shared-alias"}, tags["vela/vela-console"]
PY
pass "--apply deletes only unkept digests, keeps shared digest tags, skips unmatched repo"

# --- Test 4: --repo limits processing to the specified repository -----------
reset_state
run_gc \
  --repo vela/vela-runtime \
  --keep vela/vela-control-plane:sha-new \
  --keep vela/vela-runtime:sha-new \
  --apply
if grep -q "=== repository: vela/vela-control-plane" "$TMPDIR/out.txt" ||
   grep -q "=== repository: vela/vela-console" "$TMPDIR/out.txt"; then
  echo "FAIL: explicit --repo still processed other repositories" >&2
  cat "$TMPDIR/out.txt" >&2
  exit 1
fi
fetch_state
python3 - "$TMPDIR/state.json" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))
initial = s["initial_tags"]
tags = s["tags"]
deleted = {(d["repo"], d["digest"]) for d in s["deletes"]}
rt_new = initial["vela/vela-runtime"]["sha-new"]
rt_old = initial["vela/vela-runtime"]["sha-old"]
rt_latest = initial["vela/vela-runtime"]["latest"]
assert ("vela/vela-runtime", rt_new) not in deleted, deleted
assert ("vela/vela-runtime", rt_old) in deleted, deleted
assert ("vela/vela-runtime", rt_latest) in deleted, deleted
assert set(tags["vela/vela-runtime"]) == {"sha-new"}, tags["vela/vela-runtime"]
assert set(tags["vela/vela-control-plane"]) == {"latest", "sha-new", "sha-old"}, tags["vela/vela-control-plane"]
assert set(tags["vela/vela-console"]) == {"latest", "sha-new", "sha-old", "shared-alias", "old"}, tags["vela/vela-console"]
for req in s["requests"]:
    assert "vela-control-plane" not in req[1] and "vela-console" not in req[1], req
PY
pass "--repo processes only the specified repository"

# --- Test 5: --keep-latest keeps latest + newest created tag ----------------
reset_state
run_gc --repo vela/vela-console --keep-latest --apply
grep -q "newest tag is old" "$TMPDIR/out.txt" || {
  echo "FAIL: --keep-latest did not pick newest created tag 'old'" >&2
  cat "$TMPDIR/out.txt" >&2
  exit 1
}
fetch_state
python3 - "$TMPDIR/state.json" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))
initial = s["initial_tags"]
tags = s["tags"]
deleted = {(d["repo"], d["digest"]) for d in s["deletes"]}
con_new = initial["vela/vela-console"]["sha-new"]
con_old = initial["vela/vela-console"]["old"]
con_shared = initial["vela/vela-console"]["sha-old"]
# 'old' is newest created -> kept; 'latest' kept -> shared digest kept
assert ("vela/vela-console", con_old) not in deleted, deleted
assert ("vela/vela-console", con_shared) not in deleted, deleted
# sha-new is not latest and not newest -> deleted
assert ("vela/vela-console", con_new) in deleted, deleted
assert set(tags["vela/vela-console"]) == {"latest", "sha-old", "shared-alias", "old"}, tags["vela/vela-console"]
PY
pass "--keep-latest keeps latest and newest created tag"

echo "ALL TESTS PASSED"
