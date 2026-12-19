#!/usr/bin/env bash
# Garbage-collect old tags/manifests in the local container registry.
#
# Targets the registry HTTP API (default http://localhost:5001) and the Vela
# repositories (default: vela/vela-control-plane, vela/vela-runtime, and
# vela/vela-console).
#
# Usage:
#   gc-registry.sh --keep <repo:tag> [--keep <repo:tag> ...] [options]
#   gc-registry.sh --keep-latest [options]
#
# Options:
#   --registry URL       Registry base URL (default: http://localhost:5001)
#   --repo NAME          Repository to process (repeatable; default:
#                        vela/vela-control-plane, vela/vela-runtime, and
#                        vela/vela-console)
#   --keep REPO:TAG      Exact tag to keep (repeatable, e.g.
#                        vela/vela-control-plane:sha-abc1234,
#                        vela/vela-console:sha-abc1234)
#   --keep-latest        Per repository keep:
#                          1) tag `latest` if it exists, and
#                          2) the tag whose image config `created` timestamp
#                             (UTC ISO8601 from the registry blobs API) is
#                             newest.
#   --apply              Actually DELETE manifests (default is dry-run)
#   --dry-run            Explicit dry-run (default)
#   -h, --help           Show this help
#
# Safety:
#   - Default is dry-run; only --apply sends DELETE requests.
#   - At least one --keep or --keep-latest is required.
#   - A repository is skipped (not emptied) if none of its keep rules match an
#     existing tag.
#   - Deletion works by manifest digest. Tags sharing a digest cannot be
#     deleted individually; if any tag on a digest is kept, the whole digest
#     (and all tags pointing at it) is kept.
#   - Manifest/tag deletion does NOT free blob storage. Blob GC must be run
#     manually inside the registry container (commands printed at the end).
#
# Prerequisites: bash, curl, python3 (no jq required). Network access to the
# registry API from this host.
set -euo pipefail

REGISTRY="http://localhost:5001"
REPOS=()
KEEP_SPECS=()
KEEP_LATEST=0
APPLY=0
ACCEPT="application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json"

usage() {
  cat <<'EOF'
Garbage-collect old tags/manifests in the local container registry.

Usage:
  gc-registry.sh --keep <repo:tag> [--keep <repo:tag> ...] [options]
  gc-registry.sh --keep-latest [options]

Options:
  --registry URL       Registry base URL (default: http://localhost:5001)
  --repo NAME          Repository to process (repeatable; default:
                       vela/vela-control-plane, vela/vela-runtime, and
                       vela/vela-console)
  --keep REPO:TAG      Exact tag to keep (repeatable, e.g.
                       vela/vela-console:sha-abc1234)
  --keep-latest        Per repository keep `latest` if present and the tag with
                       the newest image config `created` timestamp (UTC).
  --apply              Actually DELETE manifests (default is dry-run)
  --dry-run            Explicit dry-run (default)
  -h, --help           Show this help

Default repositories: vela/vela-control-plane, vela/vela-runtime,
vela/vela-console.

Examples:
  gc-registry.sh --keep vela/vela-control-plane:sha-abc1234 \
    --keep vela/vela-runtime:sha-def5678 \
    --keep vela/vela-console:sha-ghi9012 --dry-run
  gc-registry.sh --keep-latest --dry-run
  gc-registry.sh --keep-latest --apply
  gc-registry.sh --repo vela/vela-console --keep vela/vela-console:latest --apply
Deletion is by manifest digest; digests referenced by any kept tag are never
deleted. A repo with no matching kept tag is skipped to avoid deleting all tags.
Blob GC is NOT performed by this script; manual docker exec instructions are
printed at the end.
EOF
}

die() { echo "ERROR: $*" >&2; exit 1; }
log() { echo "==> $*"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --registry)
      [[ $# -ge 2 ]] || die "--registry requires a value"
      REGISTRY="$2"; shift 2 ;;
    --registry=*) REGISTRY="${1#*=}"; shift ;;
    --repo)
      [[ $# -ge 2 ]] || die "--repo requires a value"
      REPOS+=("$2"); shift 2 ;;
    --repo=*) REPOS+=("${1#*=}"); shift ;;
    --keep)
      [[ $# -ge 2 ]] || die "--keep requires <repo:tag>"
      KEEP_SPECS+=("$2"); shift 2 ;;
    --keep=*) KEEP_SPECS+=("${1#*=}"); shift ;;
    --keep-latest) KEEP_LATEST=1; shift ;;
    --apply) APPLY=1; shift ;;
    --dry-run) APPLY=0; shift ;;
    --) shift; break ;;
    -*) echo "ERROR: unknown option: $1" >&2; usage >&2; exit 2 ;;
    *) die "unexpected argument: $1" ;;
  esac
done

REGISTRY="${REGISTRY%/}"
if [[ ${#REPOS[@]} -eq 0 ]]; then
  REPOS=("vela/vela-control-plane" "vela/vela-runtime" "vela/vela-console")
fi

command -v curl >/dev/null 2>&1 || die "curl not found in PATH"
command -v python3 >/dev/null 2>&1 || die "python3 not found in PATH"

if [[ ${#KEEP_SPECS[@]} -eq 0 ]] && (( KEEP_LATEST == 0 )); then
  die "refusing to delete all tags: pass at least one --keep <repo:tag> or --keep-latest"
fi

# Validate --keep syntax early.
if [[ ${#KEEP_SPECS[@]} -gt 0 ]]; then
  for spec in "${KEEP_SPECS[@]}"; do
    [[ "$spec" == *:* ]] || die "invalid --keep spec (expected <repo:tag>): $spec"
    [[ -n "${spec%:*}" && -n "${spec##*:}" ]] || die "invalid --keep spec (expected <repo:tag>): $spec"
  done
fi

WORKDIR="$(mktemp -d)"
cleanup() { rm -rf -- "$WORKDIR"; }
trap cleanup EXIT

log "registry: ${REGISTRY}"
log "mode: $([[ $APPLY -eq 1 ]] && echo 'APPLY (DELETE manifests)' || echo 'DRY-RUN (no changes; pass --apply)')"

est_contains() {
  local needle="$1"; shift
  local x
  for x in "$@"; do
    [[ "$x" == "$needle" ]] && return 0
  done
  return 1
}

urlencode() {
  python3 -c 'import sys,urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=":"))' "$1"
}

list_tags() {
  local repo="$1"
  local url="${REGISTRY}/v2/${repo}/tags/list"
  local body="$WORKDIR/tags.body" hdr="$WORKDIR/tags.hdr" all="$WORKDIR/tags.list"
  local code next
  : > "$all"
  while :; do
    code="$(curl -sS -D "$hdr" -o "$body" -w '%{http_code}' "$url")" || { echo "ERROR: request failed: ${url}" >&2; return 1; }
    if [[ "$code" == "404" ]]; then
      echo "WARN: repository ${repo} not found in registry ${REGISTRY}; skipping" >&2
      return 0
    fi
    if [[ "$code" != 2* ]]; then
      echo "ERROR: GET ${url} returned HTTP ${code}" >&2
      return 1
    fi
    python3 -c 'import json,sys
d=json.load(sys.stdin)
for t in (d.get("tags") or []):
    print(t)' < "$body" >> "$all"
    next="$(tr -d "\r" < "$hdr" | grep -i '^link:' | sed -n 's/.*<\([^>]*\)>; *rel="next".*/\1/p' | head -n1 || true)"
    [[ -n "$next" ]] || break
    if [[ "$next" == /* ]]; then
      url="${REGISTRY}${next}"
    else
      url="$next"
    fi
  done
  LC_ALL=C sort -u "$all"
}

resolve_digest() {
  local repo="$1" tag="$2"
  local hdr="$WORKDIR/manifest.hdr" enc code digest
  enc="$(urlencode "$tag")"
  code="$(curl -sS -I -D "$hdr" -o /dev/null -w '%{http_code}' \
    -H "Accept: ${ACCEPT}" \
    "${REGISTRY}/v2/${repo}/manifests/${enc}")" || { echo "ERROR: HEAD manifest failed: ${repo}:${tag}" >&2; return 1; }
  if [[ "$code" != 2* ]]; then
    code="$(curl -sS -D "$hdr" -o /dev/null -w '%{http_code}' \
      -H "Accept: ${ACCEPT}" \
      "${REGISTRY}/v2/${repo}/manifests/${enc}")" || { echo "ERROR: GET manifest failed: ${repo}:${tag}" >&2; return 1; }
  fi
  if [[ "$code" != 2* ]]; then
    echo "ERROR: manifest ${repo}:${tag} returned HTTP ${code}" >&2
    return 1
  fi
  digest="$(tr -d '\r' < "$hdr" | grep -i '^docker-content-digest:' | head -n1 | awk '{print $2}')"
  if [[ -z "$digest" ]]; then
    echo "ERROR: missing Docker-Content-Digest header for ${repo}:${tag}" >&2
    return 1
  fi
  printf '%s\n' "$digest"
}

get_manifest() {
  local repo="$1" ref="$2"
  local enc
  enc="$(urlencode "$ref")"
  curl -fsS -H "Accept: ${ACCEPT}" "${REGISTRY}/v2/${repo}/manifests/${enc}"
}

config_created() {
  local repo="$1" tag="$2"
  local manifest cfg_digest inner inner_manifest created
  manifest="$(get_manifest "$repo" "$tag")" || return 1
  cfg_digest="$(printf '%s' "$manifest" | python3 -c 'import json,sys
try:
    d = json.load(sys.stdin)
except Exception:
    d = {}
c = d.get("config") or {}
print(c.get("digest", "") if isinstance(c, dict) else "")')"
  if [[ -z "$cfg_digest" ]]; then
    inner="$(printf '%s' "$manifest" | python3 -c 'import json,sys
d = json.load(sys.stdin)
ms = d.get("manifests") or []
chosen = ""
for m in ms:
    p = m.get("platform") or {}
    if p.get("os") == "linux" and p.get("architecture") == "amd64":
        chosen = m.get("digest", "")
        break
if not chosen and ms:
    chosen = ms[0].get("digest", "")
print(chosen)')"
    if [[ -n "$inner" ]]; then
      inner_manifest="$(get_manifest "$repo" "$inner")" || return 1
      cfg_digest="$(printf '%s' "$inner_manifest" | python3 -c 'import json,sys
try:
    d = json.load(sys.stdin)
except Exception:
    d = {}
c = d.get("config") or {}
print(c.get("digest", "") if isinstance(c, dict) else "")')"
    fi
  fi
  [[ -n "$cfg_digest" ]] || return 1
  created="$(curl -fsS -H "Accept: ${ACCEPT}" "${REGISTRY}/v2/${repo}/blobs/${cfg_digest}" | python3 -c 'import json,sys
try:
    d = json.load(sys.stdin)
    print(d.get("created", ""))
except Exception:
    print("")')"
  [[ -n "$created" ]] || return 1
  printf '%s\n' "$created"
}

FAILURES=0

for repo in "${REPOS[@]}"; do
  echo
  echo "=== repository: ${repo}"

  tags_output="$(list_tags "$repo")" || { FAILURES=$((FAILURES + 1)); continue; }
  tags=()
  while IFS= read -r t; do
    [[ -n "$t" ]] && tags+=("$t")
  done <<< "$tags_output"

  if [[ ${#tags[@]} -eq 0 ]]; then
    echo "  no tags found; skipping"
    continue
  fi

  echo "  tags (${#tags[@]}): ${tags[*]}"

  # Collect kept tags for this repo.
  kept=()
  if [[ ${#KEEP_SPECS[@]} -gt 0 ]]; then
    for spec in "${KEEP_SPECS[@]}"; do
      spec_repo="${spec%:*}"
      spec_tag="${spec##*:}"
      if [[ "$spec_repo" == "$repo" ]]; then
        if ! est_contains "$spec_tag" "${kept[@]:-}"; then
          kept+=("$spec_tag")
        fi
      fi
    done
  fi

  if (( KEEP_LATEST == 1 )); then
    if est_contains "latest" "${tags[@]:-}" && ! est_contains "latest" "${kept[@]:-}"; then
      kept+=("latest")
    fi
    newest_tag=""
    newest_created=""
    for t in "${tags[@]}"; do
      created="$(config_created "$repo" "$t" 2>/dev/null || true)"
      if [[ -n "$created" ]]; then
        if [[ -z "$newest_created" || "$created" > "$newest_created" ]]; then
          newest_created="$created"
          newest_tag="$t"
        fi
      fi
    done
    if [[ -n "$newest_tag" ]]; then
      echo "  --keep-latest: newest tag is ${newest_tag} (created ${newest_created})"
      if ! est_contains "$newest_tag" "${kept[@]:-}"; then
        kept+=("$newest_tag")
      fi
    else
      echo "  WARN: --keep-latest could not resolve any image created timestamp" >&2
    fi
  fi

  # Drop --keep specs that do not exist and refuse to empty a repo by accident.
  kept_existing=()
  for k in "${kept[@]:-}"; do
    [[ -n "$k" ]] || continue
    if est_contains "$k" "${tags[@]:-}"; then
      kept_existing+=("$k")
    else
      echo "  WARN: keep tag not found in ${repo}: ${k}" >&2
    fi
  done
  kept=("${kept_existing[@]:-}")
  if [[ ${#kept[@]} -eq 0 || -z "${kept[0]:-}" ]]; then
    echo "  WARN: no matching kept tag for ${repo}; skipping repository (refusing to delete all tags)" >&2
    continue
  fi
  echo "  keeping: ${kept[*]}"

  # Map tag -> manifest digest.
  rows="$WORKDIR/rows.tsv"
  : > "$rows"
  for t in "${tags[@]}"; do
    if ! digest="$(resolve_digest "$repo" "$t")"; then
      echo "  WARN: skipping tag ${t}: could not resolve manifest digest" >&2
      FAILURES=$((FAILURES + 1))
      continue
    fi
    printf '%s\t%s\n' "$t" "$digest" >> "$rows"
  done

  if [[ ! -s "$rows" ]]; then
    echo "  no resolvable tags; skipping"
    continue
  fi

  # Group tags by digest; delete a digest only when no kept tag references it.
  digests=()
  while IFS= read -r d; do
    [[ -n "$d" ]] && digests+=("$d")
  done < <(cut -f2 "$rows" | LC_ALL=C sort -u)

  for d in "${digests[@]}"; do
    digest_tags=()
    while IFS= read -r t; do
      [[ -n "$t" ]] && digest_tags+=("$t")
    done < <(awk -F'\t' -v d="$d" '$2 == d {print $1}' "$rows")

    kept_hit=""
    for t in "${digest_tags[@]}"; do
      if est_contains "$t" "${kept[@]:-}"; then
        kept_hit="$t"
        break
      fi
    done
    tags_joined="$(IFS=,; echo "${digest_tags[*]}")"

    if [[ -n "$kept_hit" ]]; then
      echo "  keep   ${d} (tags: ${tags_joined}; kept via ${kept_hit})"
      continue
    fi

    if (( APPLY == 1 )); then
      code="$(curl -sS -X DELETE -o /dev/null -w '%{http_code}' \
        -H "Accept: ${ACCEPT}" \
        "${REGISTRY}/v2/${repo}/manifests/${d}")" || {
        echo "ERROR: DELETE failed for ${repo}@${d} (tags: ${tags_joined})" >&2
        FAILURES=$((FAILURES + 1))
        continue
      }
      if [[ "$code" == 2* ]]; then
        echo "  DELETE ${d} (tags: ${tags_joined}) -> HTTP ${code}"
      else
        echo "ERROR: DELETE ${repo}@${d} (tags: ${tags_joined}) -> HTTP ${code}" >&2
        FAILURES=$((FAILURES + 1))
      fi
    else
      echo "  [dry-run] would delete ${d} (tags: ${tags_joined})"
    fi
  done
done

echo
if (( APPLY == 1 )); then
  echo "done: manifest deletions applied where requested"
else
  echo "done: dry-run only; re-run with --apply to delete the manifests listed above"
fi
cat <<'EOF'

Blob GC (NOT executed by this script):
Manifest/tag deletion only removes tags/manifest references; blob storage is
reclaimed by running the registry garbage collector inside the registry
container. Confirm the container name and config path first, then:

  # 1. Inspect registry containers/images:
  docker ps --format '{{.Names}}\t{{.Image}}' | grep -i registry
  # 2. Dry-run garbage collection:
  docker exec <registry-container> bin/registry garbage-collect --dry-run /etc/docker/registry/config.yml
  # 3. Run garbage collection (safest: stop registry or put it read-only first):
  docker exec <registry-container> bin/registry garbage-collect /etc/docker/registry/config.yml
  # 4. Optional (distribution >= 2.7), also drop untagged manifests:
  docker exec <registry-container> bin/registry garbage-collect --delete-untagged /etc/docker/registry/config.yml

Verify /etc/docker/registry/config.yml inside the container (or the config path
from `docker inspect`) before running. GC is intentionally left manual.
EOF

if (( FAILURES > 0 )); then
  echo "completed with ${FAILURES} failure(s)" >&2
  exit 1
fi
