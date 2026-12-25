#!/usr/bin/env python3
"""Rewrite Kubernetes manifest image refs for a configurable mirror.

The repository manifests reference canonical upstream/ghcr image names, e.g.
`postgres:18-alpine@sha256:...`, `nginx:1.27-alpine` or
`ghcr.io/ai-hermes/vela-control-plane@sha256:...`. Deployments can mirror all
images under a registry + optional prefix:

    IMAGE_REGISTRY=ai-insight-cr-cn-beijing.cr.volces.com/ \
    IMAGE_PREFIX=/container \
      python3 scripts/image_refs.py runtime/deploy/substrate/postgres.yaml

rewrites `postgres:18-alpine@...` to
`ai-insight-cr-cn-beijing.cr.volces.com/container/postgres:18-alpine@...`.

Rules:
  * canonical Docker Hub refs (no registry component) are prefixed;
  * `ghcr.io/ai-hermes/<rest>` is rewritten to `<registry>/<prefix>/<rest>`;
  * refs that already carry another explicit registry (including the configured
    registry itself) are left unchanged, so explicit full-image overrides work.

Environment variables IMAGE_REGISTRY / IMAGE_PREFIX provide defaults for
--registry / --prefix.
"""
from __future__ import annotations

import argparse
import os
import re
import sys

GHCR_PREFIX = "ghcr.io/ai-hermes/"
IMAGE_LINE_RE = re.compile(r"(?m)^([ \t]*image:\s*)(\S+)([ \t]*)$")


def normalize_registry(registry: str) -> str:
    return (registry or "").strip().rstrip("/")


def normalize_prefix(prefix: str) -> str:
    return (prefix or "").strip().strip("/")


def _is_registry_component(first: str) -> bool:
    return first == "localhost" or "." in first or ":" in first


def rewrite_ref(ref: str, registry: str = "", prefix: str = "") -> str:
    reg = normalize_registry(registry)
    pre = normalize_prefix(prefix)
    if not reg and not pre:
        return ref
    ref = ref.strip()
    if ref.startswith(GHCR_PREFIX):
        repo = ref[len(GHCR_PREFIX):]
    else:
        first = ref.split("/", 1)[0]
        if "/" in ref and _is_registry_component(first):
            # Explicit registry ref: honor it as-is (e.g. a full override or
            # an image already mirrored under the target registry).
            return ref
        repo = ref
    base = "/".join(part for part in (reg, pre) if part)
    return f"{base}/{repo}" if base else repo


def rewrite_manifest(text: str, registry: str = "", prefix: str = "") -> str:
    return IMAGE_LINE_RE.sub(
        lambda m: m.group(1) + rewrite_ref(m.group(2), registry, prefix) + m.group(3),
        text,
    )


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--registry", default=os.environ.get("IMAGE_REGISTRY", ""),
                    help="image registry, e.g. ai-insight-cr-cn-beijing.cr.volces.com/ (env IMAGE_REGISTRY)")
    ap.add_argument("--prefix", default=os.environ.get("IMAGE_PREFIX", ""),
                    help="optional repository prefix, e.g. /container (env IMAGE_PREFIX)")
    ap.add_argument("--ref", help="rewrite a single image reference and print it")
    ap.add_argument("files", nargs="*", help="manifest files to rewrite (default: stdin)")
    args = ap.parse_args(argv)

    if args.ref is not None:
        if args.files:
            ap.error("--ref cannot be combined with files")
        sys.stdout.write(rewrite_ref(args.ref, args.registry, args.prefix))
        return 0

    if not args.files:
        sys.stdout.write(rewrite_manifest(sys.stdin.read(), args.registry, args.prefix))
        return 0
    for path in args.files:
        with open(path, "r", encoding="utf-8") as fh:
            sys.stdout.write(rewrite_manifest(fh.read(), args.registry, args.prefix))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
