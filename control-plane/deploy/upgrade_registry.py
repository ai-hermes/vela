#!/usr/bin/env python3
"""One-time Vela schema-v3 upgrade. Run on aiinsight-cubesandbox.

Never prints credentials. Requires --execute; targets only kind-substrate /
vela-control-plane. Stops on error and leaves old workers stopped after migration.
"""
import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

K = ["kubectl", "--context", "kind-substrate", "-n", "vela-control-plane"]
WORKLOADS = ["control-plane-api", "control-plane-relay", "control-plane-dispatcher", "control-plane-reconciler"]


def kubectl(args, payload=None):
    result = subprocess.run(K + args, input=payload, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=210)
    if result.returncode:
        # Do not print kubectl output: validation errors may echo Secret data.
        raise RuntimeError("kubectl operation failed: " + " ".join(args[:3]))
    return result.stdout


def manifest_items(raw):
    # kubectl emits consecutive JSON objects for multi-document YAML.
    decoder = json.JSONDecoder()
    text, items = raw.decode().strip(), []
    while text:
        value, end = decoder.raw_decode(text)
        items.extend(value["items"] if value.get("kind") == "List" else [value])
        text = text[end:].lstrip()
    return items


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--backup-dir", required=True)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute is required")
    backup = Path(args.backup_dir)
    if not backup.is_absolute() or backup.exists():
        parser.error("backup directory must be a new absolute path")
    os.umask(0o077)
    backup.mkdir(mode=0o700, parents=False)
    root = Path(__file__).resolve().parent / "kubernetes"
    manifest = manifest_items(kubectl(["create", "--dry-run=client", "-f", str(root / "control-plane.yaml"), "-o", "json"]))
    deployments = json.loads(kubectl(["get", "deployments", *WORKLOADS, "-o", "json"]))
    (backup / "previous-deployments.json").write_text(json.dumps(deployments))
    # Backup first, then take a second consistent checkpoint after stopping writers.
    for name in ("before-stop.dump", "stopped.dump"):
        if name == "stopped.dump":
            kubectl(["scale", "deployment", *WORKLOADS, "--replicas=0"])
            deadline = time.monotonic() + 90
            while True:
                pods = json.loads(kubectl(["get", "pods", "-l", "app=vela-control-plane", "-o", "json"]))
                if not pods["items"]:
                    break
                if time.monotonic() > deadline:
                    raise RuntimeError("old control-plane pods did not stop")
                time.sleep(1)
        with (backup / name).open("wb") as output:
            result = subprocess.run(K + ["exec", "deploy/postgres", "--", "pg_dump", "-Fc", "-U", "vela", "-d", "vela"],
                                    stdout=output, stderr=subprocess.PIPE, timeout=120)
        if result.returncode or (backup / name).stat().st_size == 0:
            raise RuntimeError("PostgreSQL backup failed")
    print("Backups created; old control-plane writers stopped.", flush=True)

    secret = json.loads(kubectl(["get", "secret", "control-plane-secrets", "-o", "json"]))
    if "admin-token" not in secret["data"]:
        admin = base64.b64encode(secrets.token_urlsafe(48).encode()).decode()
        kubectl(["patch", "secret", "control-plane-secrets", "--type=merge", "--patch-file=/dev/stdin"],
                json.dumps({"data": {"admin-token": admin}}).encode())
    elif secret["data"]["admin-token"] == secret["data"].get("api-token"):
        raise RuntimeError("admin token must differ from legacy tenant token")
    safe_items = [item for item in manifest if item["kind"] in ("ConfigMap", "NetworkPolicy")]
    kubectl(["apply", "-f", "-"], json.dumps({"apiVersion": "v1", "kind": "List", "items": safe_items}).encode())
    kubectl(["apply", "-f", str(root / "migrate.yaml")])
    kubectl(["wait", "--for=condition=complete", "job/control-plane-migrate-v3", "--timeout=180s"])
    print("Schema-v3 migration completed. Starting routed components.", flush=True)
    kubectl(["apply", "-f", str(root / "control-plane.yaml")])
    for name in WORKLOADS:
        kubectl(["rollout", "status", "deployment/" + name, "--timeout=120s"])
    print("All routed components ready. Backup directory: " + str(backup), flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print("Upgrade stopped: " + str(error), file=sys.stderr)
        print("Inspect the migration Job before deciding recovery. Do not start legacy workers on schema v3.", file=sys.stderr)
        sys.exit(1)
