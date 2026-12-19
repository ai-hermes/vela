#!/usr/bin/env python3
"""Minimal in-memory Docker Registry HTTP API fake for gc-registry tests.

Usage: fake-registry.py <port-file>

Binds 127.0.0.1 on an ephemeral port and writes the chosen port to
<port-file>. Supports only the endpoints needed by gc-registry.sh plus a small
test control API:
  GET  /_test/state   -> JSON snapshot of tags, deletes, requests, initial tags
  POST /_test/reset   -> restore initial dataset and clear logs
"""
import copy
import hashlib
import json
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit


def sha(label):
    return "sha256:" + hashlib.sha256(label.encode()).hexdigest()


def build_initial():
    # (tag, image label, created timestamp). Tags with the same label share a
    # manifest digest; this is how the shared-digest protection is exercised.
    dataset = {
        "vela/vela-control-plane": [
            ("latest", "latest", "2026-01-01T00:00:00Z"),
            ("sha-new", "new", "2026-01-05T00:00:00Z"),
            ("sha-old", "old", "2026-01-02T00:00:00Z"),
        ],
        "vela/vela-runtime": [
            ("latest", "latest", "2026-01-01T00:00:00Z"),
            ("sha-new", "new", "2026-01-04T00:00:00Z"),
            ("sha-old", "old", "2026-01-02T00:00:00Z"),
        ],
        "vela/vela-console": [
            ("latest", "shared", "2026-01-01T00:00:00Z"),
            ("sha-new", "new", "2026-01-02T00:00:00Z"),
            ("sha-old", "shared", "2026-01-01T00:00:00Z"),
            ("shared-alias", "shared", "2026-01-01T00:00:00Z"),
            ("old", "old", "2026-01-03T00:00:00Z"),
        ],
    }

    repos = {}
    for repo, entries in dataset.items():
        tags = {}
        manifests = {}
        blobs = {}
        for tag, label, created in entries:
            digest = sha(f"{repo}:manifest:{label}")
            config_digest = sha(f"{repo}:config:{label}")
            manifest = {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "config": {
                    "mediaType": "application/vnd.oci.image.config.v1+json",
                    "digest": config_digest,
                    "size": 2,
                },
                "layers": [],
            }
            blob = {
                "created": created,
                "architecture": "amd64",
                "os": "linux",
            }
            tags[tag] = digest
            manifests[digest] = manifest
            blobs[config_digest] = blob
        repos[repo] = {
            "tags": tags,
            "manifests": manifests,
            "blobs": blobs,
        }
    return repos


INITIAL_REPOS = build_initial()
LOCK = threading.Lock()


def fresh_state():
    repos = copy.deepcopy(INITIAL_REPOS)
    initial_tags = {
        repo: dict(data["tags"]) for repo, data in repos.items()
    }
    return {
        "repos": repos,
        "initial_tags": initial_tags,
        "deletes": [],
        "requests": [],
    }


STATE = fresh_state()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, fmt, *args):
        pass

    def _record(self, method):
        with LOCK:
            STATE["requests"].append([method, self.path])

    def _respond(self, code, body=b"", headers=None, content_type="application/json"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        if content_type:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD" and body:
            self.wfile.write(body)

    def _path(self):
        return urlsplit(self.path).path

    def do_GET(self):
        self._handle_read()

    def do_HEAD(self):
        self._handle_read()

    def _handle_read(self):
        self._record(self.command)
        path = self._path()

        if path == "/_test/state":
            with LOCK:
                snapshot = {
                    "deletes": copy.deepcopy(STATE["deletes"]),
                    "requests": copy.deepcopy(STATE["requests"]),
                    "initial_tags": copy.deepcopy(STATE["initial_tags"]),
                    "tags": {
                        repo: dict(data["tags"])
                        for repo, data in STATE["repos"].items()
                    },
                    "catalog": sorted(STATE["repos"].keys()),
                }
            self._respond(200, snapshot)
            return

        if path == "/v2/_catalog":
            with LOCK:
                repos = sorted(STATE["repos"].keys())
            self._respond(200, {"repositories": repos})
            return

        m = re.match(r"^/v2/(.+)/tags/list$", path)
        if m:
            repo = unquote(m.group(1))
            with LOCK:
                data = STATE["repos"].get(repo)
                tags = sorted(data["tags"].keys()) if data else None
            if tags is None:
                self._respond(404, {"errors": [{"code": "NAME_UNKNOWN"}]})
            else:
                self._respond(200, {"name": repo, "tags": tags})
            return

        m = re.match(r"^/v2/(.+)/manifests/([^/]+)$", path)
        if m:
            repo = unquote(m.group(1))
            ref = unquote(m.group(2))
            with LOCK:
                data = STATE["repos"].get(repo)
                digest = None
                manifest = None
                if data is not None:
                    if ref in data["manifests"]:
                        digest = ref
                        manifest = data["manifests"][ref]
                    elif ref in data["tags"]:
                        digest = data["tags"][ref]
                        manifest = data["manifests"].get(digest)
            if manifest is None:
                self._respond(404, {"errors": [{"code": "MANIFEST_UNKNOWN"}]})
                return
            headers = {
                "Docker-Content-Digest": digest,
                "Content-Type": manifest.get(
                    "mediaType", "application/vnd.oci.image.manifest.v1+json"
                ),
            }
            if self.command == "HEAD":
                # send_response in _respond already adds Content-Type; avoid a
                # duplicate header by responding manually.
                self.send_response(200)
                self.send_header(
                    "Content-Type",
                    manifest.get(
                        "mediaType",
                        "application/vnd.oci.image.manifest.v1+json",
                    ),
                )
                self.send_header("Docker-Content-Digest", digest)
                self.send_header("Content-Length", "0")
                self.end_headers()
            else:
                self._respond(200, manifest, headers)
            return

        m = re.match(r"^/v2/(.+)/blobs/([^/]+)$", path)
        if m:
            repo = unquote(m.group(1))
            ref = unquote(m.group(2))
            with LOCK:
                data = STATE["repos"].get(repo)
                blob = data["blobs"].get(ref) if data else None
            if blob is None:
                self._respond(404, {"errors": [{"code": "BLOB_UNKNOWN"}]})
            else:
                self._respond(200, blob)
            return

        self._respond(404, {"errors": [{"code": "UNSUPPORTED"}]})

    def do_POST(self):
        self._record("POST")
        path = self._path()
        if path == "/_test/reset":
            global STATE
            with LOCK:
                STATE = fresh_state()
            self._respond(200, {"ok": True})
            return
        self._respond(404, {"errors": [{"code": "UNSUPPORTED"}]})

    def do_DELETE(self):
        self._record("DELETE")
        path = self._path()
        m = re.match(r"^/v2/(.+)/manifests/([^/]+)$", path)
        if not m:
            self._respond(404, {"errors": [{"code": "UNSUPPORTED"}]})
            return
        repo = unquote(m.group(1))
        ref = unquote(m.group(2))
        with LOCK:
            data = STATE["repos"].get(repo)
            digest = None
            if data is not None:
                if ref in data["manifests"]:
                    digest = ref
                elif ref in data["tags"]:
                    digest = data["tags"][ref]
            if digest is None:
                self._respond(404, {"errors": [{"code": "MANIFEST_UNKNOWN"}]})
                return
            data["manifests"].pop(digest, None)
            for tag in [t for t, d in data["tags"].items() if d == digest]:
                del data["tags"][tag]
            STATE["deletes"].append({"repo": repo, "ref": ref, "digest": digest})
        self._respond(202, b"", {"Docker-Content-Digest": digest}, content_type=None)


def main():
    if len(sys.argv) != 2:
        print("usage: fake-registry.py <port-file>", file=sys.stderr)
        return 2
    port_file = sys.argv[1]
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    with open(port_file, "w", encoding="utf-8") as f:
        f.write(str(port))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
