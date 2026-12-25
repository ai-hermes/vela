#!/usr/bin/env python3
"""Fake upstream OAuth IdP + API for the 5.4e OBO-proxy lab e2e.

Role in the e2e (see samples/e2e/README.md):
  * POST /token     - upstream IdP. obo-proxy calls this with
                      grant_type=client_credentials + client_id/client_secret
                      + scope to fetch a short-lived access token.
  * GET  /v1/me     - upstream API. The gateway re-originates HTTPS here after
                      a token exchange; it asserts it received an exchanged
                      access token (never the "vela-placeholder" the Actor sent)
                      and returns only *safe evidence* (a constant label, a
                      fingerprint) - never the token itself.
  * GET  /healthz   - liveness (no auth).
  * GET  /status    - counters + whether the last /v1/me call carried a valid
                      exchanged token (unauthenticated; low sensitivity).

Security: the access token is never echoed in any response and never logged. A
token received on /v1/me is accepted only if /token issued it. This is a lab
fixture, not a production IdP: it stores issued tokens in process memory only.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import ssl
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ISSUED_TOKENS: dict[str, float] = {}  # token -> issued-at (monotonic)
LOCK = threading.Lock()
COUNTERS = {"token": 0, "me": 0, "me_valid_token": 0, "me_placeholder": 0}
LAST_ME = {"received": "none", "fingerprint": ""}


class Handler(BaseHTTPRequestHandler):
    server_version = "fake-upstream/1.0"

    def log_message(self, fmt, *args):  # keep secrets out of logs
        sys.stderr.write("%s - - [%s] %s\n" % (self.address_string(), self.log_date_time_string(), fmt % args))

    def _json(self, code, obj, extra=None):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self, limit=64 * 1024):
        length = int(self.headers.get("Content-Length") or 0)
        if length > limit:
            self._json(413, {"error": "payload too large"})
            return None
        return self.rfile.read(length) if length else b""

    def do_GET(self):
        if self.path == "/healthz":
            self._json(200, {"status": "ok"})
        elif self.path == "/status":
            with LOCK:
                self._json(200, {"counters": dict(COUNTERS), "lastMe": dict(LAST_ME)})
        elif self.path == "/v1/me":
            self._handle_me()
        else:
            self._json(404, {"error": "not found"})

    def _handle_me(self):
        auth = self.headers.get("Authorization") or ""
        with LOCK:
            COUNTERS["me"] += 1
            if auth.startswith("Bearer "):
                token = auth[len("Bearer "):]
            else:
                token = auth
            evidence = "missing"
            fingerprint = ""
            if token == "vela-placeholder":
                evidence = "placeholder"
                COUNTERS["me_placeholder"] += 1
            elif token and (token in ISSUED_TOKENS):
                evidence = "exchanged-fake-token"
                COUNTERS["me_valid_token"] += 1
            elif token:
                evidence = "unknown"
            fingerprint = hashlib.sha256(token.encode()).hexdigest()[:16] if token else ""
            LAST_ME.update({"received": evidence, "fingerprint": fingerprint})
            # Never echo the token. Evidence only.
            self._json(200, {
                "ok": evidence == "exchanged-fake-token",
                "received": evidence,
                "fingerprint": fingerprint,
                "upstream": "fake-upstream",
            })

    def do_POST(self):
        if self.path == "/token":
            self._handle_token()
        else:
            self._json(404, {"error": "not found"})

    def _handle_token(self):
        body = self._read_body()
        if body is None:
            return
        ctype = self.headers.get("Content-Type", "")
        if "application/x-www-form-urlencoded" not in ctype:
            self._json(415, {"error": "unsupported media type"})
            return
        from urllib.parse import parse_qs
        form = parse_qs(body.decode("utf-8"))
        grant = (form.get("grant_type") or [""])[0]
        client_id = (form.get("client_id") or [""])[0]
        client_secret = (form.get("client_secret") or [""])[0]
        scope = (form.get("scope") or [""])[0]

        expect_id = os.environ.get("FAKE_CLIENT_ID", "fake-client")
        expect_secret = os.environ.get("FAKE_CLIENT_SECRET", "fake-client-secret")
        if grant != "client_credentials":
            self._json(400, {"error": "invalid_grant"})
            return
        if client_id != expect_id or client_secret != expect_secret:
            self._json(401, {"error": "invalid_client"})
            return

        token = "fake-" + uuid.uuid4().hex
        with LOCK:
            ISSUED_TOKENS[token] = time.monotonic()
            COUNTERS["token"] += 1
        expires_in = int(os.environ.get("FAKE_TOKEN_TTL", "60"))
        self._json(200, {
            "access_token": token,
            "token_type": "Bearer",
            "expires_in": expires_in,
            "scope": scope,
        })


def build_server(port, certfile, keyfile):
    httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    if certfile and keyfile:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(certfile=certfile, keyfile=keyfile)
        httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)
    return httpd


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=int(os.environ.get("FAKE_PORT", "8443")))
    ap.add_argument("--cert", default=os.environ.get("FAKE_TLS_CERT_FILE", ""))
    ap.add_argument("--key", default=os.environ.get("FAKE_TLS_KEY_FILE", ""))
    args = ap.parse_args()
    if bool(args.cert) != bool(args.key):
        print("--cert and --key must be provided together", file=sys.stderr)
        return 2
    httpd = build_server(args.port, args.cert, args.key)
    print(f"fake-upstream listening on :{args.port} (tls={'on' if args.cert else 'off'})", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    raise SystemExit(main())