#!/usr/bin/env python3
"""Lab-only HTTPS callback receiver for the D1-D3 e2e run.

Verifies the control plane's `v1=<hex HMAC-SHA256(secret, timestamp + "." + body)>`
signature, deduplicates by `X-Vela-Delivery-Id`, and exposes received events so
the runner can assert `request.completed` payloads. It never logs or returns
the signing secret, request prompts, or artifact bytes.
"""

import hashlib
import hmac
import json
import os
import ssl
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

LOCK = threading.Lock()
EVENTS = []
SEEN = set()
SECRET = b""


def sign(secret: bytes, timestamp: str, body: bytes) -> str:
    digest = hmac.new(secret, timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return "v1=" + digest


def verified(secret: bytes, timestamp: str, body: bytes, signature: str) -> bool:
    try:
        age = abs(time.time() - int(timestamp))
    except ValueError:
        return False
    return age <= 300 and hmac.compare_digest(sign(secret, timestamp, body), signature)


class Handler(BaseHTTPRequestHandler):
    server_version = "vela-e2e-callback/1"

    def log_message(self, fmt, *args):  # keep payloads and secrets out of logs
        sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

    def _json(self, code: int, payload) -> None:
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        url = urlparse(self.path)
        if url.path == "/healthz":
            self._json(200, {"ok": True})
            return
        if url.path == "/events":
            request_id = parse_qs(url.query).get("requestId", [""])[0]
            with LOCK:
                events = [e for e in EVENTS if not request_id or e["request"].get("id") == request_id]
            self._json(200, {"events": events})
            return
        self._json(404, {"error": "not found"})

    def do_POST(self):  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        if length > 64 * 1024:
            self._json(413, {"error": "too large"})
            return
        body = self.rfile.read(length)
        if self.path != "/callbacks":
            self._json(404, {"error": "not found"})
            return
        timestamp = self.headers.get("X-Vela-Timestamp", "")
        signature = self.headers.get("X-Vela-Signature", "")
        if not SECRET or not verified(SECRET, timestamp, body, signature):
            self._json(401, {"error": "invalid signature"})
            return
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            self._json(400, {"error": "invalid json"})
            return
        delivery_id = self.headers.get("X-Vela-Delivery-Id", "")
        event = self.headers.get("X-Vela-Event", "")
        with LOCK:
            if delivery_id not in SEEN:
                SEEN.add(delivery_id)
                EVENTS.append(
                    {
                        "event": event,
                        "deliveryId": delivery_id,
                        "attempt": payload.get("attempt"),
                        "occurredAt": payload.get("occurredAt"),
                        "request": payload.get("request", {}),
                    }
                )
        self.send_response(204)
        self.end_headers()


def self_test() -> int:
    secret = b"e2e-self-test-secret"
    body = b'{"event":"request.completed"}'
    timestamp = str(int(time.time()))
    signature = sign(secret, timestamp, body)
    if not verified(secret, timestamp, body, signature):
        print("self-test FAIL: valid signature rejected")
        return 1
    if verified(secret, timestamp, body + b" ", signature):
        print("self-test FAIL: tampered body accepted")
        return 1
    if verified(secret, str(int(time.time()) - 301), body, sign(secret, str(int(time.time()) - 301), body)):
        print("self-test FAIL: stale timestamp accepted")
        return 1
    print("callback receiver self-test PASS")
    return 0


def main() -> int:
    global SECRET
    if "--self-test" in sys.argv:
        return self_test()
    secret_file = os.environ.get("CALLBACK_SECRET_FILE")
    if not secret_file:
        print("CALLBACK_SECRET_FILE is required", file=sys.stderr)
        return 2
    with open(secret_file, "rb") as handle:
        SECRET = handle.read().strip()
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8443"))
    server = ThreadingHTTPServer((host, port), Handler)
    cert = os.environ.get("TLS_CERT_FILE")
    key = os.environ.get("TLS_KEY_FILE")
    if cert and key:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
    print(json.dumps({"event": "listening", "host": host, "port": port}), flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
