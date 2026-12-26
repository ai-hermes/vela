#!/usr/bin/env python3
"""Minimal TLS termination proxy for the lab control-plane API.

obo-proxy requires an HTTPS OBO_CONTROL_PLANE_URL (plain http is accepted only
for loopback). The lab control-plane Service exposes plain HTTP on 8080, so
this stdlib-only proxy terminates TLS (cert/key mounted from cp-tls-proxy-tls)
and forwards bytes to the in-cluster control-plane Service. It is a lab-only
fixture; a deployment with an HTTPS control-plane endpoint does not need it.
"""
from __future__ import annotations

import socket
import socketserver
import ssl
import threading

CERT = "/etc/cp-tls-proxy/tls/tls.crt"
KEY = "/etc/cp-tls-proxy/tls/tls.key"
TARGET = ("control-plane.vela-control-plane.svc.cluster.local", 8080)
CONNECT_TIMEOUT = 10.0
TLS_HANDSHAKE_TIMEOUT = 10.0
# Let the OBO client retire idle pooled connections before the proxy closes them.
# Go's default HTTP transport uses a 90-second idle connection timeout.
RECV_TIMEOUT = 120.0


class Handler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(CERT, KEY)
        try:
            self.request.settimeout(TLS_HANDSHAKE_TIMEOUT)
            tls = ctx.wrap_socket(self.request, server_side=True)
            tls.settimeout(RECV_TIMEOUT)
        except Exception:
            return
        try:
            upstream = socket.create_connection(TARGET, timeout=CONNECT_TIMEOUT)
            upstream.settimeout(RECV_TIMEOUT)
        except Exception:
            tls.close()
            return

        def pipe(src: socket.socket, dst: socket.socket) -> None:
            try:
                while True:
                    data = src.recv(65536)
                    if not data:
                        break
                    dst.sendall(data)
            except Exception:
                pass
            finally:
                try:
                    dst.shutdown(socket.SHUT_WR)
                except Exception:
                    pass

        t1 = threading.Thread(target=pipe, args=(tls, upstream), daemon=True)
        t2 = threading.Thread(target=pipe, args=(upstream, tls), daemon=True)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        tls.close()
        upstream.close()


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


if __name__ == "__main__":
    Server(("0.0.0.0", 8443), Handler).serve_forever()
