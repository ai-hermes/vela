from __future__ import annotations

import socket
import time
import unittest
from unittest.mock import patch

import proxy


class RecordingSocket:
    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.timeouts: list[float | None] = []

    def settimeout(self, value: float | None) -> None:
        self.timeouts.append(value)
        self.sock.settimeout(value)

    def recv(self, size: int) -> bytes:
        return self.sock.recv(size)

    def shutdown(self, how: int) -> None:
        self.sock.shutdown(how)

    def close(self) -> None:
        self.sock.close()


class RecordingSSLContext:
    def __init__(self, wrapped: RecordingSocket | None = None) -> None:
        self.wrapped = wrapped
        self.handshake_timeout: float | None = None

    def load_cert_chain(self, certfile: str, keyfile: str) -> None:
        pass

    def wrap_socket(self, sock: socket.socket, *, server_side: bool) -> RecordingSocket:
        self.handshake_timeout = sock.gettimeout()
        if self.wrapped is not None:
            return self.wrapped
        raise TimeoutError("test handshake timeout")


class HandlerTimeoutTests(unittest.TestCase):
    def test_tls_handshake_timeout_is_applied_before_wrap(self) -> None:
        request, peer = socket.socketpair()
        self.addCleanup(request.close)
        self.addCleanup(peer.close)
        ctx = RecordingSSLContext()

        with (
            patch.object(proxy, "TLS_HANDSHAKE_TIMEOUT", 0.03),
            patch.object(proxy.ssl, "SSLContext", return_value=ctx),
        ):
            proxy.Handler(request, ("127.0.0.1", 0), None)

        self.assertEqual(ctx.handshake_timeout, 0.03)

    def test_recv_timeout_bounds_idle_connections(self) -> None:
        request, client_peer = socket.socketpair()
        self.addCleanup(request.close)
        self.addCleanup(client_peer.close)
        upstream, upstream_peer = socket.socketpair()
        self.addCleanup(upstream.close)
        self.addCleanup(upstream_peer.close)
        tls = RecordingSocket(request)
        upstream_sock = RecordingSocket(upstream)
        ctx = RecordingSSLContext(tls)
        connect_calls: list[tuple[tuple[str, int], float | None]] = []

        def fake_create_connection(
            address: tuple[str, int], timeout: float | None = None
        ) -> RecordingSocket:
            connect_calls.append((address, timeout))
            return upstream_sock

        started = time.monotonic()
        with (
            patch.object(proxy, "TLS_HANDSHAKE_TIMEOUT", 0.03),
            patch.object(proxy, "CONNECT_TIMEOUT", 0.04),
            patch.object(proxy, "RECV_TIMEOUT", 0.08),
            patch.object(proxy.ssl, "SSLContext", return_value=ctx),
            patch.object(proxy.socket, "create_connection", side_effect=fake_create_connection),
        ):
            proxy.Handler(request, ("127.0.0.1", 0), None)
        elapsed = time.monotonic() - started

        self.assertEqual(ctx.handshake_timeout, 0.03)
        self.assertEqual(tls.timeouts, [0.08])
        self.assertEqual(upstream_sock.timeouts, [0.08])
        self.assertEqual(connect_calls, [(proxy.TARGET, 0.04)])
        self.assertLess(elapsed, 1.0)


if __name__ == "__main__":
    unittest.main()
