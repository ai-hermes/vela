"""HTTP + SSE envelope over a :class:`~vela_runtime_sdk.adapter.HarnessAdapter`.

Implements the v1 frozen endpoints and the additive v2 endpoints:

- ``GET /health``, ``GET /readyz``, ``GET /capabilities``
- ``POST /submissions``, ``GET /submissions/:id``, ``GET /submissions/:id/stream``,
  ``GET /submissions/:id/tools?limit=&cursor=``
- ``POST /submissions/:id/cancel``, ``POST /submissions/:id/input``
- ``POST /prepare-sleep``, ``POST /wake``
- ``GET /submissions/:id/tool-audit``, ``POST /submissions/:id/tool-audit/ack``
  for adapters that attach a tool audit journal

Endpoints require ``Authorization: Bearer <VELA_API_TOKEN>`` except for the
Substrate Actor ``GET /readyz`` wakeup probe. Errors are JSON
``{"error": "<message>"}`` with a non-200 status; unknown internal errors become a
generic 503 and are logged without request bodies, headers or tokens.
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import queue
import re
import shutil
import threading
import time
from concurrent.futures import Future, wait
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

from .adapter import AdapterHealth, HarnessAdapter
from .errors import (
    AdapterNotFoundError,
    AdapterUnsupportedError,
    HttpError,
    map_adapter_error,
)
from .protocol import (
    DEFAULT_TOOL_PAGE_LIMIT,
    INPUT_BODY_MAX_BYTES,
    MAX_TOOL_PAGE_LIMIT,
    MIN_TOOL_PAGE_LIMIT,
    MODEL_SELECTION_ERROR_UNAVAILABLE,
    SUBMIT_BODY_MAX_BYTES,
    ToolCallPage,
    decode_tool_cursor,
    json_dumps_compact,
    json_loads_strict,
    parse_cancel_request,
    parse_input_request,
    parse_submit_request,
)
from .tool_audit import ToolAuditConflict, ToolAuditJournal, parse_audit_sequence

logger = logging.getLogger("vela_runtime_sdk.envelope")

_SUBMISSION_PATH = re.compile(
    r"^/submissions/([1-9]\d*)(?:/(stream|tools|cancel|input|tool-audit(?:/ack)?))?$"
)
_ARTIFACT_CONTENT_PATH = re.compile(
    r"^/submissions/([1-9]\d*)/artifacts/([A-Za-z0-9_-]{1,64})/content$"
)
_MAX_SAFE_INTEGER = 2**53 - 1


def _parse_submission_path(path: str) -> tuple[int, str | None] | None:
    match = _SUBMISSION_PATH.fullmatch(path)
    if match is None:
        return None
    value = int(match.group(1))
    if value > _MAX_SAFE_INTEGER:
        raise HttpError(400, "Invalid submission ID")
    return value, match.group(2)


def _query_first(query: dict[str, list[str]], name: str) -> str | None:
    values = query.get(name)
    if not values:
        return None
    return values[0]


def _content_length(handler: BaseHTTPRequestHandler) -> int:
    raw = handler.headers.get("Content-Length")
    if raw is None:
        return 0
    try:
        length = int(raw)
    except ValueError:
        raise HttpError(400, "Invalid Content-Length") from None
    if length < 0:
        raise HttpError(400, "Invalid Content-Length")
    return length


def _read_raw_body(
    handler: BaseHTTPRequestHandler,
    max_bytes: int,
    limit_label: str,
) -> str:
    length = _content_length(handler)
    if length > max_bytes:
        # Drain a bounded amount so the client can finish sending before receiving 413,
        # then close the connection because the remaining body is unread.
        drain = min(length, 2 * 1024 * 1024)
        remaining = drain
        try:
            while remaining > 0:
                chunk = handler.rfile.read(min(remaining, 65536))
                if not chunk:
                    break
                remaining -= len(chunk)
        except OSError:
            pass
        handler._body_consumed = length <= drain  # type: ignore[attr-defined]
        if not handler._body_consumed:  # type: ignore[attr-defined]
            handler.close_connection = True
        raise HttpError(413, f"Body exceeds {limit_label}")
    if length == 0:
        handler._body_consumed = True  # type: ignore[attr-defined]
        return ""
    data = handler.rfile.read(length)
    handler._body_consumed = True  # type: ignore[attr-defined]
    if len(data) != length:
        raise HttpError(400, "Incomplete request body")
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        raise HttpError(400, "Invalid JSON") from None


def _discard_body(handler: BaseHTTPRequestHandler, max_bytes: int = SUBMIT_BODY_MAX_BYTES) -> None:
    length = _content_length(handler)
    if length == 0:
        handler._body_consumed = True  # type: ignore[attr-defined]
        return
    if length > max_bytes:
        handler.close_connection = True
        raise HttpError(413, f"Body exceeds {max_bytes // 1024} KiB")
    remaining = length
    while remaining > 0:
        chunk = handler.rfile.read(min(remaining, 65536))
        if not chunk:
            break
        remaining -= len(chunk)
    handler._body_consumed = True  # type: ignore[attr-defined]


class RuntimeServer:
    """Run a :class:`HarnessAdapter` behind the Vela Runtime Protocol HTTP envelope.

    An adapter factory receives the configured or derived harness ID in Actor mode
    and ``None`` in standalone mode. A prebuilt Actor adapter must use that same ID.
    An opt-in adapter exposes a ``ToolAuditJournal`` as ``tool_audit_journal``.
    The adapter owns settlement replay and declares the capability after verification.
    """

    def __init__(
        self,
        adapter: HarnessAdapter | None = None,
        *,
        adapter_factory: Callable[[str | None], HarnessAdapter] | None = None,
        token: str | None = None,
        host: str = "127.0.0.1",
        port: int = 0,
        open_on_start: bool = True,
        heartbeat_interval: float = 5.0,
    ) -> None:
        resolved_token = token if token is not None else os.environ.get("VELA_API_TOKEN")
        if not resolved_token or len(resolved_token) < 16:
            raise ValueError("VELA_API_TOKEN must contain at least 16 characters")
        if not isinstance(port, int) or isinstance(port, bool) or port < 0 or port > 65535:
            raise ValueError("Invalid port")
        if heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval must be positive")
        self._metadata_dir = os.environ.get("VELA_ACTOR_METADATA_DIR")
        self._harness_prefix = os.environ.get("VELA_HARNESS_PREFIX", "")
        self._static_harness_id = None
        harness_id = None
        if self._actor_mode:
            if not self._harness_prefix.strip():
                raise ValueError("VELA_HARNESS_PREFIX is required in Substrate actor mode")
            self._static_harness_id = os.environ.get("VELA_HARNESS_ID") or None
            harness_id = self._static_harness_id or self._actor_harness_id(self._actor_identity())
        if adapter is None and adapter_factory is not None:
            adapter = adapter_factory(harness_id)
        elif adapter is None or adapter_factory is not None:
            raise ValueError("Provide either adapter or adapter_factory")
        self.adapter = adapter
        self._tool_audit_journal = getattr(adapter, "tool_audit_journal", None)
        self.token = resolved_token
        self.host = host
        self._requested_port = port
        self.port: int | None = None
        self.open_on_start = open_on_start
        self.heartbeat_interval = heartbeat_interval
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._lifecycle_lock = threading.Lock()
        self._started = False
        self._closed = False
        self._streams_lock = threading.Lock()
        self._active_stops: set[threading.Event] = set()
        self._activated = False
        self._activation_lock = threading.Lock()
        self._activation: Future[AdapterHealth] | None = None
        self._activation_retry_at = 0.0

    @property
    def _actor_mode(self) -> bool:
        return self._metadata_dir is not None

    def _actor_identity(self) -> dict[str, str]:
        if not self._metadata_dir:
            raise ValueError("Actor metadata is not configured")
        directory = Path(self._metadata_dir)
        identity = {}
        for key, filename in (("atespace", "atespace"), ("name", "actor-name"), ("uid", "actor-uid")):
            value = (directory / filename).read_text(encoding="utf-8").strip()
            if not value or "/" in value or len(value.encode("utf-16-le")) > 512:
                raise ValueError(f"Invalid actor metadata field: {key}")
            identity[key] = value
        return identity

    def _actor_harness_id(self, identity: dict[str, str]) -> str:
        return f"{self._harness_prefix}:{identity['atespace']}/{identity['name']}"

    def _activate_actor(self) -> dict[str, Any]:
        identity = self._actor_identity()
        if identity["atespace"] == "ate-golden":
            return {"state": "golden", "identity": identity}
        if self.adapter.harness_id != self._actor_harness_id(identity):
            raise RuntimeError("Actor identity does not match the runtime harness")

        with self._activation_lock:
            if self._closed:
                raise HttpError(503, "Runtime is shutting down")
            activation = self._activation
            if activation is None:
                current = self.adapter.health()
                if self._activated and current.state == "ready":
                    return {**current.to_dict(), "identity": identity}
                if time.monotonic() < self._activation_retry_at:
                    raise HttpError(503, "Activation retry backoff")
                activation = self._activation = Future()
                leader = True
            else:
                leader = False

        if leader:
            try:
                if self._activated and current.state == "sleeping":
                    self.adapter.wake()
                    health = self.adapter.health()
                else:
                    health = self.adapter.open()
            except BaseException as error:
                with self._activation_lock:
                    self._activation_retry_at = time.monotonic() + 0.25
                    activation.set_exception(error)
                    self._activation = None
            else:
                with self._activation_lock:
                    self._activated = True
                    self._activation_retry_at = 0.0
                    activation.set_result(health)
                    self._activation = None
        return {**activation.result().to_dict(), "identity": identity}

    def _health(self) -> dict[str, Any]:
        if self._actor_mode and not self._activated:
            if self._static_harness_id is not None:
                return {"state": "dormant", "harnessId": self._static_harness_id}
            return {"state": "dormant"}
        return self.adapter.health().to_dict()

    def _require_activated(self) -> None:
        if self._actor_mode and not self._activated:
            raise HttpError(503, "Runtime is dormant")

    @property
    def base_url(self) -> str:
        if self.port is None:
            raise RuntimeError("server has not been started")
        return f"http://{self.host}:{self.port}"

    def start(self, *, blocking: bool = False) -> "RuntimeServer":
        with self._lifecycle_lock:
            if self._started:
                raise RuntimeError("server already started")
            self._started = True
            self._closed = False
        if self.open_on_start and not self._actor_mode:
            self.adapter.open()
        handler = _make_handler(self)
        try:
            httpd = ThreadingHTTPServer((self.host, self._requested_port), handler)
        except BaseException:
            try:
                self.adapter.close()
            except Exception:
                pass
            raise
        httpd.daemon_threads = True
        httpd.allow_reuse_address = True
        self._httpd = httpd
        self.port = httpd.server_address[1]
        if blocking:
            try:
                httpd.serve_forever(poll_interval=0.05)
            finally:
                self._shutdown()
        else:
            self._thread = threading.Thread(
                target=httpd.serve_forever,
                kwargs={"poll_interval": 0.05},
                name="vela-runtime-server",
                daemon=True,
            )
            self._thread.start()
        return self

    def stop(self) -> None:
        with self._lifecycle_lock:
            httpd = self._httpd
            thread = self._thread
            already_closed = self._closed
        if already_closed:
            return
        self._signal_streams()
        if httpd is not None:
            try:
                httpd.shutdown()
            except Exception:
                pass
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=5.0)
        self._shutdown()

    def _shutdown(self) -> None:
        with self._lifecycle_lock:
            if self._closed:
                return
            self._closed = True
            httpd = self._httpd
            thread = self._thread
        self._signal_streams()
        if httpd is not None:
            try:
                httpd.server_close()
            except Exception:
                pass
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=5.0)
        with self._activation_lock:
            activation = self._activation
        if activation is not None:
            wait([activation])
        try:
            self.adapter.close()
        except Exception:
            logger.exception("adapter close failed")

    def _signal_streams(self) -> None:
        with self._streams_lock:
            stops = list(self._active_stops)
        for stop in stops:
            stop.set()

    def _register_stream(self, stop: threading.Event) -> None:
        with self._streams_lock:
            self._active_stops.add(stop)

    def _unregister_stream(self, stop: threading.Event) -> None:
        with self._streams_lock:
            self._active_stops.discard(stop)

    def __enter__(self) -> "RuntimeServer":
        return self.start()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()


def _authorized(handler: BaseHTTPRequestHandler, token: str) -> bool:
    actual = handler.headers.get("Authorization")
    if actual is None:
        return False
    expected = f"Bearer {token}"
    return hmac.compare_digest(actual.encode("utf-8"), expected.encode("utf-8"))


def _send_json(handler: BaseHTTPRequestHandler, status: int, payload: Any) -> None:
    if getattr(handler, "_headers_sent", False):
        return
    body = json_dumps_compact(payload).encode("utf-8")
    if not getattr(handler, "_body_consumed", False):
        raw_length = handler.headers.get("Content-Length")
        if raw_length is not None and raw_length != "0":
            handler.close_connection = True
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    if handler.close_connection:
        handler.send_header("Connection", "close")
    handler.end_headers()
    handler._headers_sent = True  # type: ignore[attr-defined]
    try:
        handler.wfile.write(body)
        handler.wfile.flush()
    except (BrokenPipeError, ConnectionResetError):
        pass


def _send_artifact_content(handler: BaseHTTPRequestHandler, content: Any) -> None:
    """Stream private bytes with the measured v2 §7.2.3 metadata."""

    if getattr(handler, "_headers_sent", False):
        content.stream.close()
        return
    handler.send_response(200)
    handler.send_header("Content-Type", content.media_type)
    handler.send_header("Content-Length", str(content.size))
    handler.send_header("X-Content-Type-Options", "nosniff")
    handler.send_header("Digest", content.digest)
    handler.send_header("Repr-Digest", content.digest)
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    handler._headers_sent = True  # type: ignore[attr-defined]
    try:
        shutil.copyfileobj(content.stream, handler.wfile, length=64 * 1024)
        handler.wfile.flush()
    except (BrokenPipeError, ConnectionResetError, OSError):
        handler.close_connection = True
    finally:
        content.stream.close()


def _start_sse(handler: BaseHTTPRequestHandler) -> None:
    if getattr(handler, "_headers_sent", False):
        return
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("Connection", "close")
    handler.end_headers()
    handler._headers_sent = True  # type: ignore[attr-defined]
    handler.close_connection = True


def _write_sse(handler: BaseHTTPRequestHandler, snapshot: Any) -> bool:
    data = snapshot.to_dict() if hasattr(snapshot, "to_dict") else snapshot
    payload = f"event: progress\ndata: {json_dumps_compact(data)}\n\n".encode("utf-8")
    try:
        handler.wfile.write(payload)
        handler.wfile.flush()
        return True
    except (BrokenPipeError, ConnectionResetError, OSError):
        handler.close_connection = True
        return False


def _write_keepalive(handler: BaseHTTPRequestHandler) -> bool:
    try:
        handler.wfile.write(b": keepalive\n\n")
        handler.wfile.flush()
        return True
    except (BrokenPipeError, ConnectionResetError, OSError):
        handler.close_connection = True
        return False


def _serve_stream(handler: BaseHTTPRequestHandler, runtime: RuntimeServer, submission_id: int) -> None:
    adapter = runtime.adapter
    # Resolve before emitting any byte so unknown ids still answer JSON 404.
    record = adapter.status(submission_id)
    if record is None:
        raise AdapterNotFoundError("submission not found")

    stop = threading.Event()
    runtime._register_stream(stop)
    snapshots: "queue.Queue[tuple[str, Any]]" = queue.Queue()

    def emit(snapshot: Any) -> None:
        snapshots.put(("snapshot", snapshot))

    def worker() -> None:
        try:
            adapter.progress(submission_id, emit, stop)
        except BaseException as error:  # noqa: BLE001 - forwarded to the request thread
            snapshots.put(("error", error))
        finally:
            snapshots.put(("end", None))

    thread = threading.Thread(
        target=worker,
        name=f"vela-progress-{submission_id}",
        daemon=True,
    )
    thread.start()
    started = False
    try:
        while True:
            if stop.is_set() and snapshots.empty():
                break
            try:
                kind, payload = snapshots.get(timeout=runtime.heartbeat_interval)
            except queue.Empty:
                if stop.is_set():
                    break
                if not started:
                    _start_sse(handler)
                    started = True
                if not _write_keepalive(handler):
                    stop.set()
                    break
                continue
            if kind == "snapshot":
                if stop.is_set():
                    break
                if not started:
                    _start_sse(handler)
                    started = True
                if not _write_sse(handler, payload):
                    stop.set()
                    break
            elif kind == "error":
                if not started:
                    raise payload
                break
            else:  # end
                break
    finally:
        stop.set()
        runtime._unregister_stream(stop)
        thread.join(timeout=1.0)


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON key")
    return obj


def _serve_tool_audit(
    handler: BaseHTTPRequestHandler, journal: ToolAuditJournal,
    submission_id: int, action: str, query: dict[str, list[str]],
) -> None:
    if action == "tool-audit":
        after = query.get("after", ["0"])
        limit = query.get("limit", [str(DEFAULT_TOOL_PAGE_LIMIT)])
        try:
            if len(after) != 1 or len(limit) != 1:
                raise ValueError
            cursor = parse_audit_sequence(after[0])
            page_size = parse_audit_sequence(limit[0])
            if not MIN_TOOL_PAGE_LIMIT <= page_size <= MAX_TOOL_PAGE_LIMIT:
                raise ValueError
        except ValueError:
            raise HttpError(400, "Invalid tool audit query") from None
        _send_json(handler, 200, journal.read(submission_id, after=cursor, limit=page_size))
        return
    raw = _read_raw_body(handler, SUBMIT_BODY_MAX_BYTES, "64 KiB")
    try:
        body = json.loads(raw, object_pairs_hook=_unique_json_object)
        if not isinstance(body, dict) or body.keys() != {"journalId", "through"}:
            raise ValueError
        journal_id = body["journalId"]
        if not isinstance(journal_id, str) or not journal_id:
            raise ValueError
        through = parse_audit_sequence(body["through"])
    except (ValueError, RecursionError):
        raise HttpError(400, "Invalid tool audit acknowledgement") from None
    _send_json(handler, 200, {"ackedThrough": journal.ack(submission_id, journal_id, through)})


def _dispatch(handler: BaseHTTPRequestHandler, runtime: RuntimeServer) -> None:
    try:
        if handler.headers.get("Transfer-Encoding") is not None:
            # Chunked/unknown transfer codings are not supported by this envelope. Reject before
            # reading any body and close the connection so bytes cannot be parsed as a second
            # request on the same keep-alive socket.
            handler.close_connection = True
            raise HttpError(400, "Transfer-Encoding is not supported")
        parsed_url = urlsplit(handler.path)
        path = parsed_url.path
        query = parse_qs(parsed_url.query, keep_blank_values=True)
        method = handler.command

        if runtime._actor_mode and method == "GET" and path == "/readyz":
            _send_json(handler, 200, runtime._activate_actor())
            return

        if not _authorized(handler, runtime.token):
            raise HttpError(401, "Unauthorized")

        adapter = runtime.adapter
        journal = runtime._tool_audit_journal
        if method == "GET" and path == "/health":
            health = runtime._health()
            if runtime._actor_mode and _query_first(query, "controlPlane") == "1":
                health["identity"] = runtime._actor_identity()
            _send_json(handler, 200 if health["state"] == "ready" else 503, health)
            return
        if method == "GET" and path == "/readyz":
            adapter.ready()
            current = adapter.health()
            _send_json(handler, 200 if current.state == "ready" else 503, current.to_dict())
            return
        if method == "GET" and path == "/capabilities":
            capabilities = adapter.capabilities()
            result = capabilities.to_dict() if hasattr(capabilities, "to_dict") else capabilities
            features = result.get("features") if isinstance(result, dict) else None
            if (isinstance(features, dict) and features.get("toolAuditJournal") is True
                    and not isinstance(journal, ToolAuditJournal)):
                result = {**result, "features": {**features, "toolAuditJournal": False}}
            _send_json(handler, 200, result)
            return
        artifact_content_route = _ARTIFACT_CONTENT_PATH.fullmatch(path)
        if method == "GET" and artifact_content_route is not None:
            runtime._require_activated()
            if adapter.capabilities().features.get("artifacts") is not True:
                # An undeclared adapter does not expose the §7.2.3 route.
                raise AdapterNotFoundError("artifact not found")
            if not adapter.supports_artifact_content():
                raise AdapterUnsupportedError("not supported")
            submission_id = int(artifact_content_route.group(1))
            if submission_id > _MAX_SAFE_INTEGER:
                raise HttpError(400, "Invalid submission ID")
            content = adapter.artifact_content(
                submission_id,
                artifact_content_route.group(2),
            )
            if content is None:
                raise AdapterNotFoundError("artifact not found")
            _send_artifact_content(handler, content)
            return
        if method == "POST" and path == "/submissions":
            runtime._require_activated()
            raw = _read_raw_body(handler, SUBMIT_BODY_MAX_BYTES, "64 KiB")
            try:
                parsed = json_loads_strict(raw)
            except (ValueError, TypeError):
                raise HttpError(400, "Invalid JSON") from None
            request = parse_submit_request(
                parsed, defer_config_validation=getattr(adapter, "defer_config_validation", False),
                defer_tool_call_policy_validation=getattr(adapter, "defer_tool_call_policy_validation", False),
            )
            if request.model is not Ellipsis and not getattr(adapter, "defer_model_validation", False):
                # §7.6: shape first, then capability. Adapters that handle §7.6 after
                # requestId deduplication opt into defer_model_validation.
                request.model = request.validated_model()
                if adapter.capabilities().features.get("modelSelection") is not True:
                    raise HttpError(400, MODEL_SELECTION_ERROR_UNAVAILABLE)
            admission = adapter.submit(request)
            _send_json(handler, 202, admission.to_dict())
            return
        if method == "POST" and path == "/prepare-sleep":
            _discard_body(handler)
            if runtime._actor_mode and not runtime._activated:
                _send_json(handler, 200, runtime._health())
                return
            adapter.prepare_sleep()
            _send_json(handler, 200, adapter.health().to_dict())
            return
        if method == "POST" and path == "/wake":
            _discard_body(handler)
            if runtime._actor_mode:
                _send_json(handler, 200, runtime._activate_actor())
            else:
                adapter.wake()
                _send_json(handler, 200, adapter.health().to_dict())
            return

        submission_route = _parse_submission_path(path)
        if submission_route is not None:
            submission_id, action = submission_route
            if (method, action) in (("GET", "tool-audit"), ("POST", "tool-audit/ack")):
                if not isinstance(journal, ToolAuditJournal):
                    raise HttpError(404, "Not found")
                runtime._require_activated()
                _serve_tool_audit(handler, journal, submission_id, action, query)
                return
            if method == "GET" and action is None:
                runtime._require_activated()
                record = adapter.status(submission_id)
                if record is None:
                    raise AdapterNotFoundError("submission not found")
                result = record.to_dict() if hasattr(record, "to_dict") else dict(record)
                if isinstance(result, dict):
                    features = adapter.capabilities().features
                    if features.get("artifacts") is not True:
                        result.pop("artifacts", None)
                    if features.get("modelSelection") is not True:
                        result.pop("model", None)
                _send_json(handler, 200, result)
                return
            if method == "GET" and action == "stream":
                runtime._require_activated()
                _serve_stream(handler, runtime, submission_id)
                return
            if method == "GET" and action == "tools":
                runtime._require_activated()
                raw_limit = _query_first(query, "limit")
                if raw_limit is None:
                    limit = DEFAULT_TOOL_PAGE_LIMIT
                else:
                    try:
                        limit = int(raw_limit)
                    except (ValueError, TypeError):
                        limit = -1
                    if (
                        limit < MIN_TOOL_PAGE_LIMIT
                        or limit > MAX_TOOL_PAGE_LIMIT
                    ):
                        raise HttpError(
                            400,
                            f"limit must be an integer between {MIN_TOOL_PAGE_LIMIT} and {MAX_TOOL_PAGE_LIMIT}",
                        )
                cursor = _query_first(query, "cursor")
                if cursor is not None and decode_tool_cursor(cursor) is None:
                    raise HttpError(400, "invalid cursor")
                page = adapter.tool_calls(submission_id, limit, cursor)
                result = page.to_dict() if hasattr(page, "to_dict") else page
                if not isinstance(result, dict) or "tools" not in result or "nextCursor" not in result:
                    if isinstance(page, ToolCallPage):
                        result = page.to_dict()
                _send_json(handler, 200, result)
                return
            if method == "POST" and action == "cancel":
                runtime._require_activated()
                raw = _read_raw_body(handler, SUBMIT_BODY_MAX_BYTES, "64 KiB")
                cancel_request = parse_cancel_request(raw)
                features = adapter.capabilities().features
                if not adapter.supports_cancel() or not features.get("cancel"):
                    raise AdapterUnsupportedError("not supported")
                cancelled = adapter.cancel(submission_id, cancel_request)
                state = cancelled.state
                status = 200 if state == "settled" else 202
                _send_json(
                    handler,
                    status,
                    {"submissionId": submission_id, "cancel": {"state": state}},
                )
                return
            if method == "POST" and action == "input":
                runtime._require_activated()
                if not adapter.supports_input():
                    raise AdapterUnsupportedError("not supported")
                raw = _read_raw_body(handler, INPUT_BODY_MAX_BYTES, "320 KiB")
                try:
                    parsed = json_loads_strict(raw)
                except (ValueError, TypeError):
                    raise HttpError(400, "Invalid JSON") from None
                input_request = parse_input_request(
                    parsed,
                    allow_budget_settlement=os.environ.get("VELA_TEST_RUN_BUDGET") == "1",
                )
                # Python SDK envelope-only policy: untargeted message injection
                # requires the advertised inputInjection capability. (The TypeScript
                # envelope does not pre-check this; TS adapters handle message support
                # themselves, e.g. openai-agents returns 400.) A targeted message always
                # reaches the adapter so target lookup/kind validation can answer 404/400.
                if (
                    input_request.kind == "message"
                    and input_request.target is None
                    and not adapter.capabilities().features.get("inputInjection")
                ):
                    raise AdapterUnsupportedError("not supported")
                accepted = adapter.input(submission_id, input_request)
                input_id = accepted.inputId
                if not isinstance(input_id, str) or input_id == "":
                    raise HttpError(503, "Invalid inputId from adapter")
                created = accepted.createdSubmissionId
                if created is not None and (
                    not isinstance(created, int)
                    or isinstance(created, bool)
                    or created <= 0
                ):
                    raise HttpError(503, "Invalid createdSubmissionId from adapter")
                result: dict[str, Any] = {
                    "submissionId": submission_id,
                    "inputId": input_id,
                    "accepted": True,
                }
                if created is not None and created != submission_id:
                    result["createdSubmissionId"] = created
                _send_json(handler, 202, result)
                return

        raise HttpError(404, "Not found")
    except BaseException as error:  # noqa: BLE001 - mapped to JSON error envelope
        mapped = map_adapter_error(error)
        if not mapped.known:
            # Log only the error class: adapter messages may contain sensitive values.
            logger.error("request-failed: %s", type(error).__name__)
        if getattr(handler, "_headers_sent", False):
            handler.close_connection = True
            return
        try:
            body = error.body if isinstance(error, ToolAuditConflict) else {"error": mapped.message}
            _send_json(handler, mapped.status, body)
        except (BrokenPipeError, ConnectionResetError):
            pass


def _make_handler(runtime: RuntimeServer) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "vela-runtime-sdk"
        sys_version = ""
        timeout = 30

        def log_message(self, fmt: str, *args: Any) -> None:
            logger.debug("%s - %s", self.address_string(), fmt % args)

        def _handle(self) -> None:
            self._headers_sent = False
            self._body_consumed = False
            _dispatch(self, runtime)

        def do_GET(self) -> None:  # noqa: N802
            self._handle()

        def do_POST(self) -> None:  # noqa: N802
            self._handle()

        def do_PUT(self) -> None:  # noqa: N802
            self._handle()

        def do_DELETE(self) -> None:  # noqa: N802
            self._handle()

        def do_PATCH(self) -> None:  # noqa: N802
            self._handle()

        def do_HEAD(self) -> None:  # noqa: N802
            self._handle()

        def do_OPTIONS(self) -> None:  # noqa: N802
            self._handle()

    return Handler
