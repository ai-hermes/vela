"""Status-carrying errors and the envelope's error mapping."""

from __future__ import annotations

from dataclasses import dataclass


class VelaRuntimeError(Exception):
    """Base class for errors an adapter may raise across the seam."""

    status = 503

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        if status is not None:
            self.status = status


class HttpError(VelaRuntimeError):
    """A neutral, status-carrying error rendered by the envelope as ``{"error": message}``."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(message, status)


class AdapterBusyError(VelaRuntimeError):
    """``prepare-sleep`` refused because work remains (HTTP 409)."""

    status = 409

    def __init__(self, message: str = "Work remains") -> None:
        super().__init__(message)


class AdapterNotFoundError(VelaRuntimeError):
    """A submission (or pending input) the adapter does not know (HTTP 404)."""

    status = 404

    def __init__(self, message: str = "submission not found") -> None:
        super().__init__(message)


class AdapterUnsupportedError(VelaRuntimeError):
    """An operation this adapter cannot serve (HTTP 501)."""

    status = 501

    def __init__(self, message: str = "not supported") -> None:
        super().__init__(message)


FALLBACK_ERROR_MESSAGE = "Runtime unavailable; retry safely with the same requestId"
_ALLOWED_STATUSES = {400, 401, 403, 404, 409, 413, 501}


@dataclass(frozen=True)
class MappedError:
    status: int
    message: str
    known: bool


def map_adapter_error(error: BaseException) -> MappedError:
    """Map an exception to the envelope's JSON error response.

    Known adapter/HTTP errors keep their status and message. Anything else becomes a
    generic 503 so internal details are never leaked on the wire. Callers log only
    the error type/message (never request bodies, headers or tokens).
    """

    if isinstance(error, HttpError):
        status = error.status if error.status in _ALLOWED_STATUSES else 503
        if status == 503:
            return MappedError(503, FALLBACK_ERROR_MESSAGE, False)
        return MappedError(status, str(error) or FALLBACK_ERROR_MESSAGE, True)
    if isinstance(error, AdapterBusyError):
        return MappedError(409, str(error) or "Work remains", True)
    if isinstance(error, AdapterNotFoundError):
        return MappedError(404, str(error) or "submission not found", True)
    if isinstance(error, AdapterUnsupportedError):
        return MappedError(501, str(error) or "not supported", True)
    # Tolerant mapping for errors raised across a framework boundary with a numeric
    # status or a recognised name (mirrors runtime/src/harness/adapter.ts).
    status = getattr(error, "status", None)
    if isinstance(status, int) and status in _ALLOWED_STATUSES:
        message = str(error) or FALLBACK_ERROR_MESSAGE
        return MappedError(status, message, True)
    name = type(error).__name__
    by_name = {
        "AdapterBusyError": 409,
        "BusyError": 409,
        "AdapterNotFoundError": 404,
        "NotFoundError": 404,
        "AdapterUnsupportedError": 501,
        "UnsupportedError": 501,
        "HttpError": 400,
        "BadRequestError": 400,
    }
    if name in by_name:
        message = str(error) or FALLBACK_ERROR_MESSAGE
        return MappedError(by_name[name], message, True)
    return MappedError(503, FALLBACK_ERROR_MESSAGE, False)
