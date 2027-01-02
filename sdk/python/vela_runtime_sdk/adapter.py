"""The pluggable ``HarnessAdapter`` seam between the envelope and a harness.

The HTTP envelope (:mod:`vela_runtime_sdk.envelope`) owns authentication, routing,
request validation, JSON/SSE encoding and error mapping. An adapter owns the harness
behind those routes: lifecycle, admission, status, progress, retained tool history,
cancel, input/pending and sleep/wake.

All values crossing the seam are the neutral protocol dataclasses from
:mod:`vela_runtime_sdk.protocol`; no framework type (LangGraph, OpenAI Agents, ...)
belongs here. Durable pending/interrupt/checkpoint state is persisted through
:class:`vela_runtime_sdk.store.StateStore` (``load_checkpoint``/``save_checkpoint``/
``update_checkpoint``), which is the seam a framework checkpointer plugs into.
"""

from __future__ import annotations

import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, BinaryIO, Callable

from .errors import AdapterUnsupportedError
from .protocol import (
    CancelRequest,
    CancelResult,
    Capabilities,
    InputRequest,
    InputResult,
    ProgressSnapshot,
    SubmitRequest,
    SubmissionRecord,
    ToolCallPage,
)


@dataclass
class AdapterHealth:
    """Neutral harness health; ``epoch`` is the storage fencing generation when present."""

    state: str
    harnessId: str
    epoch: int | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"state": self.state, "harnessId": self.harnessId}
        if self.epoch is not None:
            out["epoch"] = self.epoch
        return out


@dataclass
class SubmissionAdmission:
    """Result of durable admission (``POST /submissions`` -> 202)."""

    submissionId: int
    requestId: str
    created: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "submissionId": self.submissionId,
            "requestId": self.requestId,
            "created": self.created,
        }


@dataclass
class ArtifactContent:
    """Private bytes opened by an adapter for the v2 §7.2.3 content route."""

    media_type: str
    size: int
    digest: str
    stream: BinaryIO


class HarnessAdapter(ABC):
    """One harness implementation behind the HTTP envelope."""

    # Opt in when submit calls request.validated_config() after deduplication.
    defer_config_validation = False
    # Opt in when submit checks the policy after deduplication.
    defer_tool_call_policy_validation = False
    # Opt in when submit validates §7.6 `model` after deduplication. Adapters that do not
    # opt in are rejected by the envelope when they do not declare modelSelection.
    defer_model_validation = False

    @property
    @abstractmethod
    def harness_id(self) -> str:
        """Stable identity of this harness; never changes across a process restart."""

    @abstractmethod
    def capabilities(self) -> Capabilities:
        """Static harness capabilities. Must not open the harness or perform I/O."""

    @abstractmethod
    def open(self) -> AdapterHealth:
        """Acquire the harness and return its initial health."""

    @abstractmethod
    def close(self) -> None:
        """Release the harness. Must not throw for already-closed state.

        Durable adapters must not finalize pending/interrupted submissions on close;
        a later ``open()`` restores non-terminal state from the store.
        """

    @abstractmethod
    def health(self) -> AdapterHealth:
        """Current health (synchronous, side-effect free)."""

    @abstractmethod
    def ready(self) -> None:
        """``/readyz`` semantics: validate and make the harness ready."""

    @abstractmethod
    def submit(self, request: SubmitRequest) -> SubmissionAdmission:
        """Durably admit one request; must not wait for the model run to finish.

        The same ``requestId`` always returns the existing submission
        (``created=False``) regardless of prompt/aggregate/config (v2 §7.3 / decision J;
        the first admission's config wins and is never compared or overridden).
        Adapters implementing §7.5 validate the raw identity with
        ``validate_submission_identity`` only for a new admission and persist
        the first identity with the request. Other adapters can ignore the fields.
        """

    @abstractmethod
    def status(self, submission_id: int) -> SubmissionRecord | None:
        """Durable status of a submission, or ``None`` when it is unknown."""

    @abstractmethod
    def progress(
        self,
        submission_id: int,
        emit: Callable[[ProgressSnapshot], None],
        stop: threading.Event,
    ) -> None:
        """Emit full progress snapshots until terminal or ``stop`` is set.

        The adapter must resolve the submission first and raise
        :class:`vela_runtime_sdk.errors.AdapterNotFoundError` for an unknown id
        before emitting any frame, so the envelope can still answer JSON 404.
        """

    @abstractmethod
    def tool_calls(
        self,
        submission_id: int,
        limit: int,
        cursor: str | None = None,
    ) -> ToolCallPage:
        """Retained tool history for one submission (unknown -> AdapterNotFoundError)."""

    @abstractmethod
    def prepare_sleep(self) -> None:
        """``POST /prepare-sleep``: raise AdapterBusyError (409) while work is running."""

    @abstractmethod
    def wake(self) -> None:
        """``POST /wake``: wake/resume. Raise AdapterUnsupportedError when unsupported."""

    # v2 optional methods. An adapter that does not override one answers 501 from
    # the envelope and must not advertise the matching capability.

    def supports_cancel(self) -> bool:
        return type(self).cancel is not HarnessAdapter.cancel

    def cancel(
        self,
        submission_id: int,
        options: CancelRequest | None = None,
    ) -> CancelResult:
        """Cooperative, idempotent cancel (v2 §3). Unknown -> AdapterNotFoundError."""

        raise AdapterUnsupportedError("not supported")

    def supports_input(self) -> bool:
        return type(self).input is not HarnessAdapter.input

    def input(self, submission_id: int, request: InputRequest) -> InputResult:
        """Resolve a pending input or inject a message (v2 §4.2/§6).

        ``kind:"message"`` must be rejected when capabilities do not advertise
        ``inputInjection``.
        """

        raise AdapterUnsupportedError("not supported")

    def supports_artifact_content(self) -> bool:
        return type(self).artifact_content is not HarnessAdapter.artifact_content

    def artifact_content(
        self,
        submission_id: int,
        artifact_id: str,
    ) -> ArtifactContent | None:
        """Open one artifact published by the requested submission.

        The adapter must validate the submission-scoped metadata and close the
        stream if it cannot return an :class:`ArtifactContent`.
        """

        raise AdapterUnsupportedError("not supported")

    def cleanup_artifacts(self, submission_id: int) -> None:
        """Idempotently delete locally published bytes while retaining artifact metadata."""

        raise AdapterUnsupportedError("not supported")
