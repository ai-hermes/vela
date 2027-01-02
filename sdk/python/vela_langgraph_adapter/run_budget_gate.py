"""Durable budget hooks for a LangGraph agent node and its resume handler."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
from threading import Lock
from time import time_ns
from typing import Any, Literal, Protocol, TypedDict, TypeVar, cast

from vela_runtime_sdk.errors import HttpError
from vela_runtime_sdk.pricing import (
    PricingRef,
    PricingTable,
    lookup_price,
    validate_pricing_ref,
)
from vela_runtime_sdk.protocol import PendingInput, RunUsage
from vela_runtime_sdk.run_budget import RunBudget

logger = logging.getLogger(__name__)

TerminalReason = Literal["budget_exhausted", "pricing_unavailable"]
GateStatus = Literal["budget_exhausted", "pricing_unavailable", "budget_pending", "wait_for_settlement"]


class GateSnapshot(TypedDict, total=False):
    pricing: PricingRef
    budget: dict[str, Any]
    terminalReason: TerminalReason | None
    pendingCreatedAt: int | None
    exhaustionGeneration: int | None


@dataclass(frozen=True)
class PreparedModelCall:
    """Bounds for the final provider request, including system/history and tool schemas.

    Supply None for framing or the cap field when the route lacks a verified bound.
    A verified cap covers all billable output, including reasoning tokens.
    """

    call_id: str
    provider: str
    model: str
    input_items: tuple[str, ...]
    framing_tokens: int | None
    provider_output_limit: int
    output_parameter: Literal["max_tokens", "max_completion_tokens", "max_output_tokens"] | None


class ModelCallBlocked(Exception):
    def __init__(self, status: GateStatus) -> None:
        super().__init__(status)
        self.status = status


class _ModelResponse(Protocol):
    @property
    def usage_metadata(self) -> Mapping[str, Any] | None: ...

    @property
    def response_metadata(self) -> Mapping[str, Any]: ...


_Response = TypeVar("_Response", bound=_ModelResponse)


def _usage(response: _ModelResponse, model: str) -> RunUsage | None:
    metadata = response.usage_metadata
    if metadata is None:
        return None
    input_details = metadata.get("input_token_details", {})
    output_details = metadata.get("output_token_details", {})
    if not isinstance(input_details, Mapping) or not isinstance(output_details, Mapping):
        return None
    inputs, outputs = metadata.get("input_tokens"), metadata.get("output_tokens")
    cached, reasoning = input_details.get("cache_read", 0), output_details.get("reasoning", 0)
    if type(inputs) is not int or type(outputs) is not int or type(cached) is not int or type(reasoning) is not int:
        return None
    return RunUsage(model, inputs, outputs, cachedInputTokens=cached, reasoningTokens=reasoning)


class RunBudgetGate:
    """Use one gate per submission with a synchronous, atomic persistence callback.

    The adapter owns graph checkpoints and provider retry policy. One attempt
    may be in flight per gate. Every attempt needs a fresh ID, and the graph
    replays any saved model response separately from the budget snapshot.
    """

    def __init__(self, snapshot: GateSnapshot, persist: Callable[[GateSnapshot], None]) -> None:
        self._snapshot = deepcopy(snapshot)
        self._persist = persist
        self._lock = Lock()

    @classmethod
    def admit(
        cls, admission: Mapping[str, Any], pricing_snapshot: tuple[PricingRef, bytes] | None,
        persist: Callable[[GateSnapshot], None],
    ) -> RunBudgetGate:
        """Bind the pricing snapshot already validated and pinned by adapter admission."""
        ref = admission.get("pricing")
        if not validate_pricing_ref(ref) or pricing_snapshot is None:
            raise HttpError(400, "budget pricing snapshot unavailable")
        saved_ref, data = pricing_snapshot
        ref = {"version": ref["version"], "digest": ref["digest"]}
        if saved_ref != ref or ref["digest"] != f"sha256:{sha256(data).hexdigest()}":
            raise HttpError(400, "budget pricing snapshot unavailable")
        table = cast(PricingTable, json.loads(data))
        limits = {key: admission[key] for key in ("maxTokens", "maxCostNanoUsd") if key in admission}
        budget = RunBudget(
            limits, table, ceiling=admission.get("ceiling"),
            min_output_tokens=admission.get("minOutputTokens", 1),
            on_exhausted=admission.get("onExhausted", "fail"),
            max_parallel=admission.get("maxParallel", 0),
        )
        snapshot: GateSnapshot = {
            "pricing": ref, "budget": budget.to_dict(),
            "terminalReason": None, "pendingCreatedAt": None,
            "exhaustionGeneration": None,
        }
        gate = cls(snapshot, persist)
        persist(snapshot)
        return gate

    @classmethod
    def restore(cls, snapshot: GateSnapshot, persist: Callable[[GateSnapshot], None]) -> RunBudgetGate:
        """Recover after the last worker stopped, charging unresolved attempts once."""
        gate = cls(snapshot, persist)
        open_calls = [call_id for call_id, record in snapshot["budget"]["models"].items() if record is not None]
        if open_calls:
            budget = RunBudget.from_dict(snapshot["budget"])
            for call_id in open_calls:
                budget.settle_model(call_id, None)
            gate._commit(budget.to_dict())
        return gate

    def invoke(self, call: PreparedModelCall, send: Callable[..., _Response]) -> _Response:
        """Call a single-attempt sender, e.g. lambda **cap: bound_llm.invoke(messages, **cap)."""
        with self._lock:
            snapshot = self._snapshot
            if snapshot["terminalReason"] is not None:
                raise ModelCallBlocked(snapshot["terminalReason"])
            state = snapshot["budget"]
            budget = RunBudget.from_dict(state)
            if call.call_id in state["models"]:
                raise ValueError("model call ID already used")
            if any(record is not None for record in state["models"].values()):
                raise ModelCallBlocked("wait_for_settlement")
            missing_price = lookup_price(state["pricing"], call.provider, call.model) is None
            if missing_price and "maxTokens" not in state["limits"] and state["pending"] is None:
                self._commit(state, reason="pricing_unavailable")
                raise ModelCallBlocked("pricing_unavailable")
            decision = budget.reserve_model(
                call.call_id, call.provider, call.model, input_items=call.input_items,
                framing_tokens=call.framing_tokens, provider_output_limit=call.provider_output_limit,
                enforces_output_cap=call.output_parameter in (
                    "max_tokens", "max_completion_tokens", "max_output_tokens",
                ),
            )
            if decision.status == "budget_exhausted":
                self._commit(budget.to_dict(), reason="budget_exhausted")
                self._record_exhaustion(budget.to_dict())
            elif decision.status == "ready" or (decision.pending is not None and state["pending"] is None):
                self._commit(budget.to_dict())
                if decision.pending is not None and state["pending"] is None:
                    self._record_exhaustion(budget.to_dict())
            if decision.status != "ready":
                raise ModelCallBlocked(decision.status)

        assert decision.max_output_tokens is not None and call.output_parameter is not None
        if missing_price:
            logger.warning("%s", json.dumps({
                "event": "run_budget_pricing_unavailable", "provider": call.provider,
                "model": call.model, "route": f"{call.provider}/{call.model}",
            }))
        try:
            response = send(**{call.output_parameter: decision.max_output_tokens})
        except Exception:
            self._settle(call.call_id, None)
            raise
        metadata = response.response_metadata
        incomplete = metadata.get("incomplete_details")
        length = metadata.get("finish_reason") == "length" or (
            isinstance(incomplete, Mapping) and incomplete.get("reason") == "max_output_tokens"
        )
        if self._settle(call.call_id, _usage(response, call.model), length=length):
            raise ModelCallBlocked("budget_exhausted")
        return response

    def _settle(self, call_id: str, usage: RunUsage | None, *, length: bool = False) -> bool:
        with self._lock:
            budget = RunBudget.from_dict(self._snapshot["budget"])
            try:
                budget.settle_model(call_id, usage, length=length)
            except ValueError:
                budget.settle_model(call_id, None, length=length)
            state = budget.to_dict()
            exhausted = bool(state["exhausted"] or call_id in state["overruns"])
            self._commit(state, reason="budget_exhausted" if exhausted else None)
            if exhausted:
                self._record_exhaustion(state)
            return exhausted

    def resolve(
        self, pending_id: str, decision: Literal["approve", "reject", "error"], *,
        persist_and_resume: Callable[[GateSnapshot, str | None], None],
        arguments: Mapping[str, int] | None = None, error_code: str | None = None,
    ) -> None:
        """Commit the decision together with its receipt and graph resume state.

        The callback receives any synthetic error message to append before the next preflight.
        """
        with self._lock:
            budget = RunBudget.from_dict(self._snapshot["budget"])
            message = budget.resolve_budget(pending_id, decision, arguments=arguments, error_code=error_code)
            snapshot = self._updated_snapshot(budget.to_dict())
            persist_and_resume(deepcopy(snapshot), message)
            self._snapshot = snapshot

    @property
    def cost_coverage_incomplete(self) -> bool:
        return self._snapshot["budget"]["cost_coverage_incomplete"] is True

    def reserve_child(self, pending_id: str) -> dict[str, int] | Literal["budget_exceeded"]:
        with self._lock:
            budget = RunBudget.from_dict(self._snapshot["budget"])
            result = budget.reserve_child(pending_id)
            if result != "budget_exceeded":
                self._commit(budget.to_dict())
            return result

    def settle_child(self, pending_id: str, settlement: Mapping[str, int] | None) -> None:
        with self._lock:
            budget = RunBudget.from_dict(self._snapshot["budget"])
            budget.settle_child(pending_id, settlement)
            self._commit(budget.to_dict())

    @property
    def budget_charge(self) -> dict[str, Any]:
        state = self._snapshot["budget"]
        out = dict(RunBudget.from_dict(state).own_charges)
        if state.get("cost_coverage_incomplete") is True:
            out["costCoverageIncomplete"] = True
        return out

    def _record_exhaustion(self, state: dict[str, Any]) -> None:
        generation = state.get("generation")
        if not isinstance(generation, int):
            return
        if self._snapshot.get("exhaustionGeneration") == generation:
            return
        snapshot = dict(self._snapshot)
        snapshot["exhaustionGeneration"] = generation
        self._snapshot = snapshot  # type: ignore[assignment]
        self._persist(deepcopy(self._snapshot))
        logger.warning("%s", json.dumps({"event": "vela_run_budget_exhausted_total", "value": 1}))

    def projection(self, *, tools_running: bool = False) -> dict[str, Any]:
        """Budget fields for GET/progress snapshots. The caller supplies the run envelope."""
        snapshot = self._snapshot
        state = snapshot["budget"]
        if snapshot["terminalReason"] is not None:
            return {
                "status": "unanswered", "reason": snapshot["terminalReason"], "answer": None,
                "budgetCharge": RunBudget.from_dict(state).own_charges,
            }
        pending = state["pending"]
        created_at = snapshot["pendingCreatedAt"]
        if pending is None or created_at is None:
            return {}
        entry = PendingInput(
            id=pending["id"], kind="budget", callId=None, name="budget",
            arguments={key: dict(pending[key]) for key in ("current", "ceiling", "minimum")},
            createdAt=created_at,
        )
        return {"state": "running" if tools_running else "interrupted", "pendingInputs": [entry.to_dict()]}

    def _updated_snapshot(self, state: dict[str, Any], reason: TerminalReason | None = None) -> GateSnapshot:
        created_at = self._snapshot["pendingCreatedAt"]
        if state["pending"] is None:
            created_at = None
        elif created_at is None:
            created_at = time_ns() // 1_000_000
        return {
            **self._snapshot, "budget": state, "pendingCreatedAt": created_at,
            "terminalReason": reason or self._snapshot["terminalReason"],
        }

    def _commit(self, state: dict[str, Any], *, reason: TerminalReason | None = None) -> None:
        snapshot = self._updated_snapshot(state, reason)
        self._persist(deepcopy(snapshot))
        self._snapshot = snapshot
