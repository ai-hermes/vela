"""Local accounting for one run with a validated, pinned pricing table."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import asdict, dataclass, field, fields
from threading import Lock
from typing import Any, Iterable, Literal, Mapping, TypedDict

from .pricing import PricingTable, lookup_price
from .protocol import RunUsage

_TOKENS, _COST = "maxTokens", "maxCostNanoUsd"
_CHARGE_FIELDS = {_TOKENS: "chargedTokens", _COST: "chargedCostNanoUsd"}
_INPUT, _CACHE, _OUTPUT = (
    "inputNanoUsdPerMillion", "cachedInputNanoUsdPerMillion", "outputNanoUsdPerMillion",
)
_MILLION = 1_000_000
_MAX_SAFE_INTEGER = (1 << 53) - 1
_EXHAUSTED = "budget_exhausted"
_EXCEEDED = "budget_exceeded"


def _nonnegative(value: object) -> bool:
    return type(value) is int and value >= 0


def _positive_safe(value: object) -> bool:
    return type(value) is int and 0 < value <= _MAX_SAFE_INTEGER


def _cost(numerator: int) -> int:
    return (numerator + _MILLION - 1) // _MILLION


class BudgetPending(TypedDict):
    id: str
    current: dict[str, int]
    ceiling: dict[str, int]
    minimum: dict[str, int]


@dataclass(frozen=True)
class ModelDecision:
    status: Literal["ready", "budget_pending", "wait_for_settlement", "budget_exhausted"]
    max_output_tokens: int | None = None
    pending: BudgetPending | None = None


class _ModelReservation(TypedDict):
    provider: str
    model: str
    input_bound: int
    output_cap: int
    clipped: bool
    amounts: dict[str, int]


@dataclass
class _State:
    limits: dict[str, int]
    ceiling: dict[str, int]
    pricing: PricingTable
    min_output_tokens: int
    on_exhausted: Literal["fail", "pending"]
    max_parallel: int
    own: dict[str, int] = field(default_factory=lambda: {_TOKENS: 0})
    subtree: dict[str, int] = field(default_factory=dict)
    models: dict[str, _ModelReservation | None] = field(default_factory=dict)
    children: dict[str, dict[str, int] | None] = field(default_factory=dict)
    generation: int = 0
    last_pending_generation: int = -1
    pending: BudgetPending | None = None
    exhausted: bool = False
    cost_coverage_incomplete: bool = False
    overruns: dict[str, dict[str, Any]] = field(default_factory=dict)


class RunBudget:
    """Account atomically in memory. Persist to_dict() with the run before dispatch.

    Adapters serialize state transitions with their durable writes and commit budget
    decisions alongside pending records and receipts. Call reserve_child in tool
    record order, and give every provider attempt a fresh call ID.
    """

    def __init__(
        self, limits: Mapping[str, int], pricing: PricingTable, *,
        ceiling: Mapping[str, int] | None = None, min_output_tokens: int = 1,
        on_exhausted: Literal["fail", "pending"] = "fail", max_parallel: int = 0,
    ) -> None:
        ceiling = limits if ceiling is None else ceiling
        if (not limits or limits.keys() - _CHARGE_FIELDS.keys()
                or ceiling.keys() != limits.keys()
                or not all(_positive_safe(value) for value in (*limits.values(), *ceiling.values()))
                or any(value > ceiling[key] for key, value in limits.items())):
            raise ValueError("invalid budget limits or ceiling")
        if (not _positive_safe(min_output_tokens) or on_exhausted not in ("fail", "pending")
                or not _nonnegative(max_parallel)):
            raise ValueError("invalid budget configuration")
        self._state = _State(
            dict(limits), dict(ceiling), deepcopy(pricing), min_output_tokens, on_exhausted, max_parallel,
        )
        self._lock = Lock()

    def to_dict(self) -> dict[str, Any]:
        with self._lock:
            return asdict(self._state)

    @classmethod
    def from_dict(cls, snapshot: dict[str, Any]) -> RunBudget:
        """Restore a trusted snapshot previously produced by to_dict()."""
        if snapshot.keys() != {item.name for item in fields(_State)}:
            raise ValueError("invalid budget snapshot fields")
        budget = cls.__new__(cls)
        budget._state = _State(**deepcopy(snapshot))
        budget._lock = Lock()
        return budget

    @property
    def known_charges(self) -> dict[str, int]:
        """Known and conservatively charged amounts across the run and its subtrees."""
        with self._lock:
            keys = self._state.own.keys() | self._state.subtree.keys()
            return {_CHARGE_FIELDS[key]: self._charged(key) for key in keys}

    @property
    def own_charges(self) -> dict[str, int]:
        """This run's model charges for reporting to the control plane."""
        with self._lock:
            return {_CHARGE_FIELDS[key]: amount for key, amount in self._state.own.items()}

    @property
    def cost_coverage_incomplete(self) -> bool:
        with self._lock:
            return self._state.cost_coverage_incomplete

    def _charged(self, key: str) -> int:
        return self._state.own.get(key, 0) + self._state.subtree.get(key, 0)

    def _remaining(self, key: str) -> int:
        state = self._state
        return (state.limits[key] - self._charged(key)
                - sum(item["amounts"].get(key, 0) for item in state.models.values() if item is not None)
                - sum(item.get(key, 0) for item in state.children.values() if item is not None))

    def _exhaust(self) -> ModelDecision:
        self._state.exhausted = True
        return ModelDecision(_EXHAUSTED)

    def _insufficient(self, required: dict[str, int], remaining: dict[str, int]) -> ModelDecision:
        state = self._state
        settled_minimum = {key: self._charged(key) + amount for key, amount in required.items()}
        if all(amount <= state.limits[key] for key, amount in settled_minimum.items()):
            return ModelDecision("wait_for_settlement")
        if state.on_exhausted == "pending" and state.last_pending_generation != state.generation:
            if any(amount > state.ceiling[key] for key, amount in settled_minimum.items()):
                return self._exhaust()
            minimum = dict(state.limits)
            for key, amount in required.items():
                minimum[key] = max(minimum[key], state.limits[key] - remaining[key] + amount)
            if any(amount > state.ceiling[key] for key, amount in minimum.items()):
                return ModelDecision("wait_for_settlement")
            state.last_pending_generation = state.generation
            state.pending = {
                "id": f"budget-{state.generation}", "current": dict(state.limits),
                "ceiling": dict(state.ceiling), "minimum": minimum,
            }
            return ModelDecision("budget_pending", pending=deepcopy(state.pending))
        return self._exhaust()

    def reserve_model(
        self, call_id: str, provider: str, model: str, *, input_items: Iterable[str],
        framing_tokens: int | None, provider_output_limit: int, enforces_output_cap: bool,
    ) -> ModelDecision:
        """Reserve final UTF-8 text items (including serialized schemas) plus framing.

        Pass None for framing if the route's input overhead or encoding is unverified.
        The enforced provider cap must include all billable output, including reasoning.
        """
        with self._lock:
            state = self._state
            if call_id in state.models:
                raise ValueError("model call ID already used")
            if state.exhausted or state.overruns:
                return self._exhaust()
            if state.pending is not None:
                return ModelDecision("budget_pending", pending=deepcopy(state.pending))
            if (enforces_output_cap is not True or not _nonnegative(framing_tokens)
                    or not _positive_safe(provider_output_limit)
                    or provider_output_limit < state.min_output_tokens):
                return self._exhaust()
            try:
                input_bound = framing_tokens + sum(len(item.encode("utf-8")) for item in input_items)
            except (AttributeError, UnicodeEncodeError):
                return self._exhaust()
            price = lookup_price(state.pricing, provider, model)
            if price is None and _TOKENS not in state.limits:
                return self._exhaust()

            remaining = {key: self._remaining(key) for key in state.limits}
            required = {_TOKENS: input_bound + state.min_output_tokens}
            input_cost = 0
            if price is not None:
                input_cost = input_bound * max(price[_INPUT], price[_CACHE])
                required[_COST] = _cost(input_cost + state.min_output_tokens * price[_OUTPUT])
            required = {key: amount for key, amount in required.items() if key in remaining}
            if any(amount > remaining[key] for key, amount in required.items()):
                return self._insufficient(required, remaining)

            cap = provider_output_limit
            if _TOKENS in remaining:
                cap = min(cap, remaining[_TOKENS] - input_bound)
            if price is not None and _COST in remaining and price[_OUTPUT]:
                cap = min(cap, (remaining[_COST] * _MILLION - input_cost) // price[_OUTPUT])
            amounts = {_TOKENS: input_bound + cap}
            if price is None:
                state.cost_coverage_incomplete = True
            else:
                amounts[_COST] = _cost(input_cost + cap * price[_OUTPUT])
            state.models[call_id] = {
                "provider": provider, "model": model, "input_bound": input_bound, "output_cap": cap,
                "clipped": cap < provider_output_limit, "amounts": amounts,
            }
            return ModelDecision("ready", cap)

    def settle_model(self, call_id: str, usage: RunUsage | None, *, length: bool = False) -> str | None:
        """Settle normalized usage with cached input and reasoning already in the totals.

        Use None when usage is unreliable, or zero usage if non-execution is confirmed.
        """
        with self._lock:
            state = self._state
            reservation = state.models[call_id]
            if reservation is not None:
                amounts = reservation["amounts"]
                if usage is not None:
                    inputs, outputs = usage.inputTokens, usage.outputTokens
                    cached = 0 if usage.cachedInputTokens is None else usage.cachedInputTokens
                    reasoning = 0 if usage.reasoningTokens is None else usage.reasoningTokens
                    if (not all(_nonnegative(value) for value in (inputs, outputs, cached, reasoning))
                            or cached > inputs or reasoning > outputs):
                        raise ValueError("invalid billable usage")
                    amounts = {_TOKENS: inputs + outputs}
                    price = lookup_price(state.pricing, reservation["provider"], reservation["model"])
                    if price is not None:
                        amounts[_COST] = _cost(
                            (inputs - cached) * price[_INPUT] + cached * price[_CACHE]
                            + outputs * price[_OUTPUT]
                        )
                    if inputs > reservation["input_bound"] or outputs > reservation["output_cap"]:
                        state.overruns[call_id] = usage.to_dict()
                for key, amount in amounts.items():
                    state.own[key] = state.own.get(key, 0) + amount
                state.models[call_id] = None
                if length and reservation["clipped"]:
                    state.exhausted = True
            return _EXHAUSTED if state.exhausted else None

    def resolve_budget(
        self, pending_id: str, decision: Literal["approve", "reject", "error"], *,
        arguments: Mapping[str, int] | None = None, error_code: str | None = None,
    ) -> str | None:
        """Apply a live decision, returning the synthetic context message on failure."""
        with self._lock:
            state = self._state
            pending = state.pending
            if pending is None or pending["id"] != pending_id:
                raise ValueError("budget pending is not open")
            message = None
            if decision == "approve":
                if (not arguments or arguments.keys() - state.limits.keys()
                        or not all(_positive_safe(amount) for amount in arguments.values())):
                    raise ValueError("invalid budget approval arguments")
                approved = {**state.limits, **arguments}
                if approved == state.limits or any(
                    not pending["minimum"][key] <= amount <= state.ceiling[key]
                    for key, amount in approved.items()
                ):
                    raise ValueError("budget approval outside allowed range")
                state.limits = approved
                state.generation += 1
            elif decision == "reject":
                message = "Budget approval was rejected."
            elif decision == "error":
                message = "Budget approval expired." if error_code == "expired" else "Budget approval failed."
            else:
                raise ValueError("invalid budget decision")
            state.pending = None
            return message

    def reserve_child(self, pending_id: str) -> dict[str, int] | Literal["budget_exceeded"]:
        with self._lock:
            state = self._state
            if pending_id in state.children:
                reservation = state.children[pending_id]
                return _EXCEEDED if reservation is None else dict(reservation)
            active = sum(item is not None for item in state.children.values())
            if state.exhausted or active >= state.max_parallel:
                return _EXCEEDED
            divisor = state.max_parallel - active + 1
            reservation = {key: self._remaining(key) // divisor for key in state.limits}
            if any(amount <= 0 for amount in reservation.values()):
                return _EXCEEDED
            state.children[pending_id] = reservation
            return dict(reservation)

    def settle_child(self, pending_id: str, settlement: Mapping[str, int] | None) -> None:
        """Replace a pending reservation once. Missing usage consumes the reserved share."""
        with self._lock:
            state = self._state
            reservation = state.children[pending_id]
            if reservation is None:
                return
            settlement = {} if settlement is None else settlement
            if not all(_nonnegative(amount) for amount in settlement.values()):
                raise ValueError("invalid child budget settlement")
            for key, field in _CHARGE_FIELDS.items():
                amount = settlement.get(field, reservation.get(key))
                if amount is not None:
                    state.subtree[key] = state.subtree.get(key, 0) + amount
            state.children[pending_id] = None
