"""Environment/configuration for the Vela LangGraph adapter.

The adapter is configured entirely through environment variables so it can be
spawned by the protocol TCK and deployed as an Actor runtime without a config
file. Unknown boolean values fail loudly instead of silently toggling behaviour.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

from vela_runtime_sdk.artifacts import (
    DEFAULT_ARTIFACT_MAX_BYTES,
    DEFAULT_ARTIFACT_MAX_TOTAL_BYTES,
    byte_limit,
)

HARNESS_LABEL = "langgraph"
_DEFAULT_CONFIG_DIR = Path("/run/vela/config")

_TRUE_VALUES = {"1", "true", "yes", "on"}
_FALSE_VALUES = {"0", "false", "no", "off", ""}


def parse_bool(value: str | None, *, name: str, default: bool = False) -> bool:
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in _TRUE_VALUES:
        return True
    if normalized in _FALSE_VALUES:
        return False
    raise ValueError(f"invalid boolean value for {name}: {value!r}")


def parse_approval_tools(value: str | None) -> frozenset[str]:
    if not value:
        return frozenset()
    return frozenset(part.strip() for part in value.split(",") if part.strip())


@dataclass(frozen=True)
class LangGraphConfig:
    harness_label: str
    harness_id: str
    workspace_root: Path
    state_dir: Path | None
    llm_base_url: str
    llm_api_key: str
    llm_model: str
    approval_tools: frozenset[str]
    durable_pending: bool
    request_timeout_seconds: float = 120.0
    artifact_dir: Path | None = None
    artifact_max_bytes: int = DEFAULT_ARTIFACT_MAX_BYTES
    artifact_max_total_bytes: int = DEFAULT_ARTIFACT_MAX_TOTAL_BYTES
    artifact_retention_days: int = 7
    tenant_id: str | None = None
    agent_id: str | None = None
    run_budget_pricing_dir: Path | None = None
    config_revision_mode: str = "echo"
    config_dir: Path = _DEFAULT_CONFIG_DIR
    test_tool_call_policy: bool = False
    llm_provider: str = "openai"
    test_run_budget: bool = False
    test_run_budget_max_output_tokens: int = 4096
    test_run_budget_unenforceable: bool = False
    llm_available_models: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if self.config_revision_mode not in ("echo", "verify"):
            raise ValueError('VELA_LANGGRAPH_CONFIG_REVISION must be "echo" or "verify"')
        if (
            isinstance(self.artifact_retention_days, bool)
            or not isinstance(self.artifact_retention_days, int)
            or self.artifact_retention_days < 0
        ):
            raise ValueError(
                "VELA_ARTIFACT_RETENTION_DAYS must be a non-negative integer number of days"
            )
        if (
            isinstance(self.test_run_budget_max_output_tokens, bool)
            or not isinstance(self.test_run_budget_max_output_tokens, int)
            or self.test_run_budget_max_output_tokens <= 0
        ):
            raise ValueError("VELA_TEST_RUN_BUDGET_MAX_OUTPUT_TOKENS must be a positive integer")

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        workspace_root: str | os.PathLike[str] | None = None,
        state_dir: str | os.PathLike[str] | None = None,
        harness_id: str | None = None,
    ) -> "LangGraphConfig":
        source = os.environ if env is None else env
        resolved_workspace = workspace_root or source.get("VELA_WORKSPACE_ROOT") or os.getcwd()
        raw_state = state_dir if state_dir is not None else source.get("VELA_STATE_DIR")
        resolved_state = Path(raw_state).expanduser() if raw_state else None
        resolved_harness_id = harness_id or source.get("VELA_HARNESS_ID") or HARNESS_LABEL
        base_url = (source.get("VELA_LLM_BASE_URL") or "").strip()
        model = (source.get("VELA_LLM_MODEL") or "").strip()
        if not base_url:
            raise ValueError("VELA_LLM_BASE_URL is required")
        if not model:
            raise ValueError("VELA_LLM_MODEL is required")
        artifact_max_bytes = byte_limit(
            "VELA_ARTIFACT_MAX_BYTES",
            source.get("VELA_ARTIFACT_MAX_BYTES"),
            DEFAULT_ARTIFACT_MAX_BYTES,
        )
        artifact_max_total_bytes = byte_limit(
            "VELA_ARTIFACT_MAX_TOTAL_BYTES",
            source.get("VELA_ARTIFACT_MAX_TOTAL_BYTES"),
            DEFAULT_ARTIFACT_MAX_TOTAL_BYTES,
        )
        if artifact_max_total_bytes < artifact_max_bytes:
            raise ValueError(
                "VELA_ARTIFACT_MAX_TOTAL_BYTES must be at least VELA_ARTIFACT_MAX_BYTES"
            )
        raw_artifact_dir = source.get("VELA_ARTIFACT_DIR")
        raw_retention = (source.get("VELA_ARTIFACT_RETENTION_DAYS") or "7").strip() or "7"
        if not raw_retention.isascii() or not raw_retention.isdecimal():
            raise ValueError("VELA_ARTIFACT_RETENTION_DAYS must be a non-negative integer number of days")
        config_dir = Path(source.get("VELA_CONFIG_DIR") or _DEFAULT_CONFIG_DIR)
        return cls(
            harness_label=HARNESS_LABEL,
            harness_id=resolved_harness_id,
            workspace_root=Path(resolved_workspace).expanduser(),
            state_dir=resolved_state,
            llm_base_url=base_url,
            llm_api_key=(source.get("VELA_LLM_API_KEY") or "not-needed").strip() or "not-needed",
            llm_model=model,
            approval_tools=parse_approval_tools(source.get("VELA_APPROVAL_TOOLS")),
            durable_pending=parse_bool(
                source.get("VELA_DURABLE_PENDING"),
                name="VELA_DURABLE_PENDING",
            ),
            artifact_dir=(
                Path(raw_artifact_dir).expanduser()
                if raw_artifact_dir and raw_artifact_dir.strip()
                else None
            ),
            artifact_max_bytes=artifact_max_bytes,
            artifact_max_total_bytes=artifact_max_total_bytes,
            artifact_retention_days=int(raw_retention),
            tenant_id=source.get("VELA_TENANT_ID"),
            agent_id=source.get("VELA_AGENT_ID"),
            run_budget_pricing_dir=config_dir if source.get("VELA_RUN_BUDGET_PRICING") == "1" else None,
            config_revision_mode=source.get("VELA_LANGGRAPH_CONFIG_REVISION", "echo"),
            config_dir=config_dir,
            test_tool_call_policy=source.get("VELA_TEST_TOOL_CALL_POLICY") == "1",
            llm_provider=(source.get("VELA_LLM_PROVIDER") or "openai").strip() or "openai",
            test_run_budget=source.get("VELA_TEST_RUN_BUDGET") == "1",
            test_run_budget_max_output_tokens=int(
                (source.get("VELA_TEST_RUN_BUDGET_MAX_OUTPUT_TOKENS") or "4096").strip() or "4096"
            ),
            test_run_budget_unenforceable=source.get("VELA_TEST_RUN_BUDGET_UNENFORCEABLE") == "1",
            llm_available_models=frozenset(
                {model, *parse_approval_tools(source.get("VELA_LLM_AVAILABLE_MODELS"))}
            ),
        )
