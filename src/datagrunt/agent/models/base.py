"""Provisional ``AgentModel`` protocol, ``CallableModel``, ``ReplayModel``, and lazy dispatch (#528).

- ``I4`` / ``I33``: Narrow, provisional ``AgentModel`` boundary keeping
  ``DatagruntAgent`` decoupled from vendor wire implementations.
- ``I11``: ``CallableModel`` for deterministic zero-network testing.
- ``I31``: ``ReplayModel`` for replaying recorded sessions against live or
  mocked MCP tool outputs.
- ``I21``: Lazy per-provider module import inside :func:`resolve_model`.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Protocol, runtime_checkable

from datagrunt._llm import (
    PermanentProviderError,
    ProviderError,
    TransientProviderError,
    parse_model_string,
)
from datagrunt._llm.http import CancelSignal
from datagrunt.agent.capabilities import ModelCapabilities
from datagrunt.agent.exceptions import (
    AgentAuthError,
    AgentContextOverflowError,
    AgentRateLimitError,
    AgentRefusalError,
    AgentTimeoutError,
    DatagruntAgentError,
)
from datagrunt.agent.session import SessionData, load_session
from datagrunt.agent.types import Dialect, ModelRequest, ModelTurn, TokenUsage, ToolCall

__all__ = [
    "AgentModel",
    "CallableModel",
    "ReplayModel",
    "map_provider_error",
    "resolve_model",
]


@runtime_checkable
class AgentModel(Protocol):
    """Provisional model adapter protocol (``I4`` / ``I33``).

    First-party adapters are pure ``httpx`` on ``datagrunt._llm.http.HttpClient``.
    Optional third-party model adapters can implement this same protocol without
    modifying the agent loop.
    """

    @property
    def model_id(self) -> str: ...

    @property
    def provider_kind(self) -> str: ...

    @property
    def model_family(self) -> str: ...

    @property
    def dialect(self) -> Dialect: ...

    def complete(
        self,
        request: ModelRequest,
        *,
        timeout_s: float,
        deadline: float,
        cancel_signal: CancelSignal | None = None,
    ) -> ModelTurn: ...

    def close(self) -> None: ...


def map_provider_error(error: ProviderError) -> DatagruntAgentError:
    """Map a ``datagrunt._llm`` ``ProviderError`` to the unified ``AgentError`` taxonomy (I16 / M-7)."""
    status = error.status_code
    detail = error.detail or str(error)
    lower = detail.lower()

    if status in (401, 403):
        return AgentAuthError(f"Provider authentication failed (HTTP {status}): {detail}", status_code=status)
    if status in (429, 529):
        retry_after = error.retry_after_s if isinstance(error, TransientProviderError) else None
        return AgentRateLimitError(
            f"Provider rate-limited or overloaded (HTTP {status}): {detail}",
            retry_after_s=retry_after,
            status_code=status,
        )
    if status == 408 or (
        status is None
        and any(
            tok in lower
            for tok in (
                "did not finish within",
                "deadline passed",
                "was cancelled",
                "timed out",
                "timeout",
            )
        )
    ):
        return AgentTimeoutError(f"Model request timed out or was cancelled: {detail}")
    if status in (400, 413, 422) and any(
        tok in lower for tok in ("context length", "maximum context", "too many tokens", "prompt is too long")
    ):
        return AgentContextOverflowError(f"Provider context window exceeded: {detail}")
    if status == 400 and any(tok in lower for tok in ("content_filter", "content policy", "blocked by safety")):
        return AgentRefusalError(f"Model refused request: {detail}")
    if isinstance(error, TransientProviderError):
        return DatagruntAgentError(detail, retryable=True, status_code=status)
    if isinstance(error, PermanentProviderError):
        return DatagruntAgentError(detail, retryable=False, status_code=status)
    return DatagruntAgentError(detail, retryable=False, status_code=status)


class CallableModel:
    """Deterministic in-memory ``AgentModel`` for zero-network unit/conformance tests (I11)."""

    def __init__(
        self,
        handler: Callable[[ModelRequest], ModelTurn] | Sequence[ModelTurn],
        *,
        model_id: str = "callable:test-model",
        provider_kind: str = "callable",
        model_family: str = "callable",
        dialect: Dialect = "openai",
        capabilities: ModelCapabilities | None = None,
    ) -> None:
        self._model_id = model_id
        self._provider_kind = provider_kind
        self._model_family = model_family
        self._dialect: Dialect = dialect
        self.capabilities = (
            capabilities
            if capabilities is not None
            else ModelCapabilities(
                native_tool_calling=True,
                parallel_tool_calls=True,
                tool_choice_forcing=True,
                context_window=128_000,
                vision=True,
                reports_usage=True,
            )
        )
        self.requests: list[ModelRequest] = []
        self._closed = False
        if callable(handler):
            self._fn: Callable[[ModelRequest], ModelTurn] = handler
            self._turns: list[ModelTurn] | None = None
        else:
            self._turns = list(handler)
            self._index = 0

            def _next_turn(req: ModelRequest) -> ModelTurn:
                assert self._turns is not None
                if self._index >= len(self._turns):
                    raise DatagruntAgentError(f"CallableModel exhausted its {len(self._turns)} scripted turn(s)")
                turn = self._turns[self._index]
                self._index += 1
                return turn

            self._fn = _next_turn

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def provider_kind(self) -> str:
        return self._provider_kind

    @property
    def model_family(self) -> str:
        return self._model_family

    @property
    def dialect(self) -> Dialect:
        return self._dialect

    def complete(
        self,
        request: ModelRequest,
        *,
        timeout_s: float,
        deadline: float,
        cancel_signal: CancelSignal | None = None,
    ) -> ModelTurn:
        del timeout_s, deadline
        if cancel_signal is not None and cancel_signal.is_set:
            raise AgentTimeoutError("Model request was cancelled")
        self.requests.append(request)
        return self._fn(request)

    def close(self) -> None:
        self._closed = True


class ReplayModel(CallableModel):
    """Replays recorded assistant turns from a persisted JSON session file (I31)."""

    def __init__(
        self,
        session: SessionData | str | Path,
        *,
        dialect: Dialect = "openai",
        capabilities: ModelCapabilities | None = None,
    ) -> None:
        loaded = session if isinstance(session, SessionData) else load_session(session)
        turns: list[ModelTurn] = []
        for msg in loaded.messages:
            if msg.role != "assistant":
                continue
            calls = tuple(
                ToolCall(
                    call_id=tc.call_id,
                    name=tc.name,
                    arguments=dict(tc.arguments),
                    provider_call_id=tc.provider_call_id,
                )
                for tc in msg.tool_calls
            )
            turns.append(
                ModelTurn(
                    text=msg.content,
                    tool_calls=calls,
                    usage=TokenUsage(input_tokens=0, output_tokens=0, total_tokens=0, estimated=True),
                    finish_reason="tool_calls" if calls else "stop",
                    provider_state=msg.provider_state,
                )
            )
        super().__init__(
            turns,
            model_id=loaded.model,
            provider_kind="replay",
            model_family="replay",
            dialect=dialect,
            capabilities=capabilities,
        )


def resolve_model(
    model: str | AgentModel,
    *,
    api_key: str | None = None,
    base_url: str | None = None,
    allow_insecure_http: bool = False,
    extra_headers: Mapping[str, str] | None = None,
) -> AgentModel:
    """Resolve a model string or ``AgentModel`` lazily (importing only the selected adapter, I21)."""
    if not isinstance(model, str):
        if isinstance(model, AgentModel):
            return model
        raise TypeError(f"model must be a model string or AgentModel, got {type(model).__name__}")

    parsed = parse_model_string(model)
    if parsed.kind in ("openai", "ollama", "openai-compatible"):
        mod = importlib.import_module("datagrunt.agent.models.openai_compatible")
        return mod.OpenAICompatibleAgentModel.from_model_string(
            model,
            api_key=api_key,
            base_url=base_url,
            allow_insecure_http=allow_insecure_http,
            extra_headers=extra_headers,
        )
    if parsed.kind == "anthropic":
        mod = importlib.import_module("datagrunt.agent.models.anthropic")
        return mod.AnthropicAgentModel.from_model_string(
            model,
            api_key=api_key,
            base_url=base_url,
            allow_insecure_http=allow_insecure_http,
            extra_headers=extra_headers,
        )
    if parsed.kind == "gemini":
        mod = importlib.import_module("datagrunt.agent.models.gemini")
        return mod.GeminiAgentModel.from_model_string(
            model,
            api_key=api_key,
            base_url=base_url,
            allow_insecure_http=allow_insecure_http,
            extra_headers=extra_headers,
        )
    raise ValueError(f"Unsupported provider kind: {parsed.kind!r}")
