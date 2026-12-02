"""Unified exception hierarchy for ``datagrunt.agent`` (#528).

Pure stdlib so ``import datagrunt.agent`` never imports optional dependencies.
"""

from __future__ import annotations

from typing import Any

__all__ = [
    "AgentAuthError",
    "AgentBudgetExceededError",
    "AgentContextOverflowError",
    "AgentMalformedToolCallError",
    "AgentRateLimitError",
    "AgentRefusalError",
    "AgentTimeoutError",
    "DatagruntAgentError",
    "OutputValidationError",
    "SessionError",
    "UnsupportedModelCapabilityError",
    "UnsupportedSchemaError",
    "UnsupportedTransportError",
]


class DatagruntAgentError(Exception):
    """Base error raised by the datagrunt agent runtime."""

    def __init__(
        self,
        message: str = "",
        *,
        retryable: bool = False,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.status_code = status_code


class AgentRateLimitError(DatagruntAgentError):
    """Provider rejected a request due to rate limiting (HTTP 429 / 529)."""

    def __init__(self, message: str, *, retry_after_s: float | None = None, status_code: int | None = None) -> None:
        super().__init__(message, retryable=True, status_code=status_code)
        self.retry_after_s = retry_after_s


class AgentAuthError(DatagruntAgentError):
    """Authentication or authorization error with a model provider (secret-redacted)."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message, retryable=False, status_code=status_code)


class AgentContextOverflowError(DatagruntAgentError):
    """Prompt or message history exceeded the provider's context window."""


class AgentRefusalError(DatagruntAgentError):
    """Model refused to answer due to safety/policy filters."""


class AgentMalformedToolCallError(DatagruntAgentError):
    """Model emitted syntactically invalid tool-call JSON or structure."""


class AgentTimeoutError(DatagruntAgentError):
    """Run, model call, or tool call exceeded its configured deadline."""


class AgentBudgetExceededError(DatagruntAgentError):
    """Run exceeded step, token, or repeated-tool-call loop guardrails."""


class UnsupportedModelCapabilityError(DatagruntAgentError):
    """Configured model lacks a required capability (e.g. native tool calling)."""

    def __init__(self, model: str, capability: str, detail: str = "") -> None:
        msg = f"Model {model!r} does not support required capability {capability!r}"
        if detail:
            msg = f"{msg}: {detail}"
        super().__init__(msg)
        self.model = model
        self.capability = capability


class UnsupportedSchemaError(DatagruntAgentError):
    """``output_schema`` cannot be represented losslessly for the selected provider dialect."""

    def __init__(self, dialect: str, losses: tuple[str, ...]) -> None:
        joined = ", ".join(losses)
        super().__init__(
            f"output_schema cannot be represented losslessly for dialect {dialect!r}; unrepresentable paths: {joined}"
        )
        self.dialect = dialect
        self.losses = losses


class UnsupportedTransportError(DatagruntAgentError):
    """Requested MCP transport is unsupported or failed egress/isolation checks."""


class OutputValidationError(DatagruntAgentError):
    """Structured ``output_schema`` validation failed after exhausting retries."""

    def __init__(
        self,
        message: str,
        *,
        raw_arguments: dict[str, Any] | None = None,
        validation_errors: tuple[dict[str, Any], ...] = (),
    ) -> None:
        super().__init__(message)
        self.raw_arguments = raw_arguments
        self.validation_errors = validation_errors


class SessionError(DatagruntAgentError):
    """Persisted session file is malformed, corrupt, or has an unsupported format version."""
