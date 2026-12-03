"""Canonical, provider-agnostic IR and trace types for ``datagrunt.agent`` (#528).

Pure stdlib dataclasses so importing these types never loads ``mcp``,
``pydantic``, ``httpx``, or ``anyio``.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Literal

SESSION_FORMAT_VERSION = "1.0"
"""Current persisted JSON session schema version."""

Dialect = Literal["openai", "anthropic", "gemini"]
"""Wire-level schema/protocol dialect."""

MessageRole = Literal["system", "user", "assistant", "tool"]
"""Canonical conversation role."""

RunStatus = Literal["completed", "cancelled", "budget_exceeded", "timeout", "error"]
"""Terminal status of an agent run."""

ThinkingLevel = Literal["low", "medium", "high", "xhigh"]
"""Provider-agnostic reasoning / thinking effort level."""

THINKING_LEVELS: frozenset[str] = frozenset({"low", "medium", "high", "xhigh"})
"""Valid normalized values for :data:`ThinkingLevel`."""

__all__ = [
    "SESSION_FORMAT_VERSION",
    "THINKING_LEVELS",
    "AgentMessage",
    "AgentResult",
    "AgentStep",
    "Dialect",
    "MessageRole",
    "ModelRequest",
    "ModelTurn",
    "ProviderState",
    "RunStatus",
    "ThinkingLevel",
    "TokenUsage",
    "ToolCall",
    "ToolResult",
    "ToolSpec",
]


@dataclass(frozen=True)
class TokenUsage:
    """Token consumption reported by a provider or deterministically estimated."""

    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    estimated: bool = False

    def __add__(self, other: TokenUsage) -> TokenUsage:
        return TokenUsage(
            input_tokens=self.input_tokens + other.input_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            total_tokens=self.total_tokens + other.total_tokens,
            estimated=self.estimated or other.estimated,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "total_tokens": self.total_tokens,
            "estimated": self.estimated,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TokenUsage:
        return cls(
            input_tokens=int(data.get("input_tokens", 0)),
            output_tokens=int(data.get("output_tokens", 0)),
            total_tokens=int(data.get("total_tokens", 0)),
            estimated=bool(data.get("estimated", False)),
        )


@dataclass(frozen=True)
class ToolCall:
    """A single tool invocation with a datagrunt-owned synthetic ``call_id``."""

    call_id: str
    name: str
    arguments: dict[str, Any] = field(default_factory=dict)
    provider_call_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "call_id": self.call_id,
            "name": self.name,
            "arguments": dict(self.arguments),
        }
        if self.provider_call_id is not None:
            out["provider_call_id"] = self.provider_call_id
        return out

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ToolCall:
        return cls(
            call_id=str(data["call_id"]),
            name=str(data["name"]),
            arguments=dict(data.get("arguments", {})),
            provider_call_id=data.get("provider_call_id"),
        )


@dataclass(frozen=True)
class ToolResult:
    """Result of executing a tool call, wrapped with untrusted-data provenance."""

    call_id: str
    name: str
    content: str
    is_error: bool = False
    truncated: bool = False
    byte_count: int = 0
    provenance: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "call_id": self.call_id,
            "name": self.name,
            "content": self.content,
            "is_error": self.is_error,
            "truncated": self.truncated,
            "byte_count": self.byte_count,
            "provenance": dict(self.provenance),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ToolResult:
        return cls(
            call_id=str(data["call_id"]),
            name=str(data["name"]),
            content=str(data["content"]),
            is_error=bool(data.get("is_error", False)),
            truncated=bool(data.get("truncated", False)),
            byte_count=int(data.get("byte_count", 0)),
            provenance=dict(data.get("provenance", {})),
        )


@dataclass(frozen=True)
class ProviderState:
    """Opaque per-provider continuity block (thinking blocks, thought signatures, reasoning IDs)."""

    provider_kind: str
    model_family: str
    payload: dict[str, Any] = field(default_factory=dict)

    def matches(self, provider_kind: str, model_family: str) -> bool:
        return self.provider_kind == provider_kind and self.model_family == model_family

    def to_dict(self) -> dict[str, Any]:
        return {
            "provider_kind": self.provider_kind,
            "model_family": self.model_family,
            "payload": dict(self.payload),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ProviderState:
        return cls(
            provider_kind=str(data["provider_kind"]),
            model_family=str(data["model_family"]),
            payload=dict(data.get("payload", {})),
        )


@dataclass(frozen=True)
class AgentMessage:
    """A single turn entry in the canonical conversation IR."""

    role: MessageRole
    content: str = ""
    tool_calls: tuple[ToolCall, ...] = ()
    tool_result: ToolResult | None = None
    provider_state: ProviderState | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"role": self.role, "content": self.content}
        if self.tool_calls:
            out["tool_calls"] = [tc.to_dict() for tc in self.tool_calls]
        if self.tool_result is not None:
            out["tool_result"] = self.tool_result.to_dict()
        if self.provider_state is not None:
            out["provider_state"] = self.provider_state.to_dict()
        return out

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AgentMessage:
        role = data["role"]
        if role not in ("system", "user", "assistant", "tool"):
            raise ValueError(f"Unsupported message role: {role!r}")
        raw_calls = data.get("tool_calls") or ()
        raw_res = data.get("tool_result")
        raw_ps = data.get("provider_state")
        return cls(
            role=role,
            content=str(data.get("content", "")),
            tool_calls=tuple(ToolCall.from_dict(c) for c in raw_calls),
            tool_result=ToolResult.from_dict(raw_res) if isinstance(raw_res, dict) else None,
            provider_state=ProviderState.from_dict(raw_ps) if isinstance(raw_ps, dict) else None,
        )


@dataclass(frozen=True)
class ToolSpec:
    """Canonical tool specification exposed to an ``AgentModel``."""

    name: str
    description: str
    input_schema: dict[str, Any]
    raw_annotations: dict[str, Any] | None = None
    definition_sha256: str = ""


@dataclass(frozen=True)
class ModelRequest:
    """Provider-agnostic request sent to ``AgentModel.complete``."""

    model: str
    messages: tuple[AgentMessage, ...]
    tools: tuple[ToolSpec, ...]
    system_prompt: str
    force_tool: str | None = None
    max_output_tokens: int | None = None
    temperature: float | None = None
    thinking_level: ThinkingLevel | None = None


@dataclass(frozen=True)
class ModelTurn:
    """Provider-agnostic single-turn assistant response returned by ``AgentModel.complete``."""

    text: str = ""
    tool_calls: tuple[ToolCall, ...] = ()
    usage: TokenUsage | None = None
    finish_reason: str = "stop"
    provider_state: ProviderState | None = None
    refusal: str | None = None


@dataclass(frozen=True)
class AgentStep:
    """Structured provenance record for one step in an agent run."""

    step_index: int
    kind: str
    timestamp: str
    duration_ms: float = 0.0
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "step_index": self.step_index,
            "kind": self.kind,
            "timestamp": self.timestamp,
            "duration_ms": round(self.duration_ms, 3),
            "detail": dict(self.detail),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AgentStep:
        return cls(
            step_index=int(data["step_index"]),
            kind=str(data["kind"]),
            timestamp=str(data["timestamp"]),
            duration_ms=float(data.get("duration_ms", 0.0)),
            detail=dict(data.get("detail", {})),
        )


@dataclass(frozen=True)
class AgentResult:
    """Typed result of ``DatagruntAgent.run()`` / ``arun()`` with full provenance trace."""

    output: Any
    text: str
    steps: tuple[AgentStep, ...]
    messages: tuple[AgentMessage, ...]
    usage: TokenUsage
    session_id: str
    model: str
    system_prompt_version: str
    system_prompt_sha256: str
    status: RunStatus = "completed"
    inspected_files: tuple[str, ...] = ()
    sql_queries: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        output_val = self.output
        if hasattr(output_val, "model_dump") and callable(output_val.model_dump):
            output_val = output_val.model_dump(mode="json")
        return {
            "status": self.status,
            "output": output_val,
            "text": self.text,
            "model": self.model,
            "session_id": self.session_id,
            "system_prompt_version": self.system_prompt_version,
            "system_prompt_sha256": self.system_prompt_sha256,
            "usage": self.usage.to_dict(),
            "inspected_files": list(self.inspected_files),
            "sql_queries": list(self.sql_queries),
            "steps": [s.to_dict() for s in self.steps],
            "messages": [m.to_dict() for m in self.messages],
        }

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)
