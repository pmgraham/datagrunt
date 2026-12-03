"""Dedicated standalone agent for ``datagrunt`` over MCP v2 tools (#528).

Install with ``uv pip install "datagrunt[agent]"``.

``import datagrunt.agent`` imports only pure-stdlib types, exceptions, and
lazy-loading descriptors — zero ``mcp``, ``anyio``, ``httpx``, ``pydantic``, or
provider adapter modules are imported until an agent symbol is accessed (I21).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from datagrunt.agent._extra import LAZY_CLASSES as _LAZY_CLASSES
from datagrunt.agent._extra import LAZY_FUNCTIONS as _LAZY_FUNCTIONS
from datagrunt.agent._extra import load as _load
from datagrunt.agent.exceptions import (
    AgentAuthError,
    AgentBudgetExceededError,
    AgentContextOverflowError,
    AgentMalformedToolCallError,
    AgentRateLimitError,
    AgentRefusalError,
    AgentTimeoutError,
    DatagruntAgentError,
    OutputValidationError,
    SessionError,
    UnsupportedModelCapabilityError,
    UnsupportedSchemaError,
    UnsupportedTransportError,
)
from datagrunt.agent.hooks import AgentEventSink
from datagrunt.agent.security import AllowlistEntry, ApprovalRequest
from datagrunt.agent.types import (
    SESSION_FORMAT_VERSION,
    THINKING_LEVELS,
    AgentMessage,
    AgentResult,
    AgentStep,
    Dialect,
    ModelRequest,
    ModelTurn,
    ProviderState,
    ThinkingLevel,
    TokenUsage,
    ToolCall,
    ToolResult,
    ToolSpec,
)

__all__ = [
    "SESSION_FORMAT_VERSION",
    "THINKING_LEVELS",
    "AgentAuthError",
    "AgentBudgetExceededError",
    "AgentConfig",
    "AgentContextOverflowError",
    "AgentEventSink",
    "AgentMalformedToolCallError",
    "AgentMessage",
    "AgentRateLimitError",
    "AgentRefusalError",
    "AgentResult",
    "AgentStep",
    "AgentTimeoutError",
    "AllowlistEntry",
    "ApprovalRequest",
    "CallableModel",
    "DatagruntAgent",
    "DatagruntAgentError",
    "Dialect",
    "InProcessMCPTarget",
    "ModelRequest",
    "ModelTurn",
    "OutputValidationError",
    "ProviderState",
    "ReplayModel",
    "SessionData",
    "SessionError",
    "StdioMCPTarget",
    "StreamableHTTPMCPTarget",
    "ThinkingLevel",
    "TokenUsage",
    "ToolCall",
    "ToolResult",
    "ToolSpec",
    "UnsupportedModelCapabilityError",
    "UnsupportedSchemaError",
    "UnsupportedTransportError",
    "load_session",
    "save_session",
]

_LAZY_NAMES = frozenset({*_LAZY_CLASSES, *_LAZY_FUNCTIONS})

if TYPE_CHECKING:
    from datagrunt.agent.loop import AgentConfig, DatagruntAgent
    from datagrunt.agent.mcp_transport import InProcessMCPTarget, StdioMCPTarget, StreamableHTTPMCPTarget
    from datagrunt.agent.models.base import CallableModel, ReplayModel
    from datagrunt.agent.session import SessionData, load_session, save_session


def __getattr__(name: str) -> object:
    if name in _LAZY_NAMES:
        return _load(name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
