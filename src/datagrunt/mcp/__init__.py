"""Self-hostable Model Context Protocol (MCP) server for deterministic datagrunt tools (#526).

``import datagrunt.mcp`` loads only the pure config, exception, and sandbox
types (zero dependency on ``mcp``, ``starlette``, ``uvicorn``, ``duckdb``, or
``polars``). ``create_server``, ``create_streamable_http_app``, and
``run_server`` require the optional ``[mcp]`` extra
(``uv pip install "datagrunt[mcp]"``) and are loaded lazily on first access.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from datagrunt.mcp._extra import LAZY_FUNCTIONS as _LAZY_FUNCTIONS
from datagrunt.mcp._extra import load as _load
from datagrunt.mcp.config import HTTPSettings, MCPServerConfig, is_loopback_host
from datagrunt.mcp.exceptions import (
    ConfigurationError,
    DatagruntMCPError,
    PathAccessError,
    UnsafeSQLError,
    WriteDisabledError,
)
from datagrunt.mcp.sandbox import PathSandbox, detect_format

__all__ = [
    "ConfigurationError",
    "DatagruntMCPError",
    "HTTPSettings",
    "MCPServerConfig",
    "PathAccessError",
    "PathSandbox",
    "UnsafeSQLError",
    "WriteDisabledError",
    "create_server",
    "create_streamable_http_app",
    "detect_format",
    "is_loopback_host",
    "run_server",
]

_LAZY_NAMES = frozenset(_LAZY_FUNCTIONS)

if TYPE_CHECKING:
    from datagrunt.mcp.server import create_server, create_streamable_http_app, run_server


def __getattr__(name: str) -> object:
    if name in _LAZY_NAMES:
        return _load(name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *_LAZY_NAMES})
