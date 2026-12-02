"""The [agent] extra's PEP 562 lazy-loading guard (#528, I21).

``import datagrunt`` and ``import datagrunt.agent`` import zero ``mcp``,
``anyio``, ``httpx``, ``pydantic``, or provider adapter modules eagerly.
Without the ``[agent]`` extra, accessing lazy symbols resolves to a stand-in
that raises ``ImportError`` with ``uv pip install "datagrunt[agent]"``.
"""

from __future__ import annotations

import functools
import importlib
import importlib.util
import inspect
import sys
from types import MappingProxyType
from typing import Any, NoReturn

AGENT_EXTRA_HINT = 'Install agent support with: uv pip install "datagrunt[agent]"'

LAZY_CLASSES = MappingProxyType(
    {
        "DatagruntAgent": "datagrunt.agent.loop",
        "AgentConfig": "datagrunt.agent.loop",
        "InProcessMCPTarget": "datagrunt.agent.mcp_transport",
        "StdioMCPTarget": "datagrunt.agent.mcp_transport",
        "StreamableHTTPMCPTarget": "datagrunt.agent.mcp_transport",
        "CallableModel": "datagrunt.agent.models.base",
        "ReplayModel": "datagrunt.agent.models.base",
        "SessionData": "datagrunt.agent.session",
    }
)

LAZY_FUNCTIONS = MappingProxyType(
    {
        "load_session": "datagrunt.agent.session",
        "save_session": "datagrunt.agent.session",
    }
)

_EXTRA_PACKAGES = MappingProxyType(
    {
        "mcp": "mcp",
        "pydantic": "pydantic",
        "httpx": "httpx",
        "httpx2": "httpx2",
        "anyio": "anyio",
    }
)
EXTRA_IMPORTS = tuple(_EXTRA_PACKAGES)
_REQUIRED_MCP_SUBMODULE = "mcp.server.mcpserver"

__all__ = [
    "AGENT_EXTRA_HINT",
    "EXTRA_IMPORTS",
    "LAZY_CLASSES",
    "LAZY_FUNCTIONS",
    "load",
    "missing_extra",
]


class _MissingExtra(Exception):
    def __init__(self, missing: tuple[str, ...], cause: ImportError, *, detail: str | None = None) -> None:
        super().__init__(missing, cause)
        self.missing = missing
        self.cause = cause
        self.detail = detail


def load(name: str) -> Any:
    """Return the lazily loaded class or function ``name``, or its stand-in when ``[agent]`` is missing."""
    try:
        return _loaded(name)
    except _MissingExtra:
        importlib.invalidate_caches()
    try:
        return _loaded(name)
    except _MissingExtra as missing:
        if name in LAZY_CLASSES:
            return _stand_in_class(name, missing.missing, missing.cause, detail=missing.detail)
        return _stand_in_function(name, missing.missing, missing.cause, detail=missing.detail)


@functools.cache
def _loaded(name: str) -> Any:
    module_name = LAZY_CLASSES.get(name) or LAZY_FUNCTIONS[name]
    missing = missing_extra()
    if missing:
        raise _MissingExtra(missing, ModuleNotFoundError(f"No module named {missing[0]!r}", name=missing[0]))
    try:
        importlib.import_module(_REQUIRED_MCP_SUBMODULE)
        module = importlib.import_module(module_name)
    except ImportError as exc:
        if not _is_missing_extra(exc):
            raise
        detail = None
        if exc.name == _REQUIRED_MCP_SUBMODULE:
            detail = "mcp>=2.0.0 is required (mcp.server.mcpserver is missing)"
        raise _MissingExtra((_root(exc),), exc, detail=detail) from exc
    value = getattr(module, name)
    if name in LAZY_CLASSES and not inspect.isclass(value):
        raise TypeError(f"{module_name}.{name} is not a class")
    if name in LAZY_FUNCTIONS and not inspect.isfunction(value):
        raise TypeError(f"{module_name}.{name} is not a function")
    return value


def missing_extra() -> tuple[str, ...]:
    """Return ``[agent]`` import names not installed, without importing them."""
    return tuple(module for module in _EXTRA_PACKAGES if not _installed(module))


def _installed(module: str) -> bool:
    if module in sys.modules:
        return sys.modules[module] is not None
    return importlib.util.find_spec(module) is not None


def _root(exc: ImportError) -> str:
    return (exc.name or "").partition(".")[0]


def _is_missing_extra(exc: ImportError) -> bool:
    return _root(exc) in _EXTRA_PACKAGES


def _hint(name: str, missing: tuple[str, ...], cause: ImportError, *, detail: str | None = None) -> str:
    if detail:
        return f"{name} needs the [agent] extra ({detail}: {cause}). {AGENT_EXTRA_HINT}"
    packages = ", ".join(_EXTRA_PACKAGES.get(module, module) for module in missing)
    verb = "is" if len(missing) == 1 else "are"
    return f"{name} needs the [agent] extra, and {packages} {verb} not installed ({cause}). {AGENT_EXTRA_HINT}"


def _stand_in_function(name: str, missing: tuple[str, ...], cause: ImportError, *, detail: str | None = None) -> Any:
    message = _hint(name, missing, cause, detail=detail)

    def refuse(*args: object, **kwargs: object) -> NoReturn:
        raise ImportError(message, name=missing[0]) from cause

    refuse.__name__ = refuse.__qualname__ = name
    refuse.__doc__ = message
    refuse.__module__ = "datagrunt.agent"
    return refuse


def _stand_in_class(
    name: str, missing: tuple[str, ...], cause: ImportError, *, detail: str | None = None
) -> type[object]:
    message = _hint(name, missing, cause, detail=detail)

    def refuse(cls: type[object], *args: object, **kwargs: object) -> NoReturn:
        raise ImportError(message, name=missing[0]) from cause

    return type(name, (), {"__new__": refuse, "__doc__": message, "__module__": "datagrunt.agent"})
