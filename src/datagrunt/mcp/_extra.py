"""The [mcp] extra's guard (#526): MCP server constructors and runners, loaded on first access.

Internal: ``datagrunt.mcp`` resolves extra-dependent callables through :func:`load`,
from its module ``__getattr__`` (PEP 562).

``datagrunt.mcp``'s config, exceptions, path sandbox, SQL guard, and pure tool
functions need only datagrunt's core dependencies. ``create_server``,
``create_streamable_http_app``, and ``run_server`` need the ``[mcp]`` extra
(``mcp>=2.0.0``), so ``import datagrunt`` and ``import datagrunt.mcp`` never
import ``mcp``, ``starlette``, or ``uvicorn`` eagerly. Without the extra, each
name resolves to a stand-in callable whose invocation raises ``ImportError``
with the install hint.
"""

from __future__ import annotations

import functools
import importlib
import importlib.util
import inspect
import sys
from collections.abc import Callable
from types import MappingProxyType
from typing import NoReturn

MCP_EXTRA_HINT = 'Install MCP support with: uv pip install "datagrunt[mcp]"'

LAZY_FUNCTIONS = MappingProxyType(
    {
        "create_server": "datagrunt.mcp.server",
        "create_streamable_http_app": "datagrunt.mcp.server",
        "run_server": "datagrunt.mcp.server",
    }
)

_EXTRA_PACKAGES = MappingProxyType({"mcp": "mcp"})
EXTRA_IMPORTS = tuple(_EXTRA_PACKAGES)
_REQUIRED_SUBMODULE = "mcp.server.mcpserver"


class _MissingExtra(Exception):
    """Raised by :func:`_loaded` when the [mcp] extra is missing or incompatible."""

    def __init__(self, missing: tuple[str, ...], cause: ImportError, *, detail: str | None = None) -> None:
        super().__init__(missing, cause)
        self.missing = missing
        self.cause = cause
        self.detail = detail


def load(name: str) -> Callable[..., object]:
    """Return the lazily loaded function ``name``, or its stand-in when the [mcp] extra is missing."""
    try:
        return _loaded(name)
    except _MissingExtra:
        importlib.invalidate_caches()
    try:
        return _loaded(name)
    except _MissingExtra as missing:
        return _stand_in_function(name, missing.missing, missing.cause, detail=missing.detail)


@functools.cache
def _loaded(name: str) -> Callable[..., object]:
    module_name = LAZY_FUNCTIONS[name]
    missing = missing_extra()
    if missing:
        raise _MissingExtra(missing, ModuleNotFoundError(f"No module named {missing[0]!r}", name=missing[0]))
    try:
        importlib.import_module(_REQUIRED_SUBMODULE)
        module = importlib.import_module(module_name)
    except ImportError as exc:
        if not _is_missing_extra(exc):
            raise
        detail = None
        if exc.name == _REQUIRED_SUBMODULE:
            detail = "mcp>=2.0.0 is required (mcp.server.mcpserver is missing)"
        raise _MissingExtra((_root(exc),), exc, detail=detail) from exc
    value = getattr(module, name)
    if not inspect.isfunction(value):
        raise TypeError(f"{module_name}.{name} is not a function")
    return value


def missing_extra() -> tuple[str, ...]:
    """The [mcp] extra's import names that are not installed, in order, found without importing them."""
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
        return f"{name} needs the [mcp] extra ({detail}: {cause}). {MCP_EXTRA_HINT}"
    packages = " and ".join(_EXTRA_PACKAGES.get(module, module) for module in missing)
    state = "is not installed" if len(missing) == 1 else "are not installed"
    return f"{name} needs the [mcp] extra (mcp>=2.0.0), and {packages} {state} ({cause}). {MCP_EXTRA_HINT}"


def _stand_in_function(
    name: str, missing: tuple[str, ...], cause: ImportError, *, detail: str | None = None
) -> Callable[..., NoReturn]:
    message = _hint(name, missing, cause, detail=detail)

    def refuse(*args: object, **kwargs: object) -> NoReturn:
        raise ImportError(message, name=missing[0]) from cause

    refuse.__name__ = refuse.__qualname__ = name
    refuse.__doc__ = message
    refuse.__module__ = "datagrunt.mcp"
    return refuse
