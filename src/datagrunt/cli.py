"""Unified top-level ``datagrunt`` CLI entrypoint (#528).

Uses lazy subcommand dispatch so ``datagrunt --help`` and ``datagrunt --version``
import zero optional or heavy dependencies (``mcp``, ``pydantic``, ``httpx``,
``anyio``, ``polars``, ``duckdb``, ``pypdfium2``).
"""

from __future__ import annotations

import importlib
import sys
from collections.abc import Sequence
from typing import TextIO

from datagrunt import __version__

__all__ = ["main"]

_SUBCOMMANDS: dict[str, tuple[str, str, str, frozenset[str]]] = {
    "agent": (
        "datagrunt.agent.cli",
        "Run the standalone Datagrunt data-engineering agent (one-shot or interactive REPL).",
        'uv pip install "datagrunt[agent]"',
        frozenset({"mcp", "pydantic", "httpx", "httpx2", "anyio"}),
    ),
    "mcp": (
        "datagrunt.mcp.cli",
        "Run the self-hostable Datagrunt MCP server (stdio or Streamable HTTP).",
        'uv pip install "datagrunt[mcp]"',
        frozenset({"mcp", "pydantic", "httpx2", "anyio"}),
    ),
}


def _usage_text() -> str:
    lines = [
        "usage: datagrunt [--version] [--help] <command> [args ...]",
        "",
        "Unified CLI for Datagrunt.",
        "",
        "commands:",
    ]
    for name, (_mod, desc, _hint, _pkgs) in _SUBCOMMANDS.items():
        lines.append(f"  {name:<10s} {desc}")
    lines.append("")
    lines.append("Run 'datagrunt <command> --help' for subcommand options.")
    return "\n".join(lines) + "\n"


def _is_optional_extra_import_error(exc: ImportError, extra_pkgs: frozenset[str]) -> bool:
    root = (exc.name or "").partition(".")[0]
    if root in extra_pkgs:
        return True
    return "datagrunt[" in str(exc)


def main(
    argv: Sequence[str] | None = None,
    *,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Dispatch top-level ``datagrunt <subcommand>`` lazily without eager extra imports."""
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    args = list(argv) if argv is not None else list(sys.argv[1:])

    if not args or args[0] in ("-h", "--help"):
        out.write(_usage_text())
        return 0

    if args[0] in ("-V", "--version"):
        out.write(f"datagrunt {__version__}\n")
        return 0

    cmd, rest = args[0], args[1:]
    entry = _SUBCOMMANDS.get(cmd)
    if entry is None:
        err.write(f"Error: unknown command {cmd!r}.\n\n{_usage_text()}")
        return 2

    module_name, _desc, install_hint, extra_pkgs = entry
    try:
        mod = importlib.import_module(module_name)
    except ImportError as exc:
        if not _is_optional_extra_import_error(exc, extra_pkgs):
            raise
        err.write(f"Error: 'datagrunt {cmd}' requires optional dependencies ({exc}). Install with: {install_hint}\n")
        return 2

    result = mod.main(rest)
    return int(result) if isinstance(result, int) else 0
