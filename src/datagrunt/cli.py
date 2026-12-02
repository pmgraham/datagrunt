"""Unified top-level ``datagrunt`` CLI entrypoint (#528, #529).

Uses lazy subcommand dispatch so ``datagrunt --help`` and ``datagrunt --version``
import zero optional or heavy dependencies (``polars``, ``duckdb``, ``pyarrow``,
``mcp``, ``pydantic``, ``httpx``, ``httpx2``, ``anyio``, ``pypdfium2``).
"""

from __future__ import annotations

import importlib
import sys
from collections.abc import Sequence
from typing import TextIO

from datagrunt import __version__

__all__ = ["main"]

# (module_name, callable_name, short_description, install_hint, extra_packages)
_SUBCOMMANDS: dict[str, tuple[str, str, str, str, frozenset[str]]] = {
    "inspect": (
        "datagrunt._cli_data",
        "main_inspect",
        "Inspect CSV, TSV, Excel, Parquet, PDF, or PDF bundle metadata and schema.",
        'uv pip install "datagrunt[pdf]"',
        frozenset({"pypdfium2", "PIL"}),
    ),
    "sample": (
        "datagrunt._cli_data",
        "main_sample",
        "Preview bounded rows from CSV, TSV, Excel, Parquet, or PDF files.",
        'uv pip install "datagrunt[pdf]"',
        frozenset({"pypdfium2", "PIL"}),
    ),
    "query": (
        "datagrunt._cli_data",
        "main_query",
        "Run read-only DuckDB SQL over CSV, TSV, Excel, Parquet, or PDF files.",
        'uv pip install "datagrunt[pdf]"',
        frozenset({"pypdfium2", "PIL"}),
    ),
    "convert": (
        "datagrunt._cli_data",
        "main_convert",
        "Convert CSV, TSV, Excel, or Parquet files between tabular formats.",
        "uv pip install datagrunt",
        frozenset(),
    ),
    "pdf": (
        "datagrunt._cli_data",
        "main_pdf",
        "Extract PDF Markdown/elements, export formats, or build/inspect PDF corpora.",
        'uv pip install "datagrunt[pdf]"',
        frozenset({"pypdfium2", "PIL"}),
    ),
    "rationalize": (
        "datagrunt._cli_data",
        "main_rationalize",
        "Run schema-driven Pydantic extraction and grounding over PDFs or corpora.",
        'uv pip install "datagrunt[pdf,rationalize]"',
        frozenset({"pydantic", "httpx", "pypdfium2", "PIL"}),
    ),
    "mcp": (
        "datagrunt.mcp.cli",
        "main",
        "Run the self-hostable Datagrunt MCP server (stdio or Streamable HTTP).",
        'uv pip install "datagrunt[mcp]"',
        frozenset({"mcp", "pydantic", "httpx2", "anyio"}),
    ),
    "agent": (
        "datagrunt.agent.cli",
        "main",
        "Run the standalone Datagrunt data-engineering agent (one-shot or interactive REPL).",
        'uv pip install "datagrunt[agent]"',
        frozenset({"mcp", "pydantic", "httpx", "httpx2", "anyio"}),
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
    for name, (_mod, _fn, desc, _hint, _pkgs) in _SUBCOMMANDS.items():
        lines.append(f"  {name:<12s} {desc}")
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
    stdin: TextIO | None = None,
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

    module_name, fn_name, _desc, install_hint, extra_pkgs = entry
    try:
        mod = importlib.import_module(module_name)
    except ImportError as exc:
        if not _is_optional_extra_import_error(exc, extra_pkgs):
            raise
        err.write(f"Error: 'datagrunt {cmd}' requires optional dependencies ({exc}). Install with: {install_hint}\n")
        return 2

    handler = getattr(mod, fn_name)
    try:
        if module_name in ("datagrunt._cli_data", "datagrunt.agent.cli"):
            result = handler(rest, stdin=stdin, stdout=out, stderr=err)
        else:
            result = handler(rest)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else (0 if exc.code is None else 1)
    return int(result) if isinstance(result, int) else 0
