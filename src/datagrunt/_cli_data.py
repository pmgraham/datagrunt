"""Core data subcommand implementations for the unified ``datagrunt`` CLI (#529).

Reuses deterministic helpers from :mod:`datagrunt.mcp.tools` (which has zero
dependency on the optional ``[mcp]`` package) alongside :mod:`datagrunt.pdf`
and :mod:`datagrunt.rationalization` (both loaded lazily so base installs work
without optional extras).
"""

from __future__ import annotations

import argparse
import csv
import errno
import importlib
import importlib.util
import io
import json
import os
import re
import secrets
import stat
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal, TextIO

from datagrunt.core.file_io._safe_write import validate_export_filename
from datagrunt.core.file_io.fileproperties import validate_regular_file
from datagrunt.mcp.config import MAX_ALLOWED_CHARS, MAX_ALLOWED_ROWS, MCPServerConfig
from datagrunt.mcp.exceptions import DatagruntMCPError
from datagrunt.mcp.sandbox import PathSandbox
from datagrunt.mcp.tools import (
    PDF_EXPORT_FORMATS,
    TABULAR_EXPORT_FORMATS,
    convert_file,
    inspect_file,
    pdf_export,
    pdf_extract_elements,
    pdf_inspect_corpus,
    pdf_to_markdown,
    query_file,
    read_sample,
)
from datagrunt.pdf.exceptions import DatagruntPDFError
from datagrunt.rationalization.exceptions import RationalizationError

__all__ = [
    "main_convert",
    "main_inspect",
    "main_pdf",
    "main_query",
    "main_rationalize",
    "main_sample",
]

# Generous local-CLI defaults (local users choose their own files; bomb guards remain active).
_CLI_DEFAULT_MAX_FILE_BYTES = 1024 * 1024 * 1024  # 1 GiB
_CLI_DEFAULT_MAX_CHARS = MAX_ALLOWED_CHARS
_CLI_MAX_STDIN_SQL_CHARS = 1024 * 1024  # 1 MiB cap for `datagrunt query -` stdin SQL

# Terminal control sequences stripped from human-facing CLI output (CLI-M1):
# ANSI CSI, OSC, DCS/APC/PM/SOS, 2-byte ESC, and 8-bit C1 CSI/OSC sequences.
_TERMINAL_ESCAPE_RE = re.compile(
    r"\x1b\[[0-?]*[ -/]*[@-~]"
    r"|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)?"
    r"|\x1b[PX^_][^\x1b]*(?:\x1b\\)?"
    r"|\x1b[@-Z\\-_]"
    r"|\x9b[0-?]*[ -/]*[@-~]"
    r"|\x9d[^\x07\x9c]*(?:\x07|\x9c)?"
)
_TERMINAL_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f-\x9f\u200e\u200f\u061c\u202a-\u202e\u2066-\u2069]")


def _sanitize_terminal_text(text: str) -> str:
    """Strip ANSI/OSC escape sequences, C0/C1 controls, and bidi overrides for terminal output."""
    cleaned = _TERMINAL_ESCAPE_RE.sub("", text)
    cleaned = cleaned.replace("\r\n", " ").replace("\n", " ").replace("\r", " ").replace("\t", " ")
    return _TERMINAL_CONTROL_RE.sub("", cleaned)


# Note: .tsv is intentionally omitted so datagrunt convert never silently writes commas into a .tsv file.
_TABULAR_EXT_TO_FORMAT: dict[str, str] = {
    ".csv": "csv",
    ".xlsx": "excel",
    ".json": "json",
    ".jsonl": "jsonl",
    ".ndjson": "jsonl",
    ".parquet": "parquet",
}

_PDF_EXT_TO_FORMAT: dict[str, str] = {
    ".json": "json",
    ".jsonl": "jsonl",
    ".ndjson": "jsonl",
    ".md": "markdown",
    ".markdown": "markdown",
    ".parquet": "parquet",
    ".csv": "csv",
}

_CLI_DOMAIN_ERRORS = (
    DatagruntMCPError,
    DatagruntPDFError,
    RationalizationError,
    ValueError,
    TypeError,
    FileNotFoundError,
    OSError,
    RuntimeError,
)


def _handle_cli_error(exc: Exception, err: TextIO, *, extra_hint: str | None = None) -> int:
    msg = _sanitize_terminal_text(str(exc))
    if isinstance(exc, ImportError):
        if extra_hint and "uv pip install" not in msg:
            err.write(f"Error: {msg}. Install with: {extra_hint}\n")
        else:
            err.write(f"Error: {msg}\n")
        return 2
    err.write(f"Error: {msg}\n")
    return 1


def _parse_sheet_arg(raw: str | None) -> str | int | None:
    if raw is None:
        return None
    if raw.isdigit():
        return int(raw)
    return raw


def _validate_row_limit(name: str, value: int, err: TextIO) -> bool:
    if value < 1 or value > MAX_ALLOWED_ROWS:
        err.write(f"Error: {name} must be between 1 and {MAX_ALLOWED_ROWS}, got {value}.\n")
        return False
    return True


def _warn_if_truncated(res: Mapping[str, Any], err: TextIO, *, unit: str = "rows") -> None:
    if res.get("truncated"):
        err.write(f"Warning: output truncated (showing partial {unit}; refine query or adjust limit).\n")


def _resolve_output_path(raw: str) -> Path:
    """Validate and resolve only the parent directory of an output path, refusing symlinks and invalid names."""
    validated = validate_export_filename(raw, raw, param_name="output path")
    expanded = Path(validated).expanduser()
    if expanded.name in ("", ".", ".."):
        raise ValueError(f"Output path must name a file or target, not {raw!r}")
    if expanded.is_symlink():
        raise ValueError(f"Refusing to write to symlink destination: {expanded}")
    parent = expanded.parent.resolve()
    target = parent / expanded.name
    if target.is_symlink():
        raise ValueError(f"Refusing to write to symlink destination: {target}")
    return target


def _resolve_cache_dir(raw: str) -> Path:
    """Validate ``--cache-dir`` and refuse URI schemes, symlinks, or non-directory paths."""
    if not raw or not raw.strip():
        raise ValueError(f"--cache-dir must not be empty: {raw!r}")
    if "\x00" in raw:
        raise ValueError("--cache-dir must not contain NUL bytes.")
    if re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", raw.lstrip()):
        raise ValueError(f"--cache-dir must be a local filesystem path, not a URI: {raw!r}")
    expanded = Path(raw).expanduser()
    if expanded.is_symlink():
        raise ValueError(f"Refusing to use symlink as --cache-dir: {expanded}")
    parent = expanded.parent.resolve()
    target = parent / expanded.name if expanded.name else expanded.resolve()
    if target.is_symlink():
        raise ValueError(f"Refusing to use symlink as --cache-dir: {target}")
    if target.exists() and not target.is_dir():
        raise ValueError(f"--cache-dir exists and is not a directory: {target}")
    return target


def _local_config_and_sandbox(
    *paths: str | Path,
    allow_writes: bool = False,
    max_rows: int = 1000,
    max_chars: int = _CLI_DEFAULT_MAX_CHARS,
    max_file_bytes: int = _CLI_DEFAULT_MAX_FILE_BYTES,
    enable_pdf: bool = True,
) -> tuple[MCPServerConfig, PathSandbox]:
    roots: list[Path] = []
    seen: set[Path] = set()
    for p in paths:
        raw_p = Path(p).expanduser()
        # Never dereference a symlink final component; anchor on existing directory/parent.
        root = raw_p.resolve() if (raw_p.is_dir() and not raw_p.is_symlink()) else raw_p.parent.resolve()
        while not root.exists() and root != root.parent:
            root = root.parent
        if root not in seen:
            seen.add(root)
            roots.append(root)
    if not roots:
        roots.append(Path.cwd().resolve())
    cfg = MCPServerConfig(
        roots=tuple(roots),
        allow_writes=allow_writes,
        max_rows=min(max(1, max_rows), MAX_ALLOWED_ROWS),
        max_chars=min(max(1000, max_chars), MAX_ALLOWED_CHARS),
        max_file_bytes=max(1, max_file_bytes),
        enable_pdf=enable_pdf,
    )
    return cfg, PathSandbox(cfg)


def _format_cell(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (dict, list)):
        text = _sanitize_terminal_text(json.dumps(val, ensure_ascii=False))
    else:
        text = _sanitize_terminal_text(str(val))
    if len(text) > 80:
        return text[:77] + "..."
    return text


def _render_table(columns: Sequence[str], rows: Sequence[Mapping[str, Any]]) -> str:
    if not columns:
        return "(empty)\n"
    safe_cols = [_sanitize_terminal_text(str(col)) for col in columns]
    str_rows = [[_format_cell(row.get(col)) for col in columns] for row in rows]
    widths = [len(col) for col in safe_cols]
    for r in str_rows:
        for idx, cell in enumerate(r):
            if len(cell) > widths[idx]:
                widths[idx] = len(cell)
    header = " | ".join(safe_cols[i].ljust(widths[i]) for i in range(len(safe_cols)))
    sep = "-+-".join("-" * w for w in widths)
    lines = [header, sep]
    for r in str_rows:
        lines.append(" | ".join(r[i].ljust(widths[i]) for i in range(len(columns))))
    return "\n".join(lines) + "\n"


def _render_tabular_output(
    columns: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
    *,
    fmt: str,
    full_payload: Mapping[str, Any] | None = None,
) -> str:
    if fmt == "json":
        obj = full_payload if full_payload is not None else {"columns": list(columns), "rows": list(rows)}
        return json.dumps(obj, indent=2, ensure_ascii=False) + "\n"
    if fmt == "jsonl":
        return "".join(json.dumps(dict(row), ensure_ascii=False) + "\n" for row in rows)
    if fmt == "csv":
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=list(columns), extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in columns})
        return buf.getvalue()
    return _render_table(columns, rows)


def _format_inspect_human(info: Mapping[str, Any]) -> str:
    lines = [
        f"Path:      {_sanitize_terminal_text(str(info.get('path')))}",
        f"Format:    {_sanitize_terminal_text(str(info.get('format')))}",
    ]
    if info.get("size_bytes") is not None:
        lines.append(f"Size:      {info['size_bytes']} bytes")
    if info.get("delimiter") is not None:
        lines.append(f"Delimiter: {info['delimiter']!r}")
    if info.get("sheets") is not None:
        lines.append(f"Sheets:    {', '.join(_sanitize_terminal_text(str(s)) for s in info['sheets'])}")
        if info.get("selected_sheet") is not None:
            lines.append(f"Selected:  {_sanitize_terminal_text(str(info['selected_sheet']))}")
    if info.get("row_count") is not None:
        lines.append(f"Rows:      {info['row_count']}")
    if info.get("page_count") is not None:
        lines.append(f"Pages:     {info['page_count']}")
    if info.get("element_count") is not None:
        lines.append(f"Elements:  {info['element_count']} (hidden: {info.get('hidden_element_count', 0)})")
    if info.get("columns"):
        cols = info["columns"]
        lines.append(f"Columns ({len(cols)}): {', '.join(_sanitize_terminal_text(str(c)) for c in cols)}")
    if info.get("db_table"):
        lines.append(f"SQL table: data (or {_sanitize_terminal_text(str(info['db_table']))})")
    return "\n".join(lines) + "\n"


def _publish_staged_file(tmp: Path, target: Path, *, overwrite: bool) -> None:
    """Publish ``tmp`` to ``target`` without TOCTOU overwrite or symlink following."""
    if not overwrite:
        if hasattr(os, "link"):
            try:
                os.link(tmp, target)
            except FileExistsError:
                raise ValueError(f"Output file already exists: {target} (pass --overwrite to replace).") from None
            except OSError as exc:
                if exc.errno not in (errno.EPERM, errno.EXDEV, getattr(errno, "ENOTSUP", -1)):
                    raise
                # Fallback on filesystems without hard links: re-check and open O_EXCL.
                data = tmp.read_bytes()
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
                try:
                    fd = os.open(str(target), flags, 0o644)
                except FileExistsError:
                    raise ValueError(f"Output file already exists: {target} (pass --overwrite to replace).") from None
                try:
                    view = memoryview(data)
                    written = 0
                    while written < len(view):
                        written += os.write(fd, view[written:])
                    os.fsync(fd)
                finally:
                    os.close(fd)
            finally:
                tmp.unlink(missing_ok=True)
            return
        # Platforms without os.link
        data = tmp.read_bytes()
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(str(target), flags, 0o644)
        except FileExistsError:
            raise ValueError(f"Output file already exists: {target} (pass --overwrite to replace).") from None
        finally:
            tmp.unlink(missing_ok=True)
        try:
            view = memoryview(data)
            written = 0
            while written < len(view):
                written += os.write(fd, view[written:])
            os.fsync(fd)
        finally:
            os.close(fd)
        return

    if target.is_symlink():
        raise ValueError(f"Refusing to write to symlink destination: {target}")
    os.replace(tmp, target)


def _write_output(text: str, *, out_path: str | None, out_stream: TextIO, overwrite: bool = False) -> None:
    if not out_path:
        out_stream.write(text)
        out_stream.flush()
        return

    target = _resolve_output_path(out_path)
    existing_mode: int | None = None
    if target.exists():
        if not overwrite:
            raise ValueError(f"Output file already exists: {target} (pass --overwrite to replace).")
        if target.is_dir():
            raise ValueError(f"Output path is a directory: {target}")
        if os.name == "posix":
            existing_mode = stat.S_IMODE(target.lstat().st_mode)

    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f".{target.name}.{secrets.token_hex(8)}.tmp"
    encoded = text.encode("utf-8")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    create_mode = existing_mode if existing_mode is not None else 0o644
    fd = os.open(str(tmp), flags, create_mode)
    try:
        if os.name == "posix" and existing_mode is not None:
            os.fchmod(fd, existing_mode)
        view = memoryview(encoded)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        tmp.unlink(missing_ok=True)
        raise
    else:
        os.close(fd)

    try:
        _publish_staged_file(tmp, target, overwrite=overwrite)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


# ---------------------------------------------------------------------------
# datagrunt inspect
# ---------------------------------------------------------------------------


def main_inspect(
    argv: Sequence[str],
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    del stdin
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    parser = argparse.ArgumentParser(
        prog="datagrunt inspect",
        description="Inspect CSV, TSV, Excel, Parquet, PDF, or PDF bundle metadata and schema.",
    )
    parser.add_argument("path", help="Path to CSV, TSV, Excel, Parquet, PDF file, or PDF bundle directory.")
    parser.add_argument("--sheet", default=None, help="Excel sheet name or 0-based index.")
    parser.add_argument("--lenient", action="store_true", help="Enable lenient CSV parsing for ragged rows.")
    parser.add_argument(
        "--ocr",
        choices=("auto", "always", "never"),
        default="auto",
        help="OCR routing mode for PDFs (default: auto).",
    )
    parser.add_argument("--json", dest="json_output", action="store_true", help="Emit metadata as JSON.")
    args = parser.parse_args(list(argv))

    try:
        target = Path(args.path).expanduser().resolve()
        cfg, sandbox = _local_config_and_sandbox(target)
        info = inspect_file(
            cfg,
            sandbox,
            str(target),
            sheet=_parse_sheet_arg(args.sheet),
            lenient=bool(args.lenient),
            pdf_ocr=args.ocr,
        )
    except (ImportError, *_CLI_DOMAIN_ERRORS) as exc:
        return _handle_cli_error(exc, err, extra_hint='uv pip install "datagrunt[pdf]"')

    if args.json_output:
        out.write(json.dumps(info, indent=2, ensure_ascii=False) + "\n")
    else:
        out.write(_format_inspect_human(info))
    out.flush()
    return 0


# ---------------------------------------------------------------------------
# datagrunt sample
# ---------------------------------------------------------------------------


def main_sample(
    argv: Sequence[str],
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    del stdin
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    parser = argparse.ArgumentParser(
        prog="datagrunt sample",
        description="Preview bounded rows from a CSV, TSV, Excel, Parquet, or PDF element table.",
    )
    parser.add_argument("path", help="Path to CSV, TSV, Excel, Parquet, PDF file, or PDF bundle directory.")
    parser.add_argument("-n", "--rows", type=int, default=20, help="Number of rows to preview (default: 20).")
    parser.add_argument("--offset", type=int, default=0, help="Row offset for pagination (default: 0).")
    parser.add_argument("--columns", default=None, help="Comma-separated list of column names to select.")
    parser.add_argument("--sheet", default=None, help="Excel sheet name or 0-based index.")
    parser.add_argument("--normalize-columns", action="store_true", help="Normalize column names.")
    parser.add_argument("--lenient", action="store_true", help="Enable lenient CSV parsing.")
    parser.add_argument(
        "--format",
        choices=("table", "json", "jsonl", "csv"),
        default="table",
        help="Output format (default: table).",
    )
    args = parser.parse_args(list(argv))

    if not _validate_row_limit("--rows", args.rows, err):
        return 2

    cols = [c.strip() for c in args.columns.split(",") if c.strip()] if args.columns else None
    try:
        target = Path(args.path).expanduser().resolve()
        cfg, sandbox = _local_config_and_sandbox(target, max_rows=args.rows)
        res = read_sample(
            cfg,
            sandbox,
            str(target),
            n_rows=args.rows,
            offset=args.offset,
            columns=cols,
            sheet=_parse_sheet_arg(args.sheet),
            normalize_columns=bool(args.normalize_columns),
            lenient=bool(args.lenient),
        )
    except (ImportError, *_CLI_DOMAIN_ERRORS) as exc:
        return _handle_cli_error(exc, err, extra_hint='uv pip install "datagrunt[pdf]"')

    _warn_if_truncated(res, err, unit="rows")
    rendered = _render_tabular_output(res["columns"], res["rows"], fmt=args.format, full_payload=res)
    out.write(rendered)
    out.flush()
    return 0


# ---------------------------------------------------------------------------
# datagrunt query
# ---------------------------------------------------------------------------


def main_query(
    argv: Sequence[str],
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    in_stream = stdin if stdin is not None else sys.stdin
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    parser = argparse.ArgumentParser(
        prog="datagrunt query",
        description="Run read-only DuckDB SQL over a CSV, TSV, Excel, Parquet, or PDF file (table name: data).",
    )
    parser.add_argument("path", help="Path to CSV, TSV, Excel, Parquet, PDF file, or PDF bundle directory.")
    parser.add_argument("sql", help="Read-only SQL query referencing table 'data' (pass '-' to read SQL from stdin).")
    parser.add_argument(
        "--limit",
        type=int,
        default=1000,
        help=f"Maximum rows to return (1..{MAX_ALLOWED_ROWS}, default: 1000).",
    )
    parser.add_argument("--sheet", default=None, help="Excel sheet name or 0-based index.")
    parser.add_argument("--normalize-columns", action="store_true", help="Normalize column names before querying.")
    parser.add_argument("--lenient", action="store_true", help="Enable lenient CSV parsing.")
    parser.add_argument("--ocr", choices=("auto", "always", "never"), default="auto", help="PDF OCR mode.")
    parser.add_argument(
        "--format",
        choices=("table", "json", "jsonl", "csv"),
        default="table",
        help="Output format (default: table).",
    )
    parser.add_argument("-o", "--output", default=None, help="Optional file path to write query output.")
    parser.add_argument("--overwrite", action="store_true", help="Allow overwriting an existing --output file.")
    args = parser.parse_args(list(argv))

    if not _validate_row_limit("--limit", args.limit, err):
        return 2

    if args.sql == "-":
        raw_sql = in_stream.read(_CLI_MAX_STDIN_SQL_CHARS + 1)
        if len(raw_sql) > _CLI_MAX_STDIN_SQL_CHARS:
            err.write(f"Error: SQL query from stdin exceeds maximum size ({_CLI_MAX_STDIN_SQL_CHARS} characters).\n")
            return 2
        sql_text = raw_sql.strip()
    else:
        sql_text = args.sql
    if not sql_text:
        err.write("Error: SQL query must not be empty.\n")
        return 2

    try:
        target = Path(args.path).expanduser().resolve()
        cfg, sandbox = _local_config_and_sandbox(target, max_rows=args.limit)
        res = query_file(
            cfg,
            sandbox,
            str(target),
            sql_text,
            max_rows=args.limit,
            sheet=_parse_sheet_arg(args.sheet),
            normalize_columns=bool(args.normalize_columns),
            lenient=bool(args.lenient),
            pdf_ocr=args.ocr,
        )
        _warn_if_truncated(res, err, unit="rows")
        rendered = _render_tabular_output(res["columns"], res["rows"], fmt=args.format, full_payload=res)
        _write_output(rendered, out_path=args.output, out_stream=out, overwrite=bool(args.overwrite))
    except (ImportError, *_CLI_DOMAIN_ERRORS) as exc:
        return _handle_cli_error(exc, err, extra_hint='uv pip install "datagrunt[pdf]"')

    return 0


# ---------------------------------------------------------------------------
# datagrunt convert
# ---------------------------------------------------------------------------


def main_convert(
    argv: Sequence[str],
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    del stdin
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    parser = argparse.ArgumentParser(
        prog="datagrunt convert",
        description="Convert a CSV, TSV, Excel, or Parquet file to CSV, Excel, JSON, JSONL, or Parquet.",
    )
    parser.add_argument("input", help="Source CSV, TSV, Excel, or Parquet file path.")
    parser.add_argument("output", help="Destination output file path.")
    parser.add_argument(
        "--format",
        choices=sorted(TABULAR_EXPORT_FORMATS),
        default=None,
        help="Target format (inferred from output extension if omitted).",
    )
    parser.add_argument("--sheet", default=None, help="Excel sheet name or 0-based index.")
    parser.add_argument("--all-sheets", action="store_true", help="Export all sheets from an Excel workbook.")
    parser.add_argument("--normalize-columns", action="store_true", help="Normalize column names on export.")
    parser.add_argument("--lenient", action="store_true", help="Enable lenient CSV parsing.")
    parser.add_argument("--overwrite", action="store_true", help="Allow overwriting an existing output file.")
    parser.add_argument("--json", dest="json_output", action="store_true", help="Emit conversion metadata as JSON.")
    args = parser.parse_args(list(argv))

    try:
        in_path = Path(args.input).expanduser().resolve()
        out_path = _resolve_output_path(args.output)
    except ValueError as exc:
        err.write(f"Error: {exc}\n")
        return 1

    fmt = args.format or _TABULAR_EXT_TO_FORMAT.get(out_path.suffix.lower())
    if not fmt:
        err.write(
            f"Error: could not infer output format from {out_path.name!r}; "
            f"pass --format ({', '.join(sorted(TABULAR_EXPORT_FORMATS))}).\n"
        )
        return 2

    try:
        cfg, sandbox = _local_config_and_sandbox(in_path, out_path, allow_writes=True)
        res = convert_file(
            cfg,
            sandbox,
            str(in_path),
            str(out_path),
            fmt,
            sheet=_parse_sheet_arg(args.sheet),
            all_sheets=bool(args.all_sheets),
            normalize_columns=bool(args.normalize_columns),
            lenient=bool(args.lenient),
            overwrite=bool(args.overwrite),
        )
    except (ImportError, *_CLI_DOMAIN_ERRORS) as exc:
        return _handle_cli_error(exc, err)

    if args.json_output:
        out.write(json.dumps(res, indent=2, ensure_ascii=False) + "\n")
    else:
        written = ", ".join(_sanitize_terminal_text(str(p)) for p in res.get("output_paths", [res.get("output_path")]))
        out.write(
            f"Converted {_sanitize_terminal_text(str(res['source_format']))} -> "
            f"{_sanitize_terminal_text(str(res['output_format']))}: {written}\n"
        )
    out.flush()
    return 0


# ---------------------------------------------------------------------------
# datagrunt pdf
# ---------------------------------------------------------------------------


def _build_pdf_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="datagrunt pdf",
        description="Deterministic PDF extraction, Markdown rendering, export, bundles, and corpora (requires [pdf]).",
    )
    sub = parser.add_subparsers(dest="action", required=True)

    p_md = sub.add_parser("markdown", help="Render a PDF or verified bundle to Markdown.")
    p_md.add_argument("path", help="Path to PDF file or bundle directory.")
    p_md.add_argument("--page-start", type=int, default=None, help="First 1-based page number.")
    p_md.add_argument("--page-end", type=int, default=None, help="Last 1-based page number.")
    p_md.add_argument("--include-hidden", action="store_true", help="Include hidden text behind comments.")
    p_md.add_argument("--ocr", choices=("auto", "always", "never"), default="auto", help="OCR mode.")
    p_md.add_argument("-o", "--output", default=None, help="Optional file path to write Markdown.")
    p_md.add_argument("--overwrite", action="store_true", help="Allow overwriting an existing --output file.")
    p_md.add_argument("--json", dest="json_output", action="store_true", help="Emit JSON response.")

    p_el = sub.add_parser("elements", help="Extract typed document elements from a PDF or bundle.")
    p_el.add_argument("path", help="Path to PDF file or bundle directory.")
    p_el.add_argument(
        "--kind",
        choices=("heading", "paragraph", "key_value", "table", "list", "figure"),
        default=None,
        help="Filter to a single element kind.",
    )
    p_el.add_argument("--page-start", type=int, default=None, help="First 1-based page number.")
    p_el.add_argument("--page-end", type=int, default=None, help="Last 1-based page number.")
    p_el.add_argument("--include-hidden", action="store_true", help="Include hidden elements.")
    p_el.add_argument(
        "--limit",
        type=int,
        default=200,
        help=f"Maximum elements to return (1..{MAX_ALLOWED_ROWS}, default: 200).",
    )
    p_el.add_argument("--offset", type=int, default=0, help="Element offset (default: 0).")
    p_el.add_argument("--ocr", choices=("auto", "always", "never"), default="auto", help="OCR mode.")
    p_el.add_argument(
        "--format",
        choices=("json", "jsonl", "table"),
        default="json",
        help="Output format (default: json).",
    )

    p_exp = sub.add_parser("export", help="Export a PDF to JSON, JSONL, Markdown, Parquet, CSV, or bundle.")
    p_exp.add_argument("input", help="Source PDF or bundle path.")
    p_exp.add_argument("output", help="Destination file or bundle directory path.")
    p_exp.add_argument(
        "--format",
        choices=sorted(PDF_EXPORT_FORMATS),
        default=None,
        help="Export format (inferred from output suffix, or 'bundle' if output has no suffix).",
    )
    p_exp.add_argument("--include-hidden", action="store_true", help="Include hidden elements in Markdown.")
    p_exp.add_argument("--ocr", choices=("auto", "always", "never"), default="auto", help="OCR mode.")
    p_exp.add_argument("--overwrite", action="store_true", help="Overwrite existing destination.")
    p_exp.add_argument("--json", dest="json_output", action="store_true", help="Emit metadata as JSON.")

    p_corp = sub.add_parser("corpus", help="Extract a directory or list of PDFs into a verified corpus.")
    p_corp.add_argument("inputs", nargs="+", help="PDF files or directories to extract.")
    p_corp.add_argument("-o", "--output", required=True, help="Output corpus directory.")
    p_corp.add_argument("--max-workers", type=int, default=1, help="Parallel worker processes (default: 1).")
    p_corp.add_argument(
        "--render-pages",
        choices=("vision_only", "all", "none"),
        default="vision_only",
        help="Page image rendering mode (default: vision_only).",
    )
    p_corp.add_argument("--ocr", choices=("auto", "always", "never"), default="auto", help="OCR mode.")
    p_corp.add_argument("--strict", action="store_true", help="Fail on any corrupt PDF instead of isolating.")
    p_corp.add_argument("--json", dest="json_output", action="store_true", help="Emit manifest summary as JSON.")

    p_ic = sub.add_parser("inspect-corpus", help="Inspect a verified PDF corpus manifest directory.")
    p_ic.add_argument("path", help="Corpus directory or corpus_manifest.json path.")
    p_ic.add_argument("--json", dest="json_output", action="store_true", help="Emit manifest info as JSON.")

    return parser


def main_pdf(
    argv: Sequence[str],
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    del stdin
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    parser = _build_pdf_parser()
    args = parser.parse_args(list(argv))

    try:
        if args.action == "markdown":
            target = Path(args.path).expanduser().resolve()
            cfg, sandbox = _local_config_and_sandbox(target)
            res = pdf_to_markdown(
                cfg,
                sandbox,
                str(target),
                page_start=args.page_start,
                page_end=args.page_end,
                include_hidden=bool(args.include_hidden),
                ocr=args.ocr,
            )
            _warn_if_truncated(res, err, unit="characters")
            rendered = (
                json.dumps(res, indent=2, ensure_ascii=False) + "\n"
                if args.json_output
                else res["markdown"] + ("\n" if res["markdown"] and not res["markdown"].endswith("\n") else "")
            )
            _write_output(rendered, out_path=args.output, out_stream=out, overwrite=bool(args.overwrite))
            return 0

        if args.action == "elements":
            if not _validate_row_limit("--limit", args.limit, err):
                return 2
            target = Path(args.path).expanduser().resolve()
            cfg, sandbox = _local_config_and_sandbox(target, max_rows=args.limit)
            res = pdf_extract_elements(
                cfg,
                sandbox,
                str(target),
                kind=args.kind,
                page_start=args.page_start,
                page_end=args.page_end,
                include_hidden=bool(args.include_hidden),
                limit=args.limit,
                offset=args.offset,
                ocr=args.ocr,
            )
            _warn_if_truncated(res, err, unit="elements")
            elems = res["elements"]
            if args.format == "jsonl":
                out.write("".join(json.dumps(el, ensure_ascii=False) + "\n" for el in elems))
            elif args.format == "table":
                out.write(_render_table(["page_number", "kind", "element_id", "text"], elems))
            else:
                out.write(json.dumps(res, indent=2, ensure_ascii=False) + "\n")
            out.flush()
            return 0

        if args.action == "export":
            in_path = Path(args.input).expanduser().resolve()
            out_path = _resolve_output_path(args.output)
            suffix = out_path.suffix.lower()
            if args.format:
                fmt = args.format
            elif not suffix:
                fmt = "bundle"
            else:
                inferred = _PDF_EXT_TO_FORMAT.get(suffix)
                if not inferred:
                    err.write(
                        f"Error: could not infer PDF export format from {out_path.name!r}; "
                        f"pass --format ({', '.join(sorted(PDF_EXPORT_FORMATS))}).\n"
                    )
                    return 2
                fmt = inferred
            cfg, sandbox = _local_config_and_sandbox(in_path, out_path, allow_writes=True)
            res = pdf_export(
                cfg,
                sandbox,
                str(in_path),
                str(out_path),
                fmt,
                include_hidden=bool(args.include_hidden),
                ocr=args.ocr,
                overwrite=bool(args.overwrite),
            )
            if args.json_output:
                out.write(json.dumps(res, indent=2, ensure_ascii=False) + "\n")
            else:
                out.write(
                    f"Exported PDF -> {_sanitize_terminal_text(str(res['output_format']))}: "
                    f"{_sanitize_terminal_text(str(res['output_path']))}\n"
                )
            out.flush()
            return 0

        if args.action == "corpus":
            from datagrunt import extract_corpus

            render_arg: bool | Literal["vision_only"] = (
                "vision_only" if args.render_pages == "vision_only" else (args.render_pages == "all")
            )
            in_paths = [Path(p).expanduser().resolve() for p in args.inputs]
            source: Path | list[Path] = in_paths[0] if len(in_paths) == 1 else in_paths
            out_dir = _resolve_output_path(args.output)
            manifest = extract_corpus(
                source,
                out_dir,
                max_workers=args.max_workers,
                render_pages=render_arg,
                ocr=args.ocr,
                strict=bool(args.strict),
            )
            summary = {
                "output_dir": str(out_dir),
                "document_count": len(manifest.entries),
                "failure_count": len(manifest.failures),
                "documents": [d.doc_id for d in manifest.entries],
            }
            if args.json_output:
                out.write(json.dumps(summary, indent=2, ensure_ascii=False) + "\n")
            else:
                out.write(
                    f"Extracted corpus: {summary['document_count']} document(s), "
                    f"{summary['failure_count']} failure(s) -> {_sanitize_terminal_text(str(summary['output_dir']))}\n"
                )
            out.flush()
            return 0

        if args.action == "inspect-corpus":
            target = Path(args.path).expanduser().resolve()
            cfg, sandbox = _local_config_and_sandbox(target)
            res = pdf_inspect_corpus(cfg, sandbox, str(target))
            _warn_if_truncated(res, err, unit="corpus entries")
            if args.json_output:
                out.write(json.dumps(res, indent=2, ensure_ascii=False) + "\n")
            else:
                corpus_dir = _sanitize_terminal_text(str(res.get("corpus_dir")))
                out.write(
                    f"Corpus: {corpus_dir} | documents={res.get('entry_count')} failures={res.get('failure_count')}\n"
                )
            out.flush()
            return 0
    except (ImportError, *_CLI_DOMAIN_ERRORS) as exc:
        return _handle_cli_error(exc, err, extra_hint='uv pip install "datagrunt[pdf]"')

    return 2  # pragma: no cover


# ---------------------------------------------------------------------------
# datagrunt rationalize
# ---------------------------------------------------------------------------


def _load_schema_class(spec: str) -> type[Any]:
    """Load a Pydantic ``BaseModel`` subclass from ``pkg.mod:Class`` or ``path/to/file.py:Class``.

    Security:
        Loading a schema executes the referenced Python module or ``.py`` file
        in the current interpreter process. Only pass trusted operator-authored
        schema modules or ``.py`` files; non-``.py`` filesystem paths are
        rejected.
    """
    try:
        from pydantic import BaseModel
    except ImportError as exc:
        raise ImportError(
            "datagrunt rationalize needs the [rationalize] extra (pydantic is missing). "
            'Install with: uv pip install "datagrunt[pdf,rationalize]"',
            name="pydantic",
        ) from exc

    if ":" not in spec:
        raise ValueError(f"--schema must be 'module.path:ClassName' or 'file.py:ClassName', got {spec!r}")
    source, class_name = spec.rsplit(":", 1)
    source = source.strip()
    class_name = class_name.strip()
    if not source or not class_name:
        raise ValueError(f"--schema must be 'module.path:ClassName' or 'file.py:ClassName', got {spec!r}")

    source_path = Path(source)
    if source.endswith(".py"):
        resolved = source_path.expanduser().resolve()
        validate_regular_file(resolved, missing_message=f"Schema file not found: {resolved}")
        mod_name = f"_datagrunt_cli_schema_{secrets.token_hex(6)}"
        mod_spec = importlib.util.spec_from_file_location(mod_name, resolved)
        if mod_spec is None or mod_spec.loader is None:
            raise ImportError(f"Could not load Python module from {resolved}")
        module = importlib.util.module_from_spec(mod_spec)
        # Register in sys.modules before exec so Pydantic resolves forward references / annotations.
        sys.modules[mod_name] = module
        try:
            mod_spec.loader.exec_module(module)
        except BaseException:
            sys.modules.pop(mod_name, None)
            raise
    else:
        if "/" in source or "\\" in source or source_path.exists():
            raise ValueError(
                f"--schema file path must have a '.py' suffix (got {source!r}); "
                "pass a '.py' file path or an importable Python module name."
            )
        if not all(part.isidentifier() for part in source.split(".")):
            raise ValueError(f"--schema module name must be a valid dotted Python identifier, got {source!r}")
        module = importlib.import_module(source)

    cls = getattr(module, class_name, None)
    if not isinstance(cls, type) or not issubclass(cls, BaseModel):
        raise ValueError(f"Schema {spec!r} must resolve to a pydantic.BaseModel subclass.")
    cls.model_rebuild(_types_namespace=vars(module))
    return cls


def _resolve_rationalize_models(
    model_specs: Sequence[str],
    *,
    vertex_project: str | None,
    vertex_location: str | None,
    vertex_express: bool,
) -> list[Any]:
    use_vertex = bool(vertex_project) or vertex_express
    if not use_vertex:
        return list(model_specs)

    from datagrunt._llm import parse_model_string
    from datagrunt._llm._vertex_auth import build_vertex_auth, build_vertex_target
    from datagrunt.rationalization import AnthropicProvider, GeminiProvider

    parsed_list = [parse_model_string(raw) for raw in model_specs]
    for parsed in parsed_list:
        if parsed.kind not in ("gemini", "anthropic"):
            raise ValueError(
                f"--vertex-project / --vertex-express only applies to 'gemini:<model>' or 'anthropic:<model>', "
                f"got {parsed.kind!r}."
            )
        if parsed.kind == "anthropic" and vertex_express:
            raise ValueError("--vertex-express is only supported for gemini:<model>, not anthropic:<model>.")

    target = build_vertex_target(project=vertex_project, location=vertex_location, express=vertex_express)
    auth = build_vertex_auth(express=vertex_express)
    resolved: list[Any] = []
    for parsed in parsed_list:
        if parsed.kind == "gemini":
            if vertex_express:
                resolved.append(GeminiProvider.google_cloud_express(parsed.model, auth=auth))
            else:
                assert target.project is not None and target.location is not None
                resolved.append(
                    GeminiProvider.google_cloud(
                        parsed.model, project=target.project, location=target.location, auth=auth
                    )
                )
        else:
            assert target.project is not None and target.location is not None
            resolved.append(
                AnthropicProvider.google_cloud(
                    parsed.model, project=target.project, location=target.location, auth=auth
                )
            )
    return resolved


def main_rationalize(
    argv: Sequence[str],
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    del stdin
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    parser = argparse.ArgumentParser(
        prog="datagrunt rationalize",
        description=(
            "Schema-driven PDF extraction and grounding via datagrunt.rationalize() (requires [pdf,rationalize])."
        ),
    )
    parser.add_argument("target", help="Path to PDF file, verified bundle directory, or corpus directory.")
    parser.add_argument(
        "--schema",
        required=True,
        help=(
            "Pydantic BaseModel subclass as 'module.path:ClassName' or 'path/to/schema.py:ClassName' "
            "(executes trusted Python code)."
        ),
    )
    parser.add_argument("--prompt", required=True, help="Extraction instruction prompt.")
    parser.add_argument(
        "--model",
        action="append",
        required=True,
        help="Model spec (repeatable for multi-family consensus, e.g. gemini:gemini-4-hydrogen).",
    )
    parser.add_argument("--min-families", type=int, default=1, help="Minimum agreeing model families (default: 1).")
    parser.add_argument("-o", "--out", default=None, help="Write full provenance JSONL to this path.")
    parser.add_argument("--overwrite", action="store_true", help="Allow overwriting an existing --out file.")
    parser.add_argument("--cache-dir", default=None, help="Optional on-disk response cache directory.")
    parser.add_argument(
        "--vertex-project",
        default=None,
        help=(
            "Optional GCP project to route gemini:/anthropic: models through Vertex AI. Env: DATAGRUNT_VERTEX_PROJECT."
        ),
    )
    parser.add_argument(
        "--vertex-location",
        default=os.environ.get("DATAGRUNT_VERTEX_LOCATION") or "global",
        help="Vertex AI location (default: global). Env: DATAGRUNT_VERTEX_LOCATION.",
    )
    parser.add_argument("--vertex-express", action="store_true", help="Use Vertex AI Express mode for Gemini.")
    parser.add_argument("--no-multimodal", action="store_true", help="Disable multimodal page PNG attachment.")
    parser.add_argument("--json", dest="json_output", action="store_true", help="Emit JSON summary and records.")
    args = parser.parse_args(list(argv))

    explicit_project = args.vertex_project
    env_project = os.environ.get("DATAGRUNT_VERTEX_PROJECT")
    express = bool(args.vertex_express)
    effective_project = explicit_project if express else (explicit_project or env_project)

    try:
        from datagrunt import rationalize

        out_target: Path | None = None
        if args.out:
            out_target = _resolve_output_path(args.out)
            if out_target.exists():
                if not args.overwrite:
                    raise ValueError(f"Output file already exists: {out_target} (pass --overwrite to replace).")
                if out_target.is_dir():
                    raise ValueError(f"Output path is a directory: {out_target}")

        cache_dir: Path | None = _resolve_cache_dir(args.cache_dir) if args.cache_dir else None

        schema_cls = _load_schema_class(args.schema)
        models = _resolve_rationalize_models(
            args.model,
            vertex_project=effective_project,
            vertex_location=args.vertex_location,
            vertex_express=express,
        )
        result = rationalize(
            Path(args.target).expanduser().resolve(),
            schema=schema_cls,
            prompt=args.prompt,
            models=tuple(models),
            min_families=args.min_families,
            multimodal=not bool(args.no_multimodal),
            cache_dir=cache_dir,
        )
        if out_target is not None:
            out_target.parent.mkdir(parents=True, exist_ok=True)
            tmp = out_target.parent / f".{out_target.name}.{secrets.token_hex(8)}.tmp"
            try:
                result.to_jsonl(tmp)
                _publish_staged_file(tmp, out_target, overwrite=bool(args.overwrite))
            except BaseException:
                tmp.unlink(missing_ok=True)
                raise
    except (ImportError, *_CLI_DOMAIN_ERRORS) as exc:
        return _handle_cli_error(exc, err, extra_hint='uv pip install "datagrunt[pdf,rationalize]"')

    payload = {
        "record_count": len(result.records),
        "needs_review_count": len(result.needs_review),
        "records": [r.model_dump(mode="json") for r in result.records],
        "telemetry": result.telemetry.to_dict(),
    }
    if args.json_output or not args.out:
        out.write(json.dumps(payload, indent=2, ensure_ascii=False) + "\n")
    else:
        out.write(
            f"Rationalized {payload['record_count']} record(s) "
            f"({payload['needs_review_count']} needs_review) -> {_sanitize_terminal_text(str(args.out))}\n"
        )
    out.flush()
    return 0
