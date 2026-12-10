"""Pure deterministic tool handlers backed by datagrunt's CSV, Excel, Parquet, and PDF APIs.

Every function in this module:
- Enforces :class:`PathSandbox` containment before reading or writing any file.
- Runs SQL strictly through :func:`execute_readonly_sql` (single-statement
  read-only validation + locked-down DuckDB with ``enable_external_access=false``).
- Bounds returned rows and text length using :class:`MCPServerConfig`.
- Produces deterministic, JSON-serializable structured dictionaries.
- Contains zero LLM calls and never mutates data silently (preserve, not transform).
"""

from __future__ import annotations

import struct
import zipfile
import zlib
from pathlib import Path
from typing import Any, Literal

from datagrunt.mcp._cache import (
    file_fingerprint,
    get_arrow_table,
    get_pdf_document,
    put_arrow_table,
    put_pdf_document,
    sheet_cache_key,
)
from datagrunt.mcp._json import json_safe_value
from datagrunt.mcp.config import MAX_ALLOWED_OFFSET, MCPServerConfig
from datagrunt.mcp.exceptions import DatagruntMCPError, PathAccessError
from datagrunt.mcp.sandbox import PathSandbox, detect_format

__all__ = [
    "PDF_EXPORT_FORMATS",
    "TABULAR_EXPORT_FORMATS",
    "convert_file",
    "inspect_file",
    "list_files",
    "pdf_export",
    "pdf_extract_elements",
    "pdf_inspect_corpus",
    "pdf_to_markdown",
    "query_file",
    "read_sample",
    "server_info",
]

TABULAR_EXPORT_FORMATS = frozenset({"csv", "excel", "json", "jsonl", "parquet"})
PDF_EXPORT_FORMATS = frozenset({"json", "jsonl", "markdown", "parquet", "csv", "bundle"})
_TABULAR_FORMAT_SUFFIXES: dict[str, frozenset[str]] = {
    "csv": frozenset({".csv", ".tsv"}),
    "excel": frozenset({".xlsx"}),
    "json": frozenset({".json"}),
    "jsonl": frozenset({".jsonl", ".ndjson"}),
    "parquet": frozenset({".parquet"}),
}
_PDF_FORMAT_SUFFIXES: dict[str, frozenset[str]] = {
    "json": frozenset({".json"}),
    "jsonl": frozenset({".jsonl", ".ndjson"}),
    "markdown": frozenset({".md", ".markdown"}),
    "parquet": frozenset({".parquet"}),
    "csv": frozenset({".csv"}),
}
_ZIP_EXCEL_SUFFIXES = frozenset({".xlsx", ".xlsm", ".xlsb", ".xltx", ".xltm"})
_MAX_ZIP_ENTRIES = 10_000
_ZIP_STREAM_CHUNK_BYTES = 65_536
_ZIP_RATIO_THRESHOLD_BYTES = 10 * 1024 * 1024
_ZIP_MAX_COMPRESSION_RATIO = 100
_PDF_OCR_MODES = frozenset({"auto", "always", "never"})
_PDF_ELEMENT_KINDS = frozenset({"heading", "paragraph", "key_value", "table", "list", "figure"})
_SQL_ALIAS = "data"


def _verify_zip_excel_budget(resolved: Path, budget: int) -> None:
    """Verify ZIP-backed Excel archives (.xlsx/.xlsm/.xlsb/.xltx/.xltm) via bounded streaming."""
    compressed_size = max(1, resolved.stat().st_size)
    with resolved.open("rb") as raw_fp:
        try:
            zf = zipfile.ZipFile(raw_fp, "r")
        except zipfile.BadZipFile:
            return
        with zf:
            infos = zf.infolist()
            if len(infos) > _MAX_ZIP_ENTRIES:
                raise PathAccessError(
                    f"Uncompressed Excel archive entry count ({len(infos)}) exceeds safety limit ({_MAX_ZIP_ENTRIES})"
                )
            total_declared = sum(info.file_size for info in infos)
            if total_declared > budget:
                raise PathAccessError(
                    f"Uncompressed Excel archive size ({total_declared} bytes) exceeds max_file_bytes ({budget} bytes)"
                )
            # Detect overlapping ZIP entries (classic overlapping-entry zip bomb structure).
            data_entries = sorted(
                (info for info in infos if not info.is_dir() and info.compress_size > 0),
                key=lambda item: item.header_offset,
            )
            prev_end = -1
            for info in data_entries:
                if info.header_offset < prev_end:
                    raise PathAccessError("Uncompressed Excel archive contains overlapping ZIP entries")
                name_len = len(info.filename.encode("utf-8", errors="replace"))
                prev_end = info.header_offset + 30 + name_len + info.compress_size

            # Stream-verify actual decompressed bytes to defeat spoofed info.file_size/compress_size headers.
            actual_total = 0

            def _account_bytes(nbytes: int) -> None:
                nonlocal actual_total
                actual_total += nbytes
                if actual_total > budget:
                    raise PathAccessError(
                        f"Uncompressed Excel archive size (>{budget} bytes) exceeds max_file_bytes ({budget} bytes)"
                    )
                if (
                    actual_total > _ZIP_RATIO_THRESHOLD_BYTES
                    and actual_total > compressed_size * _ZIP_MAX_COMPRESSION_RATIO
                ):
                    raise PathAccessError(
                        f"Uncompressed Excel archive size ({actual_total} bytes) exceeds "
                        f"compression ratio safety limit ({_ZIP_MAX_COMPRESSION_RATIO}:1)"
                    )

            for info in infos:
                if info.is_dir():
                    continue
                if info.compress_type == zipfile.ZIP_STORED:
                    _account_bytes(max(info.file_size, info.compress_size))
                    continue
                if info.compress_type == zipfile.ZIP_DEFLATED:
                    raw_fp.seek(info.header_offset)
                    lhdr = raw_fp.read(30)
                    if len(lhdr) < 30 or lhdr[:4] != b"PK\x03\x04":
                        raise PathAccessError("Uncompressed Excel archive contains a malformed ZIP local header")
                    fname_len, extra_len = struct.unpack("<HH", lhdr[26:30])
                    data_offset = info.header_offset + 30 + fname_len + extra_len
                    raw_fp.seek(data_offset)
                    decomp = zlib.decompressobj(-zlib.MAX_WBITS)
                    remaining = max(0, compressed_size - data_offset)
                    try:
                        while not decomp.eof and remaining > 0:
                            comp_chunk = raw_fp.read(min(_ZIP_STREAM_CHUNK_BYTES, remaining))
                            if not comp_chunk:
                                break
                            remaining -= len(comp_chunk)
                            to_feed = comp_chunk
                            while to_feed:
                                max_out = min(_ZIP_STREAM_CHUNK_BYTES, budget - actual_total + 1)
                                out = decomp.decompress(to_feed, max_out)
                                if out:
                                    _account_bytes(len(out))
                                if decomp.eof:
                                    break
                                to_feed = decomp.unconsumed_tail
                        while True:
                            max_out = min(_ZIP_STREAM_CHUNK_BYTES, budget - actual_total + 1)
                            tail = decomp.flush(max_out)
                            if not tail:
                                break
                            _account_bytes(len(tail))
                    except zlib.error as exc:
                        raise PathAccessError("Uncompressed Excel archive contains a corrupt deflate stream") from exc
                    continue

                # Non-DEFLATED compression method (e.g. BZIP2/LZMA): stream via ZipFile and fail closed on corruption.
                try:
                    with zf.open(info, "r") as member:
                        while True:
                            max_out = min(_ZIP_STREAM_CHUNK_BYTES, budget - actual_total + 1)
                            chunk = member.read(max_out)
                            if not chunk:
                                break
                            _account_bytes(len(chunk))
                except (zipfile.BadZipFile, zlib.error, RuntimeError) as exc:
                    raise PathAccessError("Uncompressed Excel archive failed decompression safety check") from exc


def _check_uncompressed_budget(resolved: Path, fmt: str, config: MCPServerConfig) -> None:
    """Guard against Parquet RLE/dictionary bombs and XLSX/XLSB zip bombs before full materialization."""
    budget = config.max_file_bytes
    if fmt == "parquet" and resolved.stat().st_size > 0:
        import pyarrow.parquet as pq

        try:
            pf = pq.ParquetFile(resolved)
        except Exception:  # noqa: BLE001 - let reader report corrupt parquet cleanly
            return
        total_uncompressed = sum(pf.metadata.row_group(i).total_byte_size for i in range(pf.num_row_groups))
        # Guard against RLE / dictionary-encoded constant-column bombs whose on-disk
        # row-group size stays tiny while materialized Arrow memory explodes.
        estimated_materialized = pf.metadata.num_rows * max(1, len(pf.schema_arrow)) * 8
        if max(total_uncompressed, estimated_materialized) > budget:
            raise PathAccessError(
                f"Uncompressed Parquet size ({max(total_uncompressed, estimated_materialized)} bytes) "
                f"exceeds max_file_bytes ({budget} bytes)"
            )
    elif fmt == "excel" and resolved.suffix.lower() in _ZIP_EXCEL_SUFFIXES and resolved.stat().st_size > 0:
        _verify_zip_excel_budget(resolved, budget)


def _require_positive_int(name: str, value: object, *, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer, got {value!r}")
    if maximum is not None and value > maximum:
        return maximum
    return value


def _require_non_negative_int(name: str, value: object, *, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative integer, got {value!r}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be <= {maximum}, got {value}")
    return value


def _validate_ocr_mode(ocr: str) -> Literal["auto", "always", "never"]:
    if ocr not in _PDF_OCR_MODES:
        raise ValueError(f"ocr must be one of {sorted(_PDF_OCR_MODES)}, got {ocr!r}")
    return ocr  # type: ignore[return-value]


def _validate_page_range(
    page_start: int | None,
    page_end: int | None,
    total_pages: int,
) -> tuple[int, int]:
    start = 1 if page_start is None else _require_positive_int("page_start", page_start)
    end = total_pages if page_end is None else _require_positive_int("page_end", page_end)
    if start > end and total_pages > 0:
        raise ValueError(f"page_start ({start}) must be <= page_end ({end})")
    return start, min(end, total_pages)


def _pdf_extra_installed() -> bool:
    from datagrunt.pdf._extra import missing_extra

    return len(missing_extra()) == 0


def _ensure_pdf_enabled(config: MCPServerConfig) -> None:
    if not config.enable_pdf:
        raise DatagruntMCPError("PDF tools are disabled on this MCP server.")


def server_info(config: MCPServerConfig, sandbox: PathSandbox) -> dict[str, Any]:
    """Return safe, deterministic metadata about this MCP server's capabilities and limits."""
    from datagrunt import __version__

    return {
        "name": "datagrunt",
        "version": __version__,
        "root_count": len(sandbox.roots),
        "allow_writes": config.allow_writes,
        "has_dedicated_output_dir": config.output_dir is not None,
        "pdf_enabled": config.enable_pdf,
        "pdf_extra_installed": _pdf_extra_installed(),
        "pdf_sandbox": config.pdf_sandbox,
        "limits": {
            "max_rows": config.max_rows,
            "max_chars": config.max_chars,
            "max_file_bytes": config.max_file_bytes,
            "max_sql_memory": config.max_sql_memory,
            "max_sql_result_bytes": config.max_sql_result_bytes,
        },
        "supported_formats": ["csv", "tsv", "excel", "parquet", "pdf", "pdf_bundle"],
    }


def list_files(
    sandbox: PathSandbox,
    *,
    directory: str | None = None,
    recursive: bool = False,
    glob: str | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    """List supported data files inside the server's configured sandbox roots."""
    return sandbox.list_files(directory=directory, recursive=recursive, glob_pattern=glob, limit=limit)


def inspect_file(
    config: MCPServerConfig,
    sandbox: PathSandbox,
    path: str,
    *,
    sheet: str | int | None = None,
    lenient: bool = False,
    pdf_ocr: str = "auto",
) -> dict[str, Any]:
    """Inspect a CSV, Excel, Parquet, PDF, or PDF bundle and return deterministic metadata."""
    resolved = sandbox.resolve_read(path, allow_dir=True)
    fmt = detect_format(resolved)
    if fmt is None:
        raise DatagruntMCPError(f"Unsupported file format at {path!r}")

    display = sandbox.display_path(resolved)

    if fmt == "csv":
        return _inspect_csv(resolved, display, lenient=lenient)
    if fmt == "excel":
        sandbox.check_file_size(resolved)
        _check_uncompressed_budget(resolved, fmt, config)
        return _inspect_excel(resolved, display, sheet=sheet)
    if fmt == "parquet":
        return _inspect_parquet(resolved, display)
    # pdf or pdf_bundle
    _ensure_pdf_enabled(config)
    ocr_mode = _validate_ocr_mode(pdf_ocr)
    if resolved.is_file():
        sandbox.check_file_size(resolved)
        _check_uncompressed_budget(resolved, fmt, config)
    return _inspect_pdf(config, resolved, display, fmt=fmt, ocr=ocr_mode)


_CSV_SQL_NOTE = (
    "CSV columns are loaded as VARCHAR in DuckDB to preserve raw values; "
    "use TRY_CAST(col AS DOUBLE/BIGINT/DATE) for numeric or date SQL."
)


def _inspect_csv(resolved: Path, display: str, *, lenient: bool) -> dict[str, Any]:
    del lenient  # CSVComponents inspects header/dialect/row metadata without full row parsing.
    from datagrunt.core.csv_io.csvcomponents import CSVComponents
    from datagrunt.core.file_io.fileproperties import database_table_name_for_path

    comp = CSVComponents(resolved)
    db_table = database_table_name_for_path(resolved)
    is_empty = bool(comp.is_empty)
    is_blank = bool(comp.is_blank)
    if is_empty or is_blank:
        return {
            "path": display,
            "format": "csv",
            "size_bytes": comp.size_in_bytes,
            "is_empty": is_empty,
            "is_blank": is_blank,
            "delimiter": None,
            "quotechar": None,
            "escapechar": None,
            "newline_delimiter": None,
            "columns": [],
            "dtypes": {},
            "columns_normalized": [],
            "columns_count": 0,
            "row_count": 0,
            "db_table": db_table,
            "sql_alias": _SQL_ALIAS,
            "sql_note": _CSV_SQL_NOTE,
        }
    cols = list(comp.columns)
    return {
        "path": display,
        "format": "csv",
        "size_bytes": comp.size_in_bytes,
        "is_empty": False,
        "is_blank": False,
        "delimiter": comp.delimiter,
        "quotechar": comp.quotechar,
        "escapechar": comp.escapechar,
        "newline_delimiter": comp.newline_delimiter,
        "columns": cols,
        "dtypes": {col: "VARCHAR" for col in cols},
        "columns_normalized": list(comp.columns_normalized),
        "columns_count": int(comp.columns_count),
        "row_count": int(comp.row_count_without_header),
        "db_table": db_table,
        "sql_alias": _SQL_ALIAS,
        "sql_note": _CSV_SQL_NOTE,
    }


def _inspect_excel(resolved: Path, display: str, *, sheet: str | int | None) -> dict[str, Any]:
    from datagrunt import ExcelReader
    from datagrunt.core.excel_io.excelcomponents import normalize_excel_columns, resolve_sheet

    with ExcelReader(resolved) as reader:
        sheets = list(reader.sheets)
        if reader.is_empty or reader.is_blank or not sheets:
            return {
                "path": display,
                "format": "excel",
                "size_bytes": reader.size_in_bytes,
                "is_empty": bool(reader.is_empty),
                "is_blank": bool(reader.is_blank),
                "sheets": sheets,
                "selected_sheet": None,
                "columns": [],
                "dtypes": {},
                "columns_normalized": [],
                "row_count": 0,
                "db_table": reader.db_table,
                "sql_alias": _SQL_ALIAS,
            }
        selected = resolve_sheet(sheets, sheet)
        df = reader.to_dataframe(sheet=selected)
        cols = list(df.columns)
        return {
            "path": display,
            "format": "excel",
            "size_bytes": reader.size_in_bytes,
            "is_empty": False,
            "is_blank": False,
            "sheets": sheets,
            "selected_sheet": selected,
            "columns": cols,
            "dtypes": {col: str(dtype) for col, dtype in zip(cols, df.dtypes)},
            "columns_normalized": list(normalize_excel_columns(cols)),
            "row_count": int(df.height),
            "db_table": reader.db_table,
            "sql_alias": _SQL_ALIAS,
        }


def _inspect_parquet(resolved: Path, display: str) -> dict[str, Any]:
    import pyarrow.parquet as pq

    from datagrunt import ParquetReader
    from datagrunt.core.parquet_io.parquetcomponents import normalize_parquet_columns

    with ParquetReader(resolved) as reader:
        if reader.is_empty or reader.is_blank:
            return {
                "path": display,
                "format": "parquet",
                "size_bytes": reader.size_in_bytes,
                "is_empty": bool(reader.is_empty),
                "is_blank": bool(reader.is_blank),
                "columns": [],
                "dtypes": {},
                "columns_normalized": [],
                "row_count": 0,
                "num_row_groups": 0,
                "db_table": reader.db_table,
                "sql_alias": _SQL_ALIAS,
            }
        pf = pq.ParquetFile(resolved)
        schema = pf.schema_arrow
        cols = list(schema.names)
        dtypes = {field.name: str(field.type) for field in schema}
        return {
            "path": display,
            "format": "parquet",
            "size_bytes": reader.size_in_bytes,
            "is_empty": False,
            "is_blank": False,
            "columns": cols,
            "dtypes": dtypes,
            "columns_normalized": list(normalize_parquet_columns(cols)),
            "row_count": int(pf.metadata.num_rows),
            "num_row_groups": int(pf.num_row_groups),
            "db_table": reader.db_table,
            "sql_alias": _SQL_ALIAS,
        }


def _load_pdf_cached(
    config: MCPServerConfig,
    resolved: Path,
    *,
    ocr: Literal["auto", "always", "never"],
) -> tuple[Any, str]:
    """Load and cache ``(PDFDocument, db_table)`` keyed by path, stat fingerprint, ocr, and sandbox."""
    fp = file_fingerprint(resolved)
    cache_key = (str(resolved), fp, ocr, bool(config.pdf_sandbox)) if fp is not None else None
    if cache_key is not None:
        cached = get_pdf_document(cache_key)
        if cached is not None:
            return cached

    from datagrunt import PDFReader

    with PDFReader(
        resolved,
        ocr=ocr,
        workers=config.pdf_workers,
        sandbox=config.pdf_sandbox,
    ) as reader:
        doc = reader.document
        db_table = reader.db_table

    if cache_key is not None and file_fingerprint(resolved) == fp:
        put_pdf_document(cache_key, doc, db_table)
    return doc, db_table


def _inspect_pdf(
    config: MCPServerConfig,
    resolved: Path,
    display: str,
    *,
    fmt: Literal["pdf", "pdf_bundle"],
    ocr: Literal["auto", "always", "never"],
) -> dict[str, Any]:
    doc, db_table = _load_pdf_cached(config, resolved, ocr=ocr)
    meta = doc.metadata
    hidden_count = sum(1 for el in doc.elements if el.hidden_reasons)
    pages_truncated = len(doc.pages) > config.max_rows
    pages_summary = [
        {
            "page_number": page.page_number,
            "status": page.status,
            "route": page.route,
            "element_count": len(page.elements),
            "integrity_verified": page.integrity_verified,
            "image_only_reasons": list(page.image_only_reasons) if page.image_only_reasons is not None else None,
            "error": page.error,
        }
        for page in doc.pages[: config.max_rows]
    ]
    return {
        "path": display,
        "format": fmt,
        "size_bytes": 0 if resolved.is_dir() else resolved.stat().st_size,
        "doc_id": meta.doc_id,
        "source_name": meta.source_name,
        "sha256": meta.sha256,
        "title": meta.title,
        "author": meta.author,
        "page_count": meta.page_count,
        "integrity_verified": doc.integrity_verified,
        "degraded_pages": list(doc.degraded_pages[: config.max_rows]),
        "image_only_pages": list(doc.image_only_pages[: config.max_rows]),
        "element_counts": {
            "total": len(doc.elements),
            "headings": len(doc.headings),
            "paragraphs": len(doc.paragraphs),
            "key_values": len(doc.key_values),
            "tables": len(doc.tables),
            "lists": len(doc.lists),
            "figures": len(doc.figures),
        },
        "hidden_element_count": hidden_count,
        "header_context": [{"key": kv.key, "value": kv.value} for kv in doc.header_context[: config.max_rows]],
        "pages": pages_summary,
        "pages_truncated": pages_truncated,
        "db_table": db_table,
        "sql_alias": _SQL_ALIAS,
    }


def read_sample(
    config: MCPServerConfig,
    sandbox: PathSandbox,
    path: str,
    *,
    n_rows: int = 20,
    offset: int = 0,
    sheet: str | int | None = None,
    columns: list[str] | None = None,
    normalize_columns: bool = False,
    lenient: bool = False,
) -> dict[str, Any]:
    """Read a bounded sample or page of rows from a CSV, Excel, or Parquet file."""
    effective_rows = _require_positive_int("n_rows", n_rows, maximum=config.max_rows)
    effective_offset = _require_non_negative_int("offset", offset, maximum=MAX_ALLOWED_OFFSET)
    resolved = sandbox.resolve_read(path, allow_dir=False)
    fmt = detect_format(resolved)
    if fmt not in ("csv", "excel", "parquet"):
        raise DatagruntMCPError(
            f"read_sample supports CSV, Excel, and Parquet files; got {fmt or 'unsupported'} at {path!r}. "
            "For PDFs, use pdf_extract_elements, pdf_to_markdown, or query_file."
        )

    display = sandbox.display_path(resolved)
    fetch_count = effective_offset + effective_rows + 1

    if fmt == "csv":
        from datagrunt import CSVReader

        if effective_offset > 0:
            sandbox.check_file_size(resolved)
        with CSVReader(resolved, engine="polars", lenient=lenient, normalize_columns=normalize_columns) as reader:
            if reader.is_empty or reader.is_blank:
                return _empty_sample(display, fmt, effective_offset)
            df = reader.get_sample(n_rows=fetch_count)
    elif fmt == "excel":
        from datagrunt import ExcelReader

        sandbox.check_file_size(resolved)
        _check_uncompressed_budget(resolved, fmt, config)
        with ExcelReader(resolved, normalize_columns=normalize_columns) as reader:
            if reader.is_empty or reader.is_blank:
                return _empty_sample(display, fmt, effective_offset)
            df = reader.get_sample(sheet=sheet, n_rows=fetch_count)
    else:
        from datagrunt import ParquetReader

        if effective_offset > 0:
            sandbox.check_file_size(resolved)
            _check_uncompressed_budget(resolved, fmt, config)
        with ParquetReader(resolved, normalize_columns=normalize_columns) as reader:
            if reader.is_empty or reader.is_blank:
                return _empty_sample(display, fmt, effective_offset)
            df = reader.get_sample(n_rows=fetch_count)

    if columns is not None:
        if not isinstance(columns, list) or not all(isinstance(c, str) for c in columns):
            raise ValueError("columns must be a list of column name strings")
        missing = [c for c in columns if c not in df.columns]
        if missing:
            raise ValueError(f"Requested column(s) not found: {missing}. Available: {list(df.columns)}")
        df = df.select(columns)

    sliced = df.slice(effective_offset, effective_rows + 1)
    truncated = sliced.height > effective_rows
    if truncated:
        sliced = sliced.head(effective_rows)

    cols = list(sliced.columns)
    dtypes = {col: str(dtype) for col, dtype in zip(cols, sliced.dtypes)}
    rows = [{k: json_safe_value(v) for k, v in row.items()} for row in sliced.to_dicts()]
    return {
        "path": display,
        "format": fmt,
        "columns": cols,
        "dtypes": dtypes,
        "offset": effective_offset,
        "row_count": len(rows),
        "truncated": truncated,
        "rows": rows,
    }


def _empty_sample(display: str, fmt: str, offset: int) -> dict[str, Any]:
    return {
        "path": display,
        "format": fmt,
        "columns": [],
        "dtypes": {},
        "offset": offset,
        "row_count": 0,
        "truncated": False,
        "rows": [],
    }


def query_file(
    config: MCPServerConfig,
    sandbox: PathSandbox,
    path: str,
    sql: str,
    *,
    sheet: str | int | None = None,
    normalize_columns: bool = False,
    lenient: bool = False,
    max_rows: int | None = None,
    pdf_ocr: str = "auto",
) -> dict[str, Any]:
    """Run a validated read-only SQL query over a CSV, Excel, Parquet, or PDF file in locked-down DuckDB."""
    from datagrunt.mcp.sql_guard import execute_readonly_sql, validate_readonly_sql

    # Fail fast on unsafe SQL before touching disk or parsing files.
    validate_readonly_sql(sql)
    limit = (
        config.max_rows if max_rows is None else _require_positive_int("max_rows", max_rows, maximum=config.max_rows)
    )

    resolved = sandbox.resolve_read(path, allow_dir=True)
    fmt = detect_format(resolved)
    if fmt is None:
        raise DatagruntMCPError(f"Unsupported file format at {path!r}")

    if resolved.is_file():
        sandbox.check_file_size(resolved)
        _check_uncompressed_budget(resolved, fmt, config)

    display = sandbox.display_path(resolved)

    ocr_mode: Literal["auto", "always", "never"] = "auto"
    if fmt not in ("csv", "excel", "parquet"):
        _ensure_pdf_enabled(config)
        ocr_mode = _validate_ocr_mode(pdf_ocr)

    fp = file_fingerprint(resolved)
    arrow_key = (
        (
            str(resolved),
            fp,
            fmt,
            sheet_cache_key(sheet) if fmt == "excel" else "none",
            bool(normalize_columns),
            bool(lenient) if fmt == "csv" else False,
            ocr_mode if fmt not in ("csv", "excel", "parquet") else "",
            bool(config.pdf_sandbox) if fmt not in ("csv", "excel", "parquet") else False,
        )
        if fp is not None
        else None
    )

    cached_arrow = get_arrow_table(arrow_key) if arrow_key is not None else None
    if cached_arrow is not None:
        table_name, arrow_table = cached_arrow
    else:
        if fmt == "csv":
            from datagrunt import CSVReader

            with CSVReader(resolved, engine="polars", lenient=lenient, normalize_columns=normalize_columns) as reader:
                table_name = reader.db_table
                arrow_table = reader.to_arrow_table()
        elif fmt == "excel":
            from datagrunt import ExcelReader

            with ExcelReader(resolved, normalize_columns=normalize_columns) as reader:
                table_name = reader.db_table
                arrow_table = reader.to_arrow_table(sheet=sheet)
        elif fmt == "parquet":
            from datagrunt import ParquetReader

            with ParquetReader(resolved, normalize_columns=normalize_columns) as reader:
                table_name = reader.db_table
                arrow_table = reader.to_arrow_table()
        else:
            from datagrunt.pdf.frame import ARROW_SCHEMA, element_frame

            doc, table_name = _load_pdf_cached(config, resolved, ocr=ocr_mode)
            arrow_table = element_frame(doc).to_arrow().cast(ARROW_SCHEMA)

        if arrow_key is not None and file_fingerprint(resolved) == fp:
            put_arrow_table(arrow_key, table_name, arrow_table)

    result = execute_readonly_sql(
        table_name,
        arrow_table,
        sql,
        max_rows=limit,
        max_memory=config.max_sql_memory,
        max_result_bytes=config.max_sql_result_bytes,
        timeout_s=config.sql_timeout_s,
        alias=_SQL_ALIAS,
    )
    return {
        "path": display,
        "format": fmt,
        **result,
    }


def convert_file(
    config: MCPServerConfig,
    sandbox: PathSandbox,
    path: str,
    output_path: str,
    output_format: str,
    *,
    sheet: str | int | None = None,
    all_sheets: bool = False,
    normalize_columns: bool = False,
    lenient: bool = False,
    overwrite: bool = False,
) -> dict[str, Any]:
    """Deterministically convert a CSV, Excel, or Parquet file to another format (write-gated)."""
    fmt_out = output_format.strip().lower() if isinstance(output_format, str) else ""
    if fmt_out not in TABULAR_EXPORT_FORMATS:
        raise ValueError(f"output_format must be one of {sorted(TABULAR_EXPORT_FORMATS)}, got {output_format!r}")
    if not isinstance(overwrite, bool):
        raise ValueError(f"overwrite must be a bool, got {type(overwrite).__name__}")

    allowed_suffixes = _TABULAR_FORMAT_SUFFIXES[fmt_out]
    # Enforce write gate, extension allowlist, and write-root confinement BEFORE reading the source.
    resolved_out = sandbox.resolve_write(
        output_path,
        expect_dir=False,
        allowed_suffixes=allowed_suffixes,
        overwrite=overwrite,
    )
    resolved_in = sandbox.resolve_read(path, allow_dir=False)
    if resolved_out == resolved_in:
        raise PathAccessError("Write denied: output_path must not overwrite the source input file")

    fmt_in = detect_format(resolved_in)
    if fmt_in not in ("csv", "excel", "parquet"):
        raise DatagruntMCPError(
            f"convert_file supports CSV, Excel, and Parquet sources; got {fmt_in or 'unsupported'} at {path!r}. "
            "For PDF exports, use pdf_export."
        )

    sandbox.check_file_size(resolved_in)
    _check_uncompressed_budget(resolved_in, fmt_in, config)
    resolved_out.parent.mkdir(parents=True, exist_ok=True)
    out_str = str(resolved_out)
    written_paths: list[Path] = [resolved_out]

    if fmt_in == "csv":
        from datagrunt import CSVWriter

        with CSVWriter(resolved_in, engine="polars", lenient=lenient, normalize_columns=normalize_columns) as writer:
            _dispatch_tabular_write(writer, fmt_out, out_str)
    elif fmt_in == "excel":
        from datagrunt import ExcelWriter

        with ExcelWriter(resolved_in, normalize_columns=normalize_columns) as writer:
            if all_sheets and fmt_out != "excel" and not (writer.is_empty or writer.is_blank):
                written_paths = _validate_excel_all_sheets_targets(
                    sandbox,
                    resolved_in=resolved_in,
                    resolved_out=resolved_out,
                    sheets=list(writer.sheets),
                    allowed_suffixes=allowed_suffixes,
                    overwrite=overwrite,
                )
            _dispatch_excel_write(writer, fmt_out, out_str, sheet=sheet, all_sheets=all_sheets)
    else:
        from datagrunt import ParquetWriter

        with ParquetWriter(resolved_in, normalize_columns=normalize_columns) as writer:
            _dispatch_tabular_write(writer, fmt_out, out_str)

    display_outputs = [sandbox.display_write_path(p) for p in written_paths]
    size_bytes = resolved_out.stat().st_size if resolved_out.exists() and resolved_out.is_file() else None
    result: dict[str, Any] = {
        "source_path": sandbox.display_path(resolved_in),
        "source_format": fmt_in,
        "output_path": display_outputs[0] if len(display_outputs) == 1 else display_outputs[0],
        "output_paths": display_outputs,
        "output_format": fmt_out,
        "size_bytes": size_bytes,
    }
    return result


def _validate_excel_all_sheets_targets(
    sandbox: PathSandbox,
    *,
    resolved_in: Path,
    resolved_out: Path,
    sheets: list[str],
    allowed_suffixes: frozenset[str],
    overwrite: bool,
) -> list[Path]:
    """Validate every per-sheet output path through ``sandbox.resolve_write`` before writing."""
    from datagrunt.core.excel_io.engines import sanitize_sheet_for_filename

    targets: list[Path] = []
    seen: set[Path] = set()
    for sheet_name in sheets:
        token = sanitize_sheet_for_filename(sheet_name)
        sheet_target = resolved_out.with_name(f"{resolved_out.stem}_{token}{resolved_out.suffix}")
        validated = sandbox.resolve_write(
            str(sheet_target),
            expect_dir=False,
            allowed_suffixes=allowed_suffixes,
            overwrite=overwrite,
            forbid_same_as=resolved_in,
        )
        if validated in seen:
            raise PathAccessError(f"Multiple Excel sheets sanitize to the same output filename: {validated.name!r}")
        seen.add(validated)
        targets.append(validated)
    return targets


def _dispatch_tabular_write(writer: Any, fmt_out: str, out_str: str) -> None:
    if fmt_out == "csv":
        writer.write_csv(out_str)
    elif fmt_out == "excel":
        writer.write_excel(out_str)
    elif fmt_out == "json":
        writer.write_json(out_str)
    elif fmt_out == "jsonl":
        writer.write_json_newline_delimited(out_str)
    elif fmt_out == "parquet":
        writer.write_parquet(out_str)


def _dispatch_excel_write(
    writer: Any,
    fmt_out: str,
    out_str: str,
    *,
    sheet: str | int | None,
    all_sheets: bool,
) -> None:
    if fmt_out == "csv":
        writer.write_csv(out_str, sheet=sheet, all_sheets=all_sheets)
    elif fmt_out == "excel":
        writer.write_excel(out_str, sheet=sheet, all_sheets=all_sheets)
    elif fmt_out == "json":
        writer.write_json(out_str, sheet=sheet, all_sheets=all_sheets)
    elif fmt_out == "jsonl":
        writer.write_json_newline_delimited(out_str, sheet=sheet, all_sheets=all_sheets)
    elif fmt_out == "parquet":
        writer.write_parquet(out_str, sheet=sheet, all_sheets=all_sheets)


def pdf_to_markdown(
    config: MCPServerConfig,
    sandbox: PathSandbox,
    path: str,
    *,
    page_start: int | None = None,
    page_end: int | None = None,
    include_hidden: bool = False,
    ocr: str = "auto",
    max_chars: int | None = None,
) -> dict[str, Any]:
    """Render deterministic Markdown from a PDF or verified PDF bundle."""
    _ensure_pdf_enabled(config)
    ocr_mode = _validate_ocr_mode(ocr)
    if not isinstance(include_hidden, bool):
        raise ValueError(f"include_hidden must be a bool, got {type(include_hidden).__name__}")
    char_limit = (
        config.max_chars
        if max_chars is None
        else _require_positive_int("max_chars", max_chars, maximum=config.max_chars)
    )

    resolved = sandbox.resolve_read(path, allow_dir=True)
    fmt = detect_format(resolved)
    if fmt not in ("pdf", "pdf_bundle"):
        raise DatagruntMCPError(f"pdf_to_markdown requires a PDF or PDF bundle, got {fmt or 'unsupported'} at {path!r}")
    if resolved.is_file():
        sandbox.check_file_size(resolved)
        _check_uncompressed_budget(resolved, fmt, config)

    doc, _ = _load_pdf_cached(config, resolved, ocr=ocr_mode)
    total_pages = doc.metadata.page_count
    start, end = _validate_page_range(page_start, page_end, total_pages)
    if page_start is None and page_end is None:
        markdown = doc.to_markdown(include_hidden=include_hidden)
    else:
        selected_pages = [p for p in doc.pages if start <= p.page_number <= end]
        markdown = "\n\n".join(p.to_markdown(include_hidden=include_hidden) for p in selected_pages)

    truncated = len(markdown) > char_limit
    if truncated:
        markdown = markdown[:char_limit]

    return {
        "path": sandbox.display_path(resolved),
        "doc_id": doc.metadata.doc_id,
        "total_pages": total_pages,
        "page_start": start if total_pages > 0 else 0,
        "page_end": end if total_pages > 0 else 0,
        "include_hidden": include_hidden,
        "char_count": len(markdown),
        "truncated": truncated,
        "markdown": markdown,
    }


def _serialize_pdf_element(element: Any, *, route: str, max_table_rows: int = 200) -> dict[str, Any]:
    from datagrunt.pdf.elements import BulletList, Figure, Heading, KeyValue, Paragraph, Table

    base: dict[str, Any] = {
        "element_id": element.element_id,
        "page_number": element.page_number,
        "reading_order": element.reading_order,
        "scope_path": list(element.scope_path),
        "bbox": {
            "x0": element.bbox.x0,
            "y0": element.bbox.y0,
            "x1": element.bbox.x1,
            "y1": element.bbox.y1,
        },
        "hidden_reasons": list(element.hidden_reasons),
        "route": route,
    }
    if isinstance(element, Heading):
        base.update({"kind": "heading", "level": element.level, "text": element.text})
    elif isinstance(element, Paragraph):
        base.update({"kind": "paragraph", "text": element.text})
    elif isinstance(element, KeyValue):
        base.update({"kind": "key_value", "key": element.key, "value": element.value})
    elif isinstance(element, Table):
        rows_truncated = len(element.rows) > max_table_rows
        base.update(
            {
                "kind": "table",
                "headers": list(element.headers),
                "rows": [list(row) for row in element.rows[:max_table_rows]],
                "rows_truncated": rows_truncated,
                "total_rows": len(element.rows),
                "extraction_method": element.extraction_method,
            }
        )
    elif isinstance(element, BulletList):
        base.update({"kind": "list", "ordered": element.ordered, "items": list(element.items)})
    elif isinstance(element, Figure):
        base.update(
            {
                "kind": "figure",
                "caption": element.caption,
                "sha256": element.sha256,
                "width_px": element.width_px,
                "height_px": element.height_px,
            }
        )
    else:  # pragma: no cover - defensive for future element subclasses
        base.update({"kind": type(element).__name__.lower(), "text": str(element)})
    return base


def _element_kind_name(element: Any) -> str:
    from datagrunt.pdf.elements import BulletList, Figure, Heading, KeyValue, Paragraph, Table

    if isinstance(element, Heading):
        return "heading"
    if isinstance(element, Paragraph):
        return "paragraph"
    if isinstance(element, KeyValue):
        return "key_value"
    if isinstance(element, Table):
        return "table"
    if isinstance(element, BulletList):
        return "list"
    if isinstance(element, Figure):
        return "figure"
    return type(element).__name__.lower()  # pragma: no cover


def pdf_extract_elements(
    config: MCPServerConfig,
    sandbox: PathSandbox,
    path: str,
    *,
    kind: str | None = None,
    page_start: int | None = None,
    page_end: int | None = None,
    include_hidden: bool = False,
    offset: int = 0,
    limit: int = 100,
    ocr: str = "auto",
) -> dict[str, Any]:
    """Extract structured elements (tables, headings, key-values, paragraphs, lists, figures) from a PDF."""
    _ensure_pdf_enabled(config)
    ocr_mode = _validate_ocr_mode(ocr)
    if kind is not None and kind not in _PDF_ELEMENT_KINDS:
        raise ValueError(f"kind must be one of {sorted(_PDF_ELEMENT_KINDS)} or None, got {kind!r}")
    if not isinstance(include_hidden, bool):
        raise ValueError(f"include_hidden must be a bool, got {type(include_hidden).__name__}")
    effective_offset = _require_non_negative_int("offset", offset, maximum=MAX_ALLOWED_OFFSET)
    effective_limit = _require_positive_int("limit", limit, maximum=config.max_rows)

    resolved = sandbox.resolve_read(path, allow_dir=True)
    fmt = detect_format(resolved)
    if fmt not in ("pdf", "pdf_bundle"):
        raise DatagruntMCPError(
            f"pdf_extract_elements requires a PDF or PDF bundle, got {fmt or 'unsupported'} at {path!r}"
        )
    if resolved.is_file():
        sandbox.check_file_size(resolved)
        _check_uncompressed_budget(resolved, fmt, config)

    doc, _ = _load_pdf_cached(config, resolved, ocr=ocr_mode)
    total_pages = doc.metadata.page_count
    start, end = _validate_page_range(page_start, page_end, total_pages)

    matched: list[dict[str, Any]] = []
    total_matching = 0
    for page in doc.pages:
        if page.page_number < start or page.page_number > end:
            continue
        for el in page.elements:
            if not include_hidden and el.hidden_reasons:
                continue
            if kind is not None and _element_kind_name(el) != kind:
                continue
            if effective_offset <= total_matching < effective_offset + effective_limit:
                matched.append(_serialize_pdf_element(el, route=page.route, max_table_rows=config.max_rows))
            total_matching += 1

    truncated = (effective_offset + len(matched)) < total_matching
    return {
        "path": sandbox.display_path(resolved),
        "doc_id": doc.metadata.doc_id,
        "total_matching": total_matching,
        "offset": effective_offset,
        "count": len(matched),
        "truncated": truncated,
        "elements": matched,
    }


def pdf_export(
    config: MCPServerConfig,
    sandbox: PathSandbox,
    path: str,
    output_path: str,
    output_format: str,
    *,
    include_hidden: bool = False,
    overwrite: bool = False,
    ocr: str = "auto",
) -> dict[str, Any]:
    """Export a PDF to json, jsonl, markdown, parquet, csv, or a verified v5 bundle (write-gated)."""
    _ensure_pdf_enabled(config)
    fmt_out = output_format.strip().lower() if isinstance(output_format, str) else ""
    if fmt_out not in PDF_EXPORT_FORMATS:
        raise ValueError(f"output_format must be one of {sorted(PDF_EXPORT_FORMATS)}, got {output_format!r}")
    ocr_mode = _validate_ocr_mode(ocr)
    if not isinstance(include_hidden, bool):
        raise ValueError(f"include_hidden must be a bool, got {type(include_hidden).__name__}")
    if not isinstance(overwrite, bool):
        raise ValueError(f"overwrite must be a bool, got {type(overwrite).__name__}")

    # Enforce write gate, suffix allowlist, and write-root confinement BEFORE reading the source.
    expect_dir = fmt_out == "bundle"
    allowed_suffixes = None if expect_dir else _PDF_FORMAT_SUFFIXES[fmt_out]
    resolved_out = sandbox.resolve_write(
        output_path,
        expect_dir=expect_dir,
        allowed_suffixes=allowed_suffixes,
        overwrite=overwrite,
    )

    resolved_in = sandbox.resolve_read(path, allow_dir=(fmt_out != "bundle"))
    if resolved_out == resolved_in:
        raise PathAccessError("Write denied: output_path must not overwrite the source input file")
    fmt_in = detect_format(resolved_in)
    if fmt_out == "bundle" and fmt_in != "pdf":
        raise DatagruntMCPError(f"bundle export requires a PDF file source, got {fmt_in or 'unsupported'} at {path!r}")
    if fmt_in not in ("pdf", "pdf_bundle"):
        raise DatagruntMCPError(f"pdf_export requires a PDF or PDF bundle, got {fmt_in or 'unsupported'} at {path!r}")
    if resolved_in.is_file():
        sandbox.check_file_size(resolved_in)

    from datagrunt import PDFReader, PDFWriter

    if fmt_in == "pdf":
        writer = PDFWriter(resolved_in, ocr=ocr_mode, workers=config.pdf_workers, sandbox=config.pdf_sandbox)
    else:
        with PDFReader(resolved_in) as reader:
            writer = PDFWriter(reader.document)

    written: Path
    if fmt_out == "json":
        written = writer.write_json(resolved_out)
    elif fmt_out == "jsonl":
        written = writer.write_jsonl(resolved_out)
    elif fmt_out == "markdown":
        written = writer.write_markdown(resolved_out, include_hidden=include_hidden)
    elif fmt_out == "parquet":
        written = writer.write_parquet(resolved_out)
    elif fmt_out == "csv":
        written = writer.write_csv(resolved_out)
    else:
        writer.write_bundle(resolved_out, overwrite=overwrite)
        written = resolved_out

    return {
        "source_path": sandbox.display_path(resolved_in),
        "output_path": sandbox.display_write_path(written),
        "output_format": fmt_out,
    }


def pdf_inspect_corpus(
    config: MCPServerConfig,
    sandbox: PathSandbox,
    corpus_dir: str,
) -> dict[str, Any]:
    """Load and summarize a verified v5 PDF corpus directory (no [pdf] extra required)."""
    _ensure_pdf_enabled(config)
    resolved = sandbox.resolve_read(corpus_dir, allow_dir=True)
    if not resolved.is_dir():
        raise DatagruntMCPError(f"corpus_dir must be a directory: {corpus_dir!r}")

    from datagrunt.pdf.corpus import load_corpus

    manifest = load_corpus(resolved)
    max_entries = config.max_rows
    entries = [
        {
            "doc_id": entry.doc_id,
            "source_name": entry.source_name,
            "source_sha256": entry.source_sha256,
            "bundle_relpath": entry.bundle_relpath,
            "page_count": entry.page_count,
            "integrity_verified": entry.integrity_verified,
            "degraded_pages": list(entry.degraded_pages),
            "image_only_pages": list(entry.image_only_pages) if entry.image_only_pages is not None else None,
        }
        for entry in manifest.entries[:max_entries]
    ]
    failures = [
        {
            "source_path": failure.source_path,
            "error_type": failure.error_type,
            "message": failure.message,
        }
        for failure in manifest.failures[:max_entries]
    ]
    return {
        "corpus_dir": sandbox.display_path(resolved),
        "corpus_format_version": manifest.corpus_format_version,
        "entry_count": len(manifest.entries),
        "failure_count": len(manifest.failures),
        "truncated": len(manifest.entries) > max_entries or len(manifest.failures) > max_entries,
        "entries": entries,
        "failures": failures,
    }
