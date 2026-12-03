"""Bounded, thread-safe, stat-validated LRU read caches for MCP tools (#532).

Pure stdlib module so importing it never loads ``pyarrow``, ``duckdb``, or
``pypdfium2``. Cache keys include ``(resolved_path, stat_fingerprint, ...)``
where ``stat_fingerprint`` captures ``(st_mtime_ns, st_size, st_ino)`` for
files and a recursive non-symlink directory tree walk for PDF bundles, so any
in-place edit or atomic replacement (including nested bundle artifacts)
immediately invalidates the entry.
"""

from __future__ import annotations

import os
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any

__all__ = [
    "MAX_ARROW_ENTRIES",
    "MAX_ARROW_ENTRY_BYTES",
    "MAX_ARROW_TOTAL_BYTES",
    "MAX_PDF_ENTRIES",
    "MAX_PDF_ENTRY_BYTES",
    "MAX_PDF_TOTAL_BYTES",
    "cache_stats",
    "clear_caches",
    "estimate_pdf_document_bytes",
    "file_fingerprint",
    "get_arrow_table",
    "get_pdf_document",
    "put_arrow_table",
    "put_pdf_document",
    "sheet_cache_key",
]

MAX_ARROW_ENTRIES = 16
MAX_ARROW_TOTAL_BYTES = 64 * 1024 * 1024  # 64 MiB total cap across cached Arrow tables
MAX_ARROW_ENTRY_BYTES = 32 * 1024 * 1024  # 32 MiB single-table cap (larger tables bypass cache)
MAX_PDF_ENTRIES = 8
MAX_PDF_TOTAL_BYTES = 32 * 1024 * 1024  # 32 MiB estimated memory cap across cached PDF documents
MAX_PDF_ENTRY_BYTES = 16 * 1024 * 1024  # 16 MiB single-document cap (larger docs bypass cache)
_MAX_DIR_FINGERPRINT_ENTRIES = 512  # Fail closed (bypass cache) on unexpectedly huge directories

FileFingerprint = tuple[tuple[str, int, int, int, bool], ...]
ArrowCacheKey = tuple[str, FileFingerprint, str, str, bool, bool, str, bool]
PDFCacheKey = tuple[str, FileFingerprint, str, bool]

_LOCK = threading.Lock()
_ARROW_CACHE: OrderedDict[ArrowCacheKey, tuple[str, Any, int]] = OrderedDict()
_ARROW_TOTAL_BYTES = 0
_PDF_CACHE: OrderedDict[PDFCacheKey, tuple[Any, str, int]] = OrderedDict()
_PDF_TOTAL_BYTES = 0


def sheet_cache_key(sheet: str | int | None) -> str:
    """Return an unambiguous string key distinguishing ``None``, ``int``, and ``str`` sheets."""
    if sheet is None:
        return "none"
    if isinstance(sheet, bool):
        return f"bool:{sheet}"
    if isinstance(sheet, int):
        return f"int:{sheet}"
    return f"str:{sheet}"


def file_fingerprint(resolved: Path) -> FileFingerprint | None:
    """Return a fast stat fingerprint for a regular file or recursive PDF bundle directory.

    For directories, walks subdirectories without following symlinks so edits
    to nested bundle files (``json/document.json``, ``markdown/document.md``,
    ``images/*``, etc.) invalidate cached entries. Returns ``None`` (bypass
    cache) if the path cannot be stat'd, contains any symlink, or exceeds
    :data:`_MAX_DIR_FINGERPRINT_ENTRIES`.
    """
    try:
        st = resolved.stat()
        if not resolved.is_dir():
            return (("", st.st_mtime_ns, st.st_size, st.st_ino, False),)

        entries: list[tuple[str, int, int, int, bool]] = [(".", st.st_mtime_ns, st.st_size, st.st_ino, True)]
        stack: list[tuple[Path, str]] = [(resolved, "")]
        while stack:
            current_dir, rel_prefix = stack.pop()
            with os.scandir(current_dir) as it:
                children = sorted(it, key=lambda e: e.name)
            for child in children:
                if child.is_symlink():
                    return None
                rel = f"{rel_prefix}/{child.name}" if rel_prefix else child.name
                cst = child.stat(follow_symlinks=False)
                is_dir = child.is_dir(follow_symlinks=False)
                entries.append((rel, cst.st_mtime_ns, cst.st_size, cst.st_ino, is_dir))
                if len(entries) > _MAX_DIR_FINGERPRINT_ENTRIES:
                    return None
                if is_dir:
                    stack.append((Path(child.path), rel))
        return tuple(entries)
    except OSError:
        return None


def estimate_pdf_document_bytes(document: Any) -> int:
    """Estimate in-memory footprint of a ``PDFDocument`` for bounded cache accounting."""
    explicit = getattr(document, "_estimated_cache_bytes", None)
    if isinstance(explicit, (int, float)):
        return max(0, int(explicit))

    elements = getattr(document, "elements", None)
    if not isinstance(elements, (list, tuple)):
        return 1024

    total = 2048  # base metadata + page objects overhead
    for el in elements:
        total += 256  # dataclass + bbox + scope_path overhead
        for attr in ("text", "key", "value", "caption"):
            val = getattr(el, attr, None)
            if isinstance(val, str):
                total += len(val) * 2
        headers = getattr(el, "headers", None)
        if isinstance(headers, (list, tuple)):
            total += sum(len(h) * 2 for h in headers if isinstance(h, str))
        rows = getattr(el, "rows", None)
        if isinstance(rows, (list, tuple)):
            for row in rows:
                if isinstance(row, (list, tuple)):
                    total += 64 + sum(len(cell) * 2 for cell in row if isinstance(cell, str))
        items = getattr(el, "items", None)
        if isinstance(items, (list, tuple)):
            total += sum(len(item) * 2 for item in items if isinstance(item, str))
    return total


def get_arrow_table(key: ArrowCacheKey) -> tuple[str, Any] | None:
    """Look up a cached ``(table_name, arrow_table)`` pair and refresh its LRU recency."""
    with _LOCK:
        hit = _ARROW_CACHE.get(key)
        if hit is None:
            return None
        _ARROW_CACHE.move_to_end(key)
        return hit[0], hit[1]


def put_arrow_table(key: ArrowCacheKey, table_name: str, arrow_table: Any) -> bool:
    """Insert ``(table_name, arrow_table)`` into the bounded Arrow LRU cache.

    Returns ``True`` if stored, ``False`` if skipped because ``nbytes`` exceeds
    :data:`MAX_ARROW_ENTRY_BYTES`.
    """
    global _ARROW_TOTAL_BYTES

    raw_nbytes = getattr(arrow_table, "nbytes", 0)
    nbytes = max(0, int(raw_nbytes)) if isinstance(raw_nbytes, (int, float)) else 0
    if nbytes > MAX_ARROW_ENTRY_BYTES:
        return False

    with _LOCK:
        existing = _ARROW_CACHE.pop(key, None)
        if existing is not None:
            _ARROW_TOTAL_BYTES -= existing[2]

        while _ARROW_CACHE and (
            len(_ARROW_CACHE) >= MAX_ARROW_ENTRIES or _ARROW_TOTAL_BYTES + nbytes > MAX_ARROW_TOTAL_BYTES
        ):
            _, evicted = _ARROW_CACHE.popitem(last=False)
            _ARROW_TOTAL_BYTES -= evicted[2]

        _ARROW_CACHE[key] = (table_name, arrow_table, nbytes)
        _ARROW_TOTAL_BYTES += nbytes
        return True


def get_pdf_document(key: PDFCacheKey) -> tuple[Any, str] | None:
    """Look up a cached ``(PDFDocument, db_table)`` pair and refresh its LRU recency."""
    with _LOCK:
        hit = _PDF_CACHE.get(key)
        if hit is None:
            return None
        _PDF_CACHE.move_to_end(key)
        return hit[0], hit[1]


def put_pdf_document(key: PDFCacheKey, document: Any, db_table: str) -> bool:
    """Insert ``(document, db_table)`` into the bounded PDF LRU cache.

    Returns ``True`` if stored, ``False`` if skipped because estimated memory
    exceeds :data:`MAX_PDF_ENTRY_BYTES`.
    """
    global _PDF_TOTAL_BYTES

    nbytes = estimate_pdf_document_bytes(document)
    if nbytes > MAX_PDF_ENTRY_BYTES:
        return False

    with _LOCK:
        existing = _PDF_CACHE.pop(key, None)
        if existing is not None:
            _PDF_TOTAL_BYTES -= existing[2]

        while _PDF_CACHE and (len(_PDF_CACHE) >= MAX_PDF_ENTRIES or _PDF_TOTAL_BYTES + nbytes > MAX_PDF_TOTAL_BYTES):
            _, evicted = _PDF_CACHE.popitem(last=False)
            _PDF_TOTAL_BYTES -= evicted[2]

        _PDF_CACHE[key] = (document, db_table, nbytes)
        _PDF_TOTAL_BYTES += nbytes
        return True


def clear_caches() -> None:
    """Clear all MCP read caches (intended for tests and memory-reclaim hooks)."""
    global _ARROW_TOTAL_BYTES, _PDF_TOTAL_BYTES
    with _LOCK:
        _ARROW_CACHE.clear()
        _ARROW_TOTAL_BYTES = 0
        _PDF_CACHE.clear()
        _PDF_TOTAL_BYTES = 0


def cache_stats() -> dict[str, int]:
    """Return current entry counts and byte usage for diagnostics and testing."""
    with _LOCK:
        return {
            "arrow_entries": len(_ARROW_CACHE),
            "arrow_bytes": _ARROW_TOTAL_BYTES,
            "pdf_entries": len(_PDF_CACHE),
            "pdf_bytes": _PDF_TOTAL_BYTES,
        }
