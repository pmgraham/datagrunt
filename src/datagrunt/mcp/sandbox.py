"""Symlink-safe filesystem sandboxing and deterministic file discovery for MCP."""

from __future__ import annotations

import fnmatch
import os
import stat
from pathlib import Path
from typing import Any, Literal

from datagrunt.mcp.config import MCPServerConfig
from datagrunt.mcp.exceptions import PathAccessError, WriteDisabledError

__all__ = [
    "FileFormat",
    "PathSandbox",
    "detect_format",
]

FileFormat = Literal["csv", "excel", "parquet", "pdf", "pdf_bundle"]

_CSV_SUFFIXES = frozenset({".csv", ".tsv"})
_EXCEL_SUFFIXES = frozenset({".xlsx", ".xlsm", ".xlsb", ".xltx", ".xltm", ".xls", ".xlt"})
_PARQUET_SUFFIXES = frozenset({".parquet"})
_PDF_SUFFIXES = frozenset({".pdf"})
_MANIFEST_NAME = "manifest.json"
_MAX_LIST_LIMIT = 1_000
_MAX_SCAN_ENTRIES = 10_000


def detect_format(path: Path) -> FileFormat | None:
    """Classify a resolved path into a deterministic datagrunt format, or None if unsupported."""
    if path.is_dir():
        manifest = path / _MANIFEST_NAME
        if manifest.is_file() and not manifest.is_symlink():
            return "pdf_bundle"
        return None
    suffix = path.suffix.lower()
    if suffix in _CSV_SUFFIXES:
        return "csv"
    if suffix in _EXCEL_SUFFIXES:
        return "excel"
    if suffix in _PARQUET_SUFFIXES:
        return "parquet"
    if suffix in _PDF_SUFFIXES:
        return "pdf"
    return None


def _validate_raw_path(raw_path: object, *, label: str = "path") -> str:
    if not isinstance(raw_path, str):
        raise PathAccessError(f"{label} must be a string, got {type(raw_path).__name__}")
    if not raw_path.strip():
        raise PathAccessError(f"{label} must not be empty")
    if "\x00" in raw_path:
        raise PathAccessError(f"{label} must not contain NUL bytes")
    return raw_path


def _is_within_any(path: Path, roots: tuple[Path, ...]) -> bool:
    return any(path.is_relative_to(root) for root in roots)


def _lexical_normalize(path: Path) -> Path:
    return Path(os.path.normpath(str(path)))


def _uniform_read_error(raw_path: str) -> PathAccessError:
    return PathAccessError(f"Access denied or path not found: {raw_path!r}")


class PathSandbox:
    """Confines every read, list, and write path strictly within configured canonical roots."""

    def __init__(self, config: MCPServerConfig) -> None:
        self._config = config
        self._roots = config.roots
        self._write_roots = config.write_roots

    @property
    def roots(self) -> tuple[Path, ...]:
        return self._roots

    @property
    def write_roots(self) -> tuple[Path, ...]:
        return self._write_roots

    def resolve_read(self, raw_path: str, *, allow_dir: bool = False) -> Path:
        """Resolve ``raw_path`` for reading and enforce canonical containment inside ``roots``.

        Raises:
            PathAccessError: If the path is invalid, escapes all allowed roots
                (including via symlinks), does not exist, or has a disallowed file type.
        """
        text = _validate_raw_path(raw_path, label="path")
        candidate = self._anchor_candidate(text, self._roots, mode="read")

        # Check lexical (for relative paths) and non-strict canonical containment BEFORE
        # resolve(strict=True) so out-of-root probes cannot distinguish existing vs missing host paths.
        if not Path(text).is_absolute():
            if not _is_within_any(_lexical_normalize(candidate), self._roots):
                raise _uniform_read_error(raw_path)

        try:
            non_strict = candidate.resolve(strict=False)
        except OSError as exc:
            raise _uniform_read_error(raw_path) from exc

        if not _is_within_any(non_strict, self._roots):
            raise _uniform_read_error(raw_path)

        try:
            resolved = candidate.resolve(strict=True)
        except OSError as exc:
            raise _uniform_read_error(raw_path) from exc

        if not _is_within_any(resolved, self._roots):
            raise _uniform_read_error(raw_path)

        try:
            st = resolved.stat()
        except OSError as exc:
            raise PathAccessError(f"Path cannot be inspected: {raw_path!r}") from exc

        if stat.S_ISREG(st.st_mode):
            return resolved
        if allow_dir and stat.S_ISDIR(st.st_mode):
            return resolved
        if stat.S_ISDIR(st.st_mode):
            raise PathAccessError(f"Path is a directory, expected a file: {raw_path!r}")
        raise PathAccessError(f"Unsupported special file type at path: {raw_path!r}")

    def check_file_size(self, resolved_path: Path) -> int:
        """Return ``resolved_path`` size in bytes, raising ``PathAccessError`` if over the cap."""
        try:
            size = resolved_path.stat().st_size
        except OSError as exc:
            raise PathAccessError(f"Unable to read file size for {resolved_path.name!r}") from exc
        if size > self._config.max_file_bytes:
            raise PathAccessError(
                f"File size ({size} bytes) exceeds configured max_file_bytes ({self._config.max_file_bytes} bytes)"
            )
        return size

    def resolve_write(
        self,
        raw_path: str,
        *,
        expect_dir: bool = False,
        allowed_suffixes: frozenset[str] | None = None,
        overwrite: bool = False,
        forbid_same_as: Path | None = None,
    ) -> Path:
        """Resolve ``raw_path`` for writing, enforcing ``allow_writes`` and write-root containment.

        Raises:
            WriteDisabledError: If writes are disabled on this server.
            PathAccessError: If the path escapes write roots, targets a symlink,
                uses a hidden dot-prefixed path component, violates ``allowed_suffixes``,
                collides with an existing entry without ``overwrite=True``, or matches
                ``forbid_same_as``.
        """
        if not self._config.allow_writes or not self._write_roots:
            raise WriteDisabledError(
                "Write/export tools are disabled on this MCP server. "
                "Start the server with --allow-writes (and optionally --output-dir <dir>) to enable them."
            )

        text = _validate_raw_path(raw_path, label="output_path")
        candidate = self._anchor_candidate(text, self._write_roots, mode="write")

        # Reject lexically escaping relative paths before probing the filesystem.
        if not Path(text).is_absolute() and not _is_within_any(_lexical_normalize(candidate), self._write_roots):
            raise PathAccessError(f"Write denied: output path {raw_path!r} is outside allowed write roots")

        # Never follow an existing symlink at the target itself.
        if candidate.is_symlink():
            raise PathAccessError(f"Refusing to write through a symlink: {raw_path!r}")

        # Verify the deepest existing ancestor resolves inside an allowed write root
        # (prevents symlinked parent directories from redirecting writes outside the sandbox).
        ancestor = candidate
        while not ancestor.exists() and not ancestor.is_symlink():
            parent = ancestor.parent
            if parent == ancestor:
                break
            ancestor = parent
        if ancestor.is_symlink():
            try:
                resolved_ancestor = ancestor.resolve(strict=True)
            except OSError as exc:
                raise PathAccessError(f"Broken symlink in output path: {raw_path!r}") from exc
        else:
            resolved_ancestor = ancestor.resolve(strict=False)
        if not _is_within_any(resolved_ancestor, self._write_roots):
            raise PathAccessError(f"Write denied: output path {raw_path!r} escapes allowed write roots")

        resolved_target = candidate.resolve(strict=False)
        matching_root = next((root for root in self._write_roots if resolved_target.is_relative_to(root)), None)
        if matching_root is None:
            raise PathAccessError(f"Write denied: output path {raw_path!r} is outside allowed write roots")

        # Reject dot-prefixed segments (e.g. .github, .envrc, .bashrc) inside the write root.
        rel_parts = resolved_target.relative_to(matching_root).parts
        if not rel_parts or any(part.startswith(".") for part in rel_parts):
            raise PathAccessError(f"Write denied: dot-prefixed or root-clobbering output path {raw_path!r}")

        if forbid_same_as is not None and resolved_target == forbid_same_as.resolve(strict=False):
            raise PathAccessError("Write denied: output_path must not overwrite the source input file")

        if allowed_suffixes is not None and not expect_dir:
            suffix = resolved_target.suffix.lower()
            if suffix not in allowed_suffixes:
                raise PathAccessError(
                    f"Output path {raw_path!r} must end with one of {sorted(allowed_suffixes)}, "
                    f"got {suffix or '<none>'!r}"
                )

        if resolved_target.exists():
            if resolved_target.is_symlink():
                raise PathAccessError(f"Refusing to write through a symlink: {raw_path!r}")
            if expect_dir and not resolved_target.is_dir():
                raise PathAccessError(f"Expected a directory output path, got existing file: {raw_path!r}")
            if not expect_dir and resolved_target.is_dir():
                raise PathAccessError(f"Expected a file output path, got existing directory: {raw_path!r}")
            if not overwrite:
                raise PathAccessError(f"Output path already exists: {raw_path!r}. Pass overwrite=True to replace it.")

        return resolved_target

    def display_path(self, resolved: Path) -> str:
        """Return a stable path relative to the single configured root, or absolute for multi-root."""
        if len(self._roots) == 1 and resolved.is_relative_to(self._roots[0]):
            rel = resolved.relative_to(self._roots[0])
            return "." if str(rel) == "." else rel.as_posix()
        return str(resolved)

    def display_write_path(self, resolved: Path) -> str:
        """Return a safe write path relative to the write root when unambiguous."""
        if len(self._write_roots) == 1 and resolved.is_relative_to(self._write_roots[0]):
            rel = resolved.relative_to(self._write_roots[0])
            return "." if str(rel) == "." else rel.as_posix()
        return self.display_path(resolved)

    def list_files(
        self,
        directory: str | None = None,
        *,
        recursive: bool = False,
        glob_pattern: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        """Deterministically discover supported data files within configured roots."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > _MAX_LIST_LIMIT:
            raise ValueError(f"limit must be an integer between 1 and {_MAX_LIST_LIMIT}, got {limit!r}")
        if not isinstance(recursive, bool):
            raise ValueError(f"recursive must be a bool, got {type(recursive).__name__}")
        if glob_pattern is not None and (not isinstance(glob_pattern, str) or "\x00" in glob_pattern):
            raise ValueError("glob must be a string without NUL bytes")

        base_dirs: tuple[Path, ...]
        if directory is None:
            base_dirs = self._roots
        else:
            resolved_dir = self.resolve_read(directory, allow_dir=True)
            if not resolved_dir.is_dir():
                raise PathAccessError(f"Not a directory: {directory!r}")
            base_dirs = (resolved_dir,)

        discovered: list[dict[str, Any]] = []
        seen_paths: set[Path] = set()
        scanned = 0
        truncated = False

        for base in base_dirs:
            if truncated:
                break
            for entry in self._iter_directory(base, recursive=recursive):
                scanned += 1
                if scanned > _MAX_SCAN_ENTRIES:
                    truncated = True
                    break
                try:
                    resolved = entry.resolve(strict=True)
                except OSError:
                    continue
                if not _is_within_any(resolved, self._roots):
                    continue
                if resolved in seen_paths:
                    continue
                fmt = detect_format(resolved)
                if fmt is None:
                    continue
                # Avoid double-listing manifest.json inside an already-discovered bundle dir.
                if fmt == "pdf_bundle" and resolved.is_file():
                    continue
                rel_name = self.display_path(resolved)
                if glob_pattern is not None and not (
                    fnmatch.fnmatch(resolved.name, glob_pattern) or fnmatch.fnmatch(rel_name, glob_pattern)
                ):
                    continue
                size_bytes = 0 if resolved.is_dir() else resolved.stat().st_size
                seen_paths.add(resolved)
                discovered.append(
                    {
                        "path": rel_name,
                        "name": resolved.name,
                        "format": fmt,
                        "size_bytes": size_bytes,
                    }
                )
                if len(discovered) > limit:
                    truncated = True
                    break

        discovered.sort(key=lambda item: item["path"])
        if len(discovered) > limit:
            discovered = discovered[:limit]
            truncated = True

        return {
            "roots": [str(r) for r in self._roots] if len(self._roots) > 1 else ["."],
            "directory": directory if directory is not None else ".",
            "recursive": recursive,
            "count": len(discovered),
            "truncated": truncated,
            "files": discovered,
        }

    def _iter_directory(self, base: Path, *, recursive: bool) -> list[Path]:
        """Yield directory entries in deterministic sorted order without following symlink loops."""
        results: list[Path] = []
        if not recursive:
            try:
                entries = sorted(os.scandir(base), key=lambda e: e.name)
            except OSError:
                return results
            for entry in entries:
                results.append(Path(entry.path))
            return results

        visited_dirs: set[Path] = set()
        stack: list[Path] = [base]
        while stack and len(results) <= _MAX_SCAN_ENTRIES:
            current = stack.pop()
            try:
                real_current = current.resolve(strict=True)
            except OSError:
                continue
            if not _is_within_any(real_current, self._roots) or real_current in visited_dirs:
                continue
            visited_dirs.add(real_current)
            try:
                entries = sorted(os.scandir(real_current), key=lambda e: e.name)
            except OSError:
                continue
            subdirs: list[Path] = []
            for entry in entries:
                p = Path(entry.path)
                results.append(p)
                if len(results) > _MAX_SCAN_ENTRIES:
                    break
                # Do not descend into PDF bundle directories or symlinked directories escaping roots.
                if entry.is_dir(follow_symlinks=False):
                    if not (p / _MANIFEST_NAME).is_file():
                        subdirs.append(p)
            stack.extend(reversed(subdirs))
        return results

    @staticmethod
    def _anchor_candidate(text: str, roots: tuple[Path, ...], *, mode: Literal["read", "write"]) -> Path:
        raw = Path(text)
        if raw.is_absolute():
            return raw
        if len(roots) == 1:
            return roots[0] / raw
        if mode == "read":
            matches: list[Path] = []
            for root in roots:
                cand = root / raw
                if not _lexical_normalize(cand).is_relative_to(root):
                    continue
                try:
                    non_strict = cand.resolve(strict=False)
                except OSError:
                    continue
                if not _is_within_any(non_strict, roots):
                    continue
                try:
                    resolved = cand.resolve(strict=True)
                except OSError:
                    continue
                if _is_within_any(resolved, roots):
                    matches.append(resolved)
            unique_matches = list(dict.fromkeys(matches))
            if len(unique_matches) == 1:
                return unique_matches[0]
            if len(unique_matches) > 1:
                raise PathAccessError(
                    f"Relative path {text!r} is ambiguous across multiple configured roots; pass an absolute path."
                )
            raise _uniform_read_error(text)
        raise PathAccessError(
            f"Relative output path {text!r} is ambiguous across multiple write roots; pass an absolute path."
        )
