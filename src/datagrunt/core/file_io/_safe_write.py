"""Shared export filename validation and atomic, symlink-safe file writers."""

from __future__ import annotations

import os
import re
import secrets
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO, TextIO

# Matches URI schemes such as s3://, gs://, az://, https://, hf://, file://
# without false-positiving on Windows drive paths like C:\foo or C:/foo.
_URI_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://")

_POLARS_CREDENTIAL_WRITERS = frozenset({"write_csv", "write_parquet"})
_DISALLOWED_POLARS_WRITE_OPTIONS = frozenset({"credential_provider", "storage_options"})


def validate_export_filename(
    default_filename: str,
    export_filename: str | os.PathLike[str] | None = None,
    *,
    param_name: str = "out_filename",
) -> str:
    """Validate and resolve a local export destination path.

    Rejects blank strings, NUL bytes, URI schemes (``s3://``, ``gs://``,
    ``https://``, etc.), and non-file path targets (``.``, ``..``).

    Args:
        default_filename: Fallback filename used when ``export_filename`` is ``None``.
        export_filename: Caller-supplied destination path, or ``None``.
        param_name: Parameter name included in validation errors.

    Returns:
        Validated destination filename string.

    Raises:
        ValueError: If the filename is blank, contains NUL bytes, uses a URI
            scheme, or does not name a file.
    """
    raw = default_filename if export_filename is None else os.fspath(export_filename)
    if not isinstance(raw, str):
        raise ValueError(f"{param_name} must be a string path; got {type(raw).__name__}.")
    if not raw.strip():
        raise ValueError(
            f"{param_name} must not be empty or whitespace-only; got {raw!r}. Pass None to use the default."
        )
    if "\x00" in raw:
        raise ValueError(f"{param_name} must not contain NUL bytes.")
    if _URI_SCHEME_RE.match(raw.lstrip()):
        raise ValueError(f"{param_name} must be a local filesystem path, not a URI: {raw!r}.")
    stripped_trail = raw.rstrip("/\\")
    if stripped_trail in ("", ".", "..") or raw.endswith(("/.", "\\.", "/..", "\\..")):
        raise ValueError(f"{param_name} must name a file, not {raw!r}.")
    if Path(raw).name in ("", ".", ".."):
        raise ValueError(f"{param_name} must name a file, not {raw!r}.")
    return raw


def reject_symlink_destination(target: Path) -> None:
    """Refuse symlink or directory write destinations before touching disk.

    Raises:
        ValueError: If ``target`` is a symlink or an existing directory.
    """
    if target.is_symlink():
        raise ValueError(f"Refusing to write to symlink destination: {target}")
    parent = target.parent
    if parent.exists():
        resolved_target = parent.resolve() / target.name
        if resolved_target.is_symlink():
            raise ValueError(f"Refusing to write to symlink destination: {target}")
    if target.exists() and target.is_dir():
        raise ValueError(f"Output path is a directory: {target}")


def _existing_regular_mode(target: Path) -> int | None:
    """Return existing file mode bits on POSIX if ``target`` is a regular file."""
    if os.name != "posix":
        return None
    try:
        st = target.lstat()
    except FileNotFoundError:
        return None
    if stat.S_ISLNK(st.st_mode):
        raise ValueError(f"Refusing to write to symlink destination: {target}")
    if stat.S_ISDIR(st.st_mode):
        raise ValueError(f"Output path is a directory: {target}")
    return stat.S_IMODE(st.st_mode)


def _open_exclusive_temp(target: Path) -> tuple[int, Path, int | None]:
    """Create a sibling temp file with ``O_CREAT | O_EXCL | O_NOFOLLOW``."""
    reject_symlink_destination(target)
    existing_mode = _existing_regular_mode(target)
    suffix = target.suffix if target.suffix and "\x00" not in target.suffix else ".tmp"
    tmp = target.parent / f".{target.name}.{secrets.token_hex(8)}{suffix}"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    create_mode = existing_mode if existing_mode is not None else 0o666
    fd = os.open(str(tmp), flags, create_mode)
    try:
        if os.name == "posix" and existing_mode is not None:
            os.fchmod(fd, existing_mode)
    except BaseException:
        os.close(fd)
        tmp.unlink(missing_ok=True)
        raise
    return fd, tmp, existing_mode


def _publish_temp(tmp: Path, target: Path) -> None:
    """Atomically replace ``target`` with ``tmp`` after re-checking symlinks."""
    if tmp.is_symlink():
        raise ValueError(f"Staging file unexpectedly became a symlink: {tmp}")
    if target.is_symlink():
        raise ValueError(f"Refusing to write to symlink destination: {target}")
    os.replace(tmp, target)


@contextmanager
def atomic_binary_writer(dest: str | os.PathLike[str]) -> Iterator[BinaryIO]:
    """Open an exclusive temp file in binary mode and atomically publish to ``dest``."""
    raw = validate_export_filename(os.fspath(dest), dest)
    target = Path(raw)
    fd, tmp, _existing_mode = _open_exclusive_temp(target)
    fh: BinaryIO | None = None
    try:
        fh = os.fdopen(fd, "wb")
        yield fh
        fh.flush()
        os.fsync(fh.fileno())
        fh.close()
        fh = None
        _publish_temp(tmp, target)
    except BaseException:
        if fh is not None:
            fh.close()
        else:
            try:
                os.close(fd)
            except OSError:
                pass
        tmp.unlink(missing_ok=True)
        raise


@contextmanager
def atomic_text_writer(dest: str | os.PathLike[str], *, encoding: str = "utf-8") -> Iterator[TextIO]:
    """Open an exclusive temp file in text mode and atomically publish to ``dest``."""
    raw = validate_export_filename(os.fspath(dest), dest)
    target = Path(raw)
    fd, tmp, _existing_mode = _open_exclusive_temp(target)
    fh: TextIO | None = None
    try:
        fh = os.fdopen(fd, "w", encoding=encoding)
        yield fh
        fh.flush()
        os.fsync(fh.fileno())
        fh.close()
        fh = None
        _publish_temp(tmp, target)
    except BaseException:
        if fh is not None:
            fh.close()
        else:
            try:
                os.close(fd)
            except OSError:
                pass
        tmp.unlink(missing_ok=True)
        raise


@contextmanager
def atomic_staged_path(dest: str | os.PathLike[str]) -> Iterator[Path]:
    """Reserve an exclusive sibling temp path for path-based writers (e.g. DuckDB COPY).

    Creates the staging file via ``O_CREAT | O_EXCL | O_NOFOLLOW``, yields its
    path for the writer to populate, re-checks permissions/symlinks, and
    atomically replaces ``dest``.
    """
    raw = validate_export_filename(os.fspath(dest), dest)
    target = Path(raw)
    fd, tmp, existing_mode = _open_exclusive_temp(target)
    os.close(fd)
    try:
        yield tmp
        if os.name == "posix":
            open_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            check_fd = os.open(str(tmp), open_flags)
            try:
                if existing_mode is not None:
                    os.fchmod(check_fd, existing_mode)
                os.fsync(check_fd)
            finally:
                os.close(check_fd)
        _publish_temp(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def atomic_write_empty(dest: str | os.PathLike[str]) -> None:
    """Atomically write an empty 0-byte regular file to ``dest``, refusing symlinks."""
    with atomic_binary_writer(dest):
        pass


def polars_write_atomic(
    df: Any,
    writer_method: str,
    dest: str | os.PathLike[str],
    **write_options: Any,
) -> None:
    """Invoke a Polars ``df.write_*`` method onto an atomic local file handle.

    Pins ``credential_provider=None`` for writers that accept it and refuses
    caller overrides of ``credential_provider`` or ``storage_options``.
    """
    disallowed = sorted(_DISALLOWED_POLARS_WRITE_OPTIONS.intersection(write_options))
    if disallowed:
        raise ValueError(f"Cloud storage options {disallowed} are disabled for local file exports.")
    opts = dict(write_options)
    if writer_method in _POLARS_CREDENTIAL_WRITERS:
        opts["credential_provider"] = None
    with atomic_binary_writer(dest) as fh:
        getattr(df, writer_method)(fh, **opts)
