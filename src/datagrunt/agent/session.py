"""Hardened atomic JSON session persistence with Pydantic validation and migration registry (#528, I18).

Sessions are written atomically (``O_EXCL`` temp file with ``0600`` mode ->
``fsync`` -> ``os.replace``) with a strict field allowlist that excludes
secrets, auth headers, and endpoint credentials, and fail closed on unsupported
future schema versions.
"""

from __future__ import annotations

import errno
import json
import os
import secrets
import stat
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from datagrunt.agent.exceptions import SessionError
from datagrunt.agent.types import SESSION_FORMAT_VERSION, AgentMessage, AgentStep, TokenUsage

__all__ = [
    "MAX_SESSION_BYTES",
    "SESSION_MIGRATIONS",
    "SessionData",
    "atomic_write_private_text",
    "load_session",
    "save_session",
]

MAX_SESSION_BYTES = 16 * 1024 * 1024
"""Maximum allowed persisted session file size in bytes (16 MiB)."""

SESSION_MIGRATIONS: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {}
"""Explicit version-to-version migration registry; unknown/future versions fail closed."""


class _ToolCallModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    call_id: str
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    provider_call_id: str | None = None


class _ToolResultModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    call_id: str
    name: str
    content: str
    is_error: bool = False
    truncated: bool = False
    byte_count: int = 0
    provenance: dict[str, Any] = Field(default_factory=dict)


class _ProviderStateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    provider_kind: str
    model_family: str
    payload: dict[str, Any] = Field(default_factory=dict)


class _MessageModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role: str
    content: str = ""
    tool_calls: list[_ToolCallModel] = Field(default_factory=list)
    tool_result: _ToolResultModel | None = None
    provider_state: _ProviderStateModel | None = None


class _StepModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    step_index: int
    kind: str
    timestamp: str
    duration_ms: float = 0.0
    detail: dict[str, Any] = Field(default_factory=dict)


class _UsageModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    estimated: bool = False


class _SessionDocumentModel(BaseModel):
    """Strict allowlist session file schema (forbids secrets, headers, and unknown keys)."""

    model_config = ConfigDict(extra="forbid")
    session_format_version: str
    session_id: str
    created_at: str
    updated_at: str
    model: str
    system_prompt_version: str
    system_prompt_sha256: str
    usage: _UsageModel = Field(default_factory=_UsageModel)
    messages: list[_MessageModel] = Field(default_factory=list)
    steps: list[_StepModel] = Field(default_factory=list)


class SessionData:
    """In-memory representation of a persisted multi-turn agent session."""

    def __init__(
        self,
        *,
        session_id: str,
        model: str,
        system_prompt_version: str,
        system_prompt_sha256: str,
        messages: list[AgentMessage] | None = None,
        steps: list[AgentStep] | None = None,
        usage: TokenUsage | None = None,
        created_at: str | None = None,
        updated_at: str | None = None,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        self.session_format_version = SESSION_FORMAT_VERSION
        self.session_id = session_id
        self.created_at = created_at or now
        self.updated_at = updated_at or now
        self.model = model
        self.system_prompt_version = system_prompt_version
        self.system_prompt_sha256 = system_prompt_sha256
        self.usage = usage or TokenUsage()
        self.messages: list[AgentMessage] = list(messages or [])
        self.steps: list[AgentStep] = list(steps or [])

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_format_version": self.session_format_version,
            "session_id": self.session_id,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "model": self.model,
            "system_prompt_version": self.system_prompt_version,
            "system_prompt_sha256": self.system_prompt_sha256,
            "usage": self.usage.to_dict(),
            "messages": [m.to_dict() for m in self.messages],
            "steps": [s.to_dict() for s in self.steps],
        }


def _fsync_dir(directory: Path) -> None:
    if os.name != "posix":  # pragma: no cover - platform specific
        return
    try:
        fd = os.open(str(directory), os.O_RDONLY)
    except OSError:  # pragma: no cover
        return
    try:
        os.fsync(fd)
    except OSError:  # pragma: no cover
        pass
    finally:
        os.close(fd)


def atomic_write_private_text(path: str | Path, text: str) -> Path:
    """Atomically write UTF-8 ``text`` to ``path`` with ``0600`` mode and symlink refusal (I18)."""
    target = Path(path)
    if target.is_symlink():
        raise SessionError(f"Refusing to overwrite symlink destination: {target}")
    encoded = text.encode("utf-8")
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.parent / f".{target.name}.{secrets.token_hex(8)}.tmp"

    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(str(tmp_path), flags, 0o600)
    try:
        if os.name == "posix":
            os.fchmod(fd, 0o600)
        view = memoryview(encoded)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    else:
        os.close(fd)

    try:
        if target.is_symlink():
            raise SessionError(f"Refusing to overwrite symlink destination: {target}")
        os.replace(tmp_path, target)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    _fsync_dir(target.parent)
    return target


def save_session(session: SessionData, path: str | Path) -> Path:
    """Validate and atomically write ``session`` to ``path`` with ``0600`` permissions (I18)."""
    target = Path(path)
    session.updated_at = datetime.now(timezone.utc).isoformat()
    payload = session.to_dict()
    try:
        validated = _SessionDocumentModel.model_validate(payload)
    except ValidationError as exc:
        raise SessionError(f"Refusing to write invalid session payload: {exc}") from exc

    text = json.dumps(validated.model_dump(mode="json"), indent=2, ensure_ascii=False) + "\n"
    return atomic_write_private_text(target, text)


def _read_session_bytes(target: Path, *, max_bytes: int) -> bytes:
    """Read a regular, non-symlink session file up to ``max_bytes`` without TOCTOU."""
    if target.is_symlink():
        raise SessionError(f"Refusing to read symlink session file: {target}")

    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    if hasattr(os, "O_NONBLOCK"):
        flags |= os.O_NONBLOCK

    try:
        fd = os.open(str(target), flags)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise SessionError(f"Refusing to read symlink session file: {target}") from exc
        raise SessionError(f"Could not read session file {target}: {exc}") from exc

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise SessionError(f"Session path is not a regular file: {target}")
        if st.st_size > max_bytes:
            raise SessionError(
                f"Session file {target} size ({st.st_size} bytes) exceeds maximum allowed size ({max_bytes} bytes)"
            )

        chunks: list[bytes] = []
        total = 0
        chunk_size = 65_536
        while True:
            remaining = max_bytes - total + 1
            chunk = os.read(fd, min(chunk_size, remaining))
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise SessionError(f"Session file {target} exceeds maximum allowed size ({max_bytes} bytes)")
            chunks.append(chunk)
        return b"".join(chunks)
    except OSError as exc:
        raise SessionError(f"Could not read session file {target}: {exc}") from exc
    finally:
        os.close(fd)


def load_session(path: str | Path, *, max_bytes: int = MAX_SESSION_BYTES) -> SessionData:
    """Load, migrate (if registered), and validate a persisted session JSON file (I18)."""
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
        raise ValueError(f"max_bytes must be a positive integer, got {max_bytes!r}")
    target = Path(path)
    raw_bytes = _read_session_bytes(target, max_bytes=max_bytes)
    try:
        raw_text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SessionError(f"Session file {target} is not valid UTF-8: {exc}") from exc

    try:
        raw_data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise SessionError(f"Session file {target} is not valid JSON: {exc}") from exc

    if not isinstance(raw_data, dict):
        raise SessionError(f"Session file {target} must contain a JSON object")

    version = raw_data.get("session_format_version")
    if not isinstance(version, str):
        raise SessionError(f"Session file {target} is missing string 'session_format_version'")

    # Apply explicit migration chain until current version, else fail closed.
    visited: set[str] = set()
    data = dict(raw_data)
    while version != SESSION_FORMAT_VERSION:
        if version in visited or version not in SESSION_MIGRATIONS:
            raise SessionError(
                f"Unsupported session_format_version {version!r} (supported: {SESSION_FORMAT_VERSION!r})"
            )
        visited.add(version)
        data = SESSION_MIGRATIONS[version](data)
        version = str(data.get("session_format_version", ""))

    try:
        doc = _SessionDocumentModel.model_validate(data)
    except ValidationError as exc:
        raise SessionError(f"Session file {target} failed schema validation: {exc}") from exc

    dumped = doc.model_dump(mode="json")
    return SessionData(
        session_id=doc.session_id,
        model=doc.model,
        system_prompt_version=doc.system_prompt_version,
        system_prompt_sha256=doc.system_prompt_sha256,
        created_at=doc.created_at,
        updated_at=doc.updated_at,
        usage=TokenUsage.from_dict(dumped["usage"]),
        messages=[AgentMessage.from_dict(m) for m in dumped["messages"]],
        steps=[AgentStep.from_dict(s) for s in dumped["steps"]],
    )
