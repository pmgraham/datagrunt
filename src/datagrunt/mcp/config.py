"""Validated, immutable configuration for the datagrunt MCP server."""

from __future__ import annotations

import ipaddress
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

from datagrunt.mcp.exceptions import ConfigurationError

__all__ = [
    "DEFAULT_MAX_CHARS",
    "DEFAULT_MAX_CONCURRENT_TOOLS",
    "DEFAULT_MAX_FILE_BYTES",
    "DEFAULT_MAX_ROWS",
    "DEFAULT_MAX_SQL_MEMORY",
    "DEFAULT_MAX_SQL_RESULT_BYTES",
    "DEFAULT_RATE_LIMIT_RPM",
    "DEFAULT_SQL_TIMEOUT_S",
    "HTTPSettings",
    "MAX_ALLOWED_OFFSET",
    "MAX_ALLOWED_SQL_RESULT_BYTES",
    "MCPServerConfig",
    "MIN_AUTH_TOKEN_LENGTH",
    "SQL_MEMORY_RE",
    "is_loopback_host",
]

DEFAULT_MAX_ROWS = 200
MAX_ALLOWED_ROWS = 10_000
MAX_ALLOWED_OFFSET = 100_000
DEFAULT_MAX_CHARS = 100_000
MIN_ALLOWED_CHARS = 1_000
MAX_ALLOWED_CHARS = 1_000_000
DEFAULT_MAX_FILE_BYTES = 250 * 1024 * 1024
DEFAULT_MAX_SQL_MEMORY = "512MB"
DEFAULT_MAX_SQL_RESULT_BYTES = 4 * 1024 * 1024
MAX_ALLOWED_SQL_RESULT_BYTES = 50 * 1024 * 1024
DEFAULT_SQL_TIMEOUT_S = 30.0
DEFAULT_MAX_CONCURRENT_TOOLS = 8
DEFAULT_RATE_LIMIT_RPM = 120
DEFAULT_MAX_REQUEST_BODY_BYTES = 4 * 1024 * 1024
MIN_AUTH_TOKEN_LENGTH = 16

_SQL_MEMORY_RE = re.compile(r"^[1-9][0-9]{0,5}(KB|MB|GB)$")
SQL_MEMORY_RE = _SQL_MEMORY_RE


def _require_int_range(name: str, value: object, *, minimum: int, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigurationError(f"{name} must be an integer, got {type(value).__name__}")
    if value < minimum:
        raise ConfigurationError(f"{name} must be >= {minimum}, got {value}")
    if maximum is not None and value > maximum:
        raise ConfigurationError(f"{name} must be <= {maximum}, got {value}")
    return value


def _require_bool(name: str, value: object) -> bool:
    if not isinstance(value, bool):
        raise ConfigurationError(f"{name} must be a bool, got {type(value).__name__}")
    return value


def is_loopback_host(host: str) -> bool:
    """Return True when ``host`` names a loopback address (``localhost``, ``127.x``, ``::1``)."""
    cleaned = host.strip().lower()
    if cleaned == "localhost":
        return True
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    try:
        return ipaddress.ip_address(cleaned).is_loopback
    except ValueError:
        return False


def _resolve_existing_dir(raw: str | Path, *, label: str) -> Path:
    if not isinstance(raw, (str, Path)):
        raise ConfigurationError(f"{label} must be a str or Path, got {type(raw).__name__}")
    text = str(raw)
    if "\x00" in text or not text.strip():
        raise ConfigurationError(f"{label} must be a non-empty path without NUL bytes")
    candidate = Path(text).expanduser()
    try:
        resolved = candidate.resolve(strict=True)
    except OSError as exc:
        raise ConfigurationError(f"{label} does not exist or is not accessible: {raw}") from exc
    if not resolved.is_dir():
        raise ConfigurationError(f"{label} must be an existing directory: {raw}")
    return resolved


@dataclass(frozen=True, slots=True)
class HTTPSettings:
    """Self-hosted Streamable HTTP transport settings."""

    host: str = "127.0.0.1"
    port: int = 8000
    path: str = "/mcp"
    auth_token: str | None = field(default=None, repr=False)
    allow_insecure_no_auth: bool = False
    stateless_http: bool = False
    json_response: bool = False
    allowed_hosts: tuple[str, ...] = ()
    allowed_origins: tuple[str, ...] = ()
    allow_unrestricted_hosts: bool = False
    trust_proxy_headers: bool = False
    trusted_proxies: tuple[str, ...] = ()
    rate_limit_rpm: int = DEFAULT_RATE_LIMIT_RPM
    max_request_body_bytes: int = DEFAULT_MAX_REQUEST_BODY_BYTES

    def __post_init__(self) -> None:
        if not isinstance(self.host, str) or not self.host.strip() or "\x00" in self.host:
            raise ConfigurationError("http.host must be a non-empty string")
        _require_int_range("http.port", self.port, minimum=1, maximum=65535)
        if not isinstance(self.path, str) or not self.path.startswith("/") or "\x00" in self.path or " " in self.path:
            raise ConfigurationError("http.path must start with '/' and contain no whitespace or NUL bytes")
        if self.auth_token is not None:
            if not isinstance(self.auth_token, str) or not self.auth_token.strip():
                raise ConfigurationError("http.auth_token must be a non-empty string or None")
            if any(ch in self.auth_token for ch in ("\r", "\n", "\x00")):
                raise ConfigurationError("http.auth_token must not contain control characters")
            if len(self.auth_token) < MIN_AUTH_TOKEN_LENGTH:
                raise ConfigurationError(
                    f"http.auth_token must be at least {MIN_AUTH_TOKEN_LENGTH} characters long for adequate entropy"
                )
        _require_bool("http.allow_insecure_no_auth", self.allow_insecure_no_auth)
        _require_bool("http.allow_unrestricted_hosts", self.allow_unrestricted_hosts)
        _require_bool("http.trust_proxy_headers", self.trust_proxy_headers)
        _require_bool("http.stateless_http", self.stateless_http)
        _require_bool("http.json_response", self.json_response)
        _require_int_range("http.rate_limit_rpm", self.rate_limit_rpm, minimum=0, maximum=100_000)
        _require_int_range(
            "http.max_request_body_bytes",
            self.max_request_body_bytes,
            minimum=1024,
            maximum=100 * 1024 * 1024,
        )
        object.__setattr__(self, "allowed_hosts", tuple(str(h).strip() for h in self.allowed_hosts if str(h).strip()))
        object.__setattr__(
            self, "allowed_origins", tuple(str(o).strip() for o in self.allowed_origins if str(o).strip())
        )
        cleaned_proxies = tuple(str(p).strip() for p in self.trusted_proxies if str(p).strip())
        for proxy in cleaned_proxies:
            try:
                ipaddress.ip_network(proxy, strict=False)
            except ValueError as exc:
                raise ConfigurationError(
                    f"http.trusted_proxies entry {proxy!r} must be a valid IP address or CIDR network"
                ) from exc
        if self.trust_proxy_headers and not cleaned_proxies:
            raise ConfigurationError(
                "http.trusted_proxies must specify at least one trusted proxy IP or CIDR when "
                "http.trust_proxy_headers=True"
            )
        object.__setattr__(self, "trusted_proxies", cleaned_proxies)

    def validate_for_hosting(self) -> None:
        """Fail closed when binding non-loopback without authentication."""
        if not is_loopback_host(self.host) and self.auth_token is None and not self.allow_insecure_no_auth:
            raise ConfigurationError(
                f"Refusing to bind Streamable HTTP to non-loopback host {self.host!r} without bearer "
                "authentication. Set DATAGRUNT_MCP_AUTH_TOKEN (or --auth-token-env), bind to 127.0.0.1, "
                "or pass --allow-insecure-no-auth when running behind an authenticating reverse proxy."
            )


@dataclass(frozen=True, slots=True)
class MCPServerConfig:
    """Validated runtime configuration for a datagrunt MCP server."""

    roots: tuple[Path, ...] = ()
    allow_writes: bool = False
    output_dir: Path | None = None
    max_rows: int = DEFAULT_MAX_ROWS
    max_chars: int = DEFAULT_MAX_CHARS
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES
    max_sql_memory: str = DEFAULT_MAX_SQL_MEMORY
    max_sql_result_bytes: int = DEFAULT_MAX_SQL_RESULT_BYTES
    sql_timeout_s: float = DEFAULT_SQL_TIMEOUT_S
    max_concurrent_tools: int = DEFAULT_MAX_CONCURRENT_TOOLS
    pdf_sandbox: bool = True
    pdf_workers: int = 1
    enable_pdf: bool = True
    http: HTTPSettings = field(default_factory=HTTPSettings)

    def __post_init__(self) -> None:
        raw_roots: Sequence[str | Path] = self.roots if self.roots else (Path.cwd(),)
        resolved_roots: list[Path] = []
        seen: set[Path] = set()
        for entry in raw_roots:
            resolved = _resolve_existing_dir(entry, label="root")
            if resolved not in seen:
                seen.add(resolved)
                resolved_roots.append(resolved)
        if not resolved_roots:
            raise ConfigurationError("At least one root directory must be configured")
        object.__setattr__(self, "roots", tuple(resolved_roots))

        _require_bool("allow_writes", self.allow_writes)
        if self.output_dir is not None:
            resolved_out = _resolve_existing_dir(self.output_dir, label="output_dir")
            object.__setattr__(self, "output_dir", resolved_out)

        _require_int_range("max_rows", self.max_rows, minimum=1, maximum=MAX_ALLOWED_ROWS)
        _require_int_range("max_chars", self.max_chars, minimum=MIN_ALLOWED_CHARS, maximum=MAX_ALLOWED_CHARS)
        _require_int_range("max_file_bytes", self.max_file_bytes, minimum=1024)
        if not isinstance(self.max_sql_memory, str) or not _SQL_MEMORY_RE.match(self.max_sql_memory):
            raise ConfigurationError(
                f"max_sql_memory must match '<positive int>(KB|MB|GB)' (e.g. '512MB'), got {self.max_sql_memory!r}"
            )
        _require_int_range(
            "max_sql_result_bytes",
            self.max_sql_result_bytes,
            minimum=1024,
            maximum=MAX_ALLOWED_SQL_RESULT_BYTES,
        )
        if (
            isinstance(self.sql_timeout_s, bool)
            or not isinstance(self.sql_timeout_s, (int, float))
            or not (0.1 <= float(self.sql_timeout_s) <= 300.0)
        ):
            raise ConfigurationError(f"sql_timeout_s must be between 0.1 and 300.0 seconds, got {self.sql_timeout_s!r}")
        object.__setattr__(self, "sql_timeout_s", float(self.sql_timeout_s))
        _require_int_range("max_concurrent_tools", self.max_concurrent_tools, minimum=1, maximum=64)
        _require_bool("pdf_sandbox", self.pdf_sandbox)
        _require_int_range("pdf_workers", self.pdf_workers, minimum=1, maximum=16)
        _require_bool("enable_pdf", self.enable_pdf)
        if not isinstance(self.http, HTTPSettings):
            raise ConfigurationError(f"http must be an HTTPSettings instance, got {type(self.http).__name__}")

    @property
    def write_roots(self) -> tuple[Path, ...]:
        """Canonical directories permitted for file writes, or empty when writes are disabled."""
        if not self.allow_writes:
            return ()
        if self.output_dir is not None:
            return (self.output_dir,)
        return self.roots
