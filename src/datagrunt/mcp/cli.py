"""CLI entrypoint for standing up and self-hosting the datagrunt MCP server (#526)."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal, cast

from datagrunt.mcp.config import (
    DEFAULT_MAX_CHARS,
    DEFAULT_MAX_CONCURRENT_TOOLS,
    DEFAULT_MAX_FILE_BYTES,
    DEFAULT_MAX_ROWS,
    DEFAULT_MAX_SQL_MEMORY,
    DEFAULT_RATE_LIMIT_RPM,
    DEFAULT_SQL_TIMEOUT_S,
    HTTPSettings,
    MCPServerConfig,
)
from datagrunt.mcp.exceptions import ConfigurationError

__all__ = [
    "build_parser",
    "config_from_args",
    "main",
]

_DEFAULT_AUTH_TOKEN_ENV = "DATAGRUNT_MCP_AUTH_TOKEN"


def _env_bool(env: Mapping[str, str], key: str, default: bool = False) -> bool:
    raw = env.get(key)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_int(env: Mapping[str, str], key: str, default: int) -> int:
    raw = env.get(key)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise ConfigurationError(f"Environment variable {key} must be an integer, got {raw!r}") from exc


def _env_float(env: Mapping[str, str], key: str, default: float) -> float:
    raw = env.get(key)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw.strip())
    except ValueError as exc:
        raise ConfigurationError(f"Environment variable {key} must be a number, got {raw!r}") from exc


def _env_list(env: Mapping[str, str], key: str, sep: str = ",") -> list[str]:
    raw = env.get(key)
    if not raw:
        return []
    return [part.strip() for part in raw.split(sep) if part.strip()]


def build_parser(env: Mapping[str, str] | None = None) -> argparse.ArgumentParser:
    """Construct the ``datagrunt-mcp`` CLI argument parser."""
    environ = os.environ if env is None else env
    default_transport = environ.get("DATAGRUNT_MCP_TRANSPORT", "stdio").strip() or "stdio"
    default_host = environ.get("DATAGRUNT_MCP_HOST", "127.0.0.1").strip() or "127.0.0.1"
    default_path = environ.get("DATAGRUNT_MCP_PATH", "/mcp").strip() or "/mcp"
    default_sql_mem = environ.get("DATAGRUNT_MCP_MAX_SQL_MEMORY", DEFAULT_MAX_SQL_MEMORY).strip()
    default_log_level = environ.get("DATAGRUNT_MCP_LOG_LEVEL", "WARNING").strip().upper() or "WARNING"

    parser = argparse.ArgumentParser(
        prog="datagrunt-mcp",
        description=(
            "Run the self-hostable datagrunt MCP server for deterministic CSV, Excel, Parquet, and PDF agent tools."
        ),
    )
    parser.add_argument(
        "--transport",
        choices=("stdio", "streamable-http"),
        default=default_transport if default_transport in ("stdio", "streamable-http") else "stdio",
        help="MCP transport mode (default: stdio, or DATAGRUNT_MCP_TRANSPORT).",
    )
    parser.add_argument(
        "--root",
        dest="roots",
        action="append",
        default=None,
        metavar="DIR",
        help=(
            "Allowed root directory for sandboxed file access. Repeat for multiple roots. "
            "Defaults to DATAGRUNT_MCP_ROOTS (pathsep-delimited) or current working directory."
        ),
    )
    parser.add_argument(
        "--allow-writes",
        action="store_true",
        default=_env_bool(environ, "DATAGRUNT_MCP_ALLOW_WRITES", False),
        help="Enable write/export tools (convert_file, pdf_export). Disabled by default.",
    )
    parser.add_argument(
        "--output-dir",
        default=environ.get("DATAGRUNT_MCP_OUTPUT_DIR") or None,
        metavar="DIR",
        help="Dedicated directory confining all write/export tool outputs when --allow-writes is set.",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=None,
        help=f"Maximum rows returned per tool call (default: {DEFAULT_MAX_ROWS}, or DATAGRUNT_MCP_MAX_ROWS).",
    )
    parser.add_argument(
        "--max-chars",
        type=int,
        default=None,
        help=f"Maximum characters returned by Markdown tools (default: {DEFAULT_MAX_CHARS}).",
    )
    parser.add_argument(
        "--max-file-bytes",
        type=int,
        default=None,
        help=f"Maximum file size in bytes for full loads/SQL (default: {DEFAULT_MAX_FILE_BYTES}).",
    )
    parser.add_argument(
        "--max-sql-memory",
        default=default_sql_mem or DEFAULT_MAX_SQL_MEMORY,
        help=f"DuckDB memory cap per query (default: {DEFAULT_MAX_SQL_MEMORY}).",
    )
    parser.add_argument(
        "--sql-timeout-s",
        type=float,
        default=None,
        help=f"Per-query DuckDB CPU timeout in seconds (default: {DEFAULT_SQL_TIMEOUT_S}).",
    )
    parser.add_argument(
        "--max-concurrent-tools",
        type=int,
        default=None,
        help=f"Maximum concurrent in-flight tool executions (default: {DEFAULT_MAX_CONCURRENT_TOOLS}).",
    )
    parser.add_argument(
        "--disable-pdf",
        action="store_true",
        default=_env_bool(environ, "DATAGRUNT_MCP_DISABLE_PDF", False),
        help="Disable PDF tools even if the [pdf] extra is installed.",
    )
    parser.add_argument(
        "--no-pdf-sandbox",
        action="store_true",
        default=_env_bool(environ, "DATAGRUNT_MCP_NO_PDF_SANDBOX", False),
        help="Run PDFium in-process instead of memory-capped worker subprocesses.",
    )
    parser.add_argument(
        "--pdf-workers",
        type=int,
        default=None,
        help="Worker count for PDF extraction (default: 1).",
    )

    http_group = parser.add_argument_group("Streamable HTTP hosting options")
    http_group.add_argument(
        "--host",
        default=default_host,
        help="Bind host for streamable-http transport (default: 127.0.0.1).",
    )
    http_group.add_argument(
        "--port",
        type=int,
        default=None,
        help="Bind port for streamable-http transport (default: 8000, or DATAGRUNT_MCP_PORT).",
    )
    http_group.add_argument(
        "--path",
        default=default_path,
        help="HTTP endpoint path for streamable-http transport (default: /mcp).",
    )
    http_group.add_argument(
        "--auth-token-env",
        default=_DEFAULT_AUTH_TOKEN_ENV,
        metavar="ENV_VAR",
        help=(
            f"Name of environment variable holding the HTTP Bearer token (default: {_DEFAULT_AUTH_TOKEN_ENV}). "
            "Tokens are never passed directly on the command line."
        ),
    )
    http_group.add_argument(
        "--allow-insecure-no-auth",
        action="store_true",
        default=_env_bool(environ, "DATAGRUNT_MCP_ALLOW_INSECURE_NO_AUTH", False),
        help="Allow binding streamable-http to a non-loopback host without Bearer auth (e.g. behind an auth proxy).",
    )
    http_group.add_argument(
        "--stateless-http",
        action="store_true",
        default=_env_bool(environ, "DATAGRUNT_MCP_STATELESS_HTTP", False),
        help="Run Streamable HTTP in stateless mode (recommended for horizontal scaling).",
    )
    http_group.add_argument(
        "--json-response",
        action="store_true",
        default=_env_bool(environ, "DATAGRUNT_MCP_JSON_RESPONSE", False),
        help="Return JSON responses instead of SSE streams over Streamable HTTP.",
    )
    http_group.add_argument(
        "--allowed-host",
        dest="allowed_hosts",
        action="append",
        default=None,
        metavar="HOST",
        help="Allowed Host header for DNS rebinding protection (repeatable, or DATAGRUNT_MCP_ALLOWED_HOSTS).",
    )
    http_group.add_argument(
        "--allowed-origin",
        dest="allowed_origins",
        action="append",
        default=None,
        metavar="ORIGIN",
        help="Allowed Origin header for DNS rebinding protection (repeatable, or DATAGRUNT_MCP_ALLOWED_ORIGINS).",
    )
    http_group.add_argument(
        "--allow-unrestricted-hosts",
        action="store_true",
        default=_env_bool(environ, "DATAGRUNT_MCP_ALLOW_UNRESTRICTED_HOSTS", False),
        help=(
            "Explicitly opt in to disabling DNS-rebinding Host/Origin validation on non-loopback binds "
            "when no --allowed-host or --allowed-origin is set (e.g. behind a reverse proxy enforcing Host)."
        ),
    )
    http_group.add_argument(
        "--trust-proxy-headers",
        action="store_true",
        default=_env_bool(environ, "DATAGRUNT_MCP_TRUST_PROXY_HEADERS", False),
        help=(
            "Trust X-Forwarded-For from --trusted-proxy peers for per-client rate limiting "
            "(requires --trusted-proxy or DATAGRUNT_MCP_TRUSTED_PROXIES)."
        ),
    )
    http_group.add_argument(
        "--trusted-proxy",
        dest="trusted_proxies",
        action="append",
        default=None,
        metavar="IP_OR_CIDR",
        help=(
            "Trusted reverse-proxy IP or CIDR allowed to supply X-Forwarded-For "
            "(repeatable, or comma-separated DATAGRUNT_MCP_TRUSTED_PROXIES)."
        ),
    )
    http_group.add_argument(
        "--rate-limit-rpm",
        type=int,
        default=None,
        help=f"Per-client HTTP requests per minute cap (0 disables; default: {DEFAULT_RATE_LIMIT_RPM}).",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default=default_log_level if default_log_level in ("DEBUG", "INFO", "WARNING", "ERROR") else "WARNING",
        help="Logging level written strictly to stderr (default: WARNING).",
    )
    return parser


def config_from_args(
    args: argparse.Namespace,
    env: Mapping[str, str] | None = None,
) -> tuple[MCPServerConfig, Literal["stdio", "streamable-http"], str]:
    """Build a validated :class:`MCPServerConfig` from parsed CLI args and environment."""
    environ = os.environ if env is None else env

    raw_roots: list[str]
    if args.roots:
        raw_roots = list(args.roots)
    else:
        raw_roots = _env_list(environ, "DATAGRUNT_MCP_ROOTS", sep=os.pathsep)
    roots = tuple(Path(r) for r in raw_roots)

    output_dir = Path(args.output_dir) if args.output_dir else None
    max_rows = (
        args.max_rows if args.max_rows is not None else _env_int(environ, "DATAGRUNT_MCP_MAX_ROWS", DEFAULT_MAX_ROWS)
    )
    max_chars = (
        args.max_chars
        if args.max_chars is not None
        else _env_int(environ, "DATAGRUNT_MCP_MAX_CHARS", DEFAULT_MAX_CHARS)
    )
    max_file_bytes = (
        args.max_file_bytes
        if args.max_file_bytes is not None
        else _env_int(environ, "DATAGRUNT_MCP_MAX_FILE_BYTES", DEFAULT_MAX_FILE_BYTES)
    )
    pdf_workers = (
        args.pdf_workers if args.pdf_workers is not None else _env_int(environ, "DATAGRUNT_MCP_PDF_WORKERS", 1)
    )
    sql_timeout_s = (
        args.sql_timeout_s
        if args.sql_timeout_s is not None
        else _env_float(environ, "DATAGRUNT_MCP_SQL_TIMEOUT_S", DEFAULT_SQL_TIMEOUT_S)
    )
    max_concurrent_tools = (
        args.max_concurrent_tools
        if args.max_concurrent_tools is not None
        else _env_int(environ, "DATAGRUNT_MCP_MAX_CONCURRENT_TOOLS", DEFAULT_MAX_CONCURRENT_TOOLS)
    )
    port = args.port if args.port is not None else _env_int(environ, "DATAGRUNT_MCP_PORT", 8000)
    rate_limit_rpm = (
        args.rate_limit_rpm
        if args.rate_limit_rpm is not None
        else _env_int(environ, "DATAGRUNT_MCP_RATE_LIMIT_RPM", DEFAULT_RATE_LIMIT_RPM)
    )

    auth_token_env = str(args.auth_token_env).strip()
    raw_token = environ.get(auth_token_env) if auth_token_env else None
    auth_token = raw_token.strip() if raw_token and raw_token.strip() else None

    allowed_hosts = tuple(
        args.allowed_hosts if args.allowed_hosts else _env_list(environ, "DATAGRUNT_MCP_ALLOWED_HOSTS", sep=",")
    )
    allowed_origins = tuple(
        args.allowed_origins if args.allowed_origins else _env_list(environ, "DATAGRUNT_MCP_ALLOWED_ORIGINS", sep=",")
    )
    trusted_proxies = tuple(
        args.trusted_proxies if args.trusted_proxies else _env_list(environ, "DATAGRUNT_MCP_TRUSTED_PROXIES", sep=",")
    )

    http_settings = HTTPSettings(
        host=args.host,
        port=port,
        path=args.path,
        auth_token=auth_token,
        allow_insecure_no_auth=bool(args.allow_insecure_no_auth),
        allow_unrestricted_hosts=bool(args.allow_unrestricted_hosts),
        trust_proxy_headers=bool(args.trust_proxy_headers),
        trusted_proxies=trusted_proxies,
        stateless_http=bool(args.stateless_http),
        json_response=bool(args.json_response),
        allowed_hosts=allowed_hosts,
        allowed_origins=allowed_origins,
        rate_limit_rpm=rate_limit_rpm,
    )

    config = MCPServerConfig(
        roots=roots,
        allow_writes=bool(args.allow_writes),
        output_dir=output_dir,
        max_rows=max_rows,
        max_chars=max_chars,
        max_file_bytes=max_file_bytes,
        max_sql_memory=args.max_sql_memory,
        sql_timeout_s=sql_timeout_s,
        max_concurrent_tools=max_concurrent_tools,
        pdf_sandbox=not bool(args.no_pdf_sandbox),
        pdf_workers=pdf_workers,
        enable_pdf=not bool(args.disable_pdf),
        http=http_settings,
    )
    transport = cast(Literal["stdio", "streamable-http"], args.transport)
    return config, transport, str(args.log_level)


def main(argv: Sequence[str] | None = None, *, env: Mapping[str, str] | None = None) -> int:
    """Entrypoint for ``datagrunt-mcp`` and ``python -m datagrunt.mcp``."""
    environ = os.environ if env is None else env
    parser = build_parser(environ)
    args = parser.parse_args(argv)

    # Always log strictly to stderr so stdio JSON-RPC framing on stdout stays intact.
    logging.basicConfig(
        stream=sys.stderr,
        level=getattr(logging, args.log_level, logging.WARNING),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        config, transport, log_level = config_from_args(args, environ)
        if transport == "streamable-http":
            config.http.validate_for_hosting()
    except ConfigurationError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    from datagrunt.mcp import run_server

    try:
        run_server(config, transport=transport, log_level=log_level)
    except ImportError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    except ConfigurationError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2
    return 0
