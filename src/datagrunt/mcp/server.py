"""MCP server wiring, Streamable HTTP app factory, and transport runners (#526).

Requires the ``[mcp]`` extra (``uv pip install "datagrunt[mcp]"``).
"""

from __future__ import annotations

import functools
import json
import logging
from collections.abc import Callable
from typing import Any, Literal, TypeVar
from urllib.parse import urlparse

import anyio
import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from datagrunt import __version__
from datagrunt.mcp import tools as mcp_tools
from datagrunt.mcp.config import HTTPSettings, MCPServerConfig, is_loopback_host
from datagrunt.mcp.exceptions import ConfigurationError, DatagruntMCPError
from datagrunt.mcp.http_security import ASGIApp, wrap_http_security
from datagrunt.mcp.sandbox import PathSandbox

__all__ = [
    "create_server",
    "create_streamable_http_app",
    "run_server",
]

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

_READ_ONLY_ANNOTATIONS = ToolAnnotations(
    read_only_hint=True,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=False,
)

_WRITE_ANNOTATIONS = ToolAnnotations(
    read_only_hint=False,
    destructive_hint=True,
    idempotent_hint=True,
    open_world_hint=False,
)

_SERVER_INSTRUCTIONS = (
    "Deterministic data-wrangling tools for CSV, TSV, Excel, Parquet, and PDF files. "
    "All file access is confined to the server's configured sandbox roots. "
    "Use list_files to discover files, inspect_file to examine schema/dialect/structure, "
    "read_sample to preview tabular rows, query_file to run read-only DuckDB SQL against "
    "table 'data' (or the file's db_table), and pdf_to_markdown / pdf_extract_elements "
    "for structured PDF reading. CSV columns are loaded as VARCHAR in DuckDB (preserve, not transform); "
    "use TRY_CAST(...) for numeric or date SQL on CSV files."
)


async def _run_tool(
    limiter: anyio.CapacityLimiter,
    fn: Callable[..., _T],
    *args: Any,
    **kwargs: Any,
) -> _T:
    """Run a synchronous deterministic tool off the event loop with bounded concurrency."""
    bound = functools.partial(fn, *args, **kwargs)
    try:
        return await anyio.to_thread.run_sync(bound, limiter=limiter)
    except (DatagruntMCPError, ValueError, FileNotFoundError, ImportError) as exc:
        raise ToolError(str(exc)) from exc
    except Exception as exc:  # noqa: BLE001 - fail closed without leaking host internals
        logger.exception("Unhandled error in datagrunt MCP tool %s", getattr(fn, "__name__", fn))
        raise ToolError(f"Internal tool execution error ({type(exc).__name__})") from exc


def create_server(config: MCPServerConfig | None = None) -> MCPServer:
    """Create and configure a deterministic :class:`MCPServer` instance.

    Write/export tools (``convert_file``, ``pdf_export``) are only registered when
    ``config.allow_writes`` is ``True``. PDF tools are only registered when
    ``config.enable_pdf`` is ``True``.
    """
    resolved_config = config if config is not None else MCPServerConfig()
    sandbox = PathSandbox(resolved_config)
    limiter = anyio.CapacityLimiter(resolved_config.max_concurrent_tools)

    server = MCPServer(
        name="datagrunt",
        title="Datagrunt Deterministic Data Tools",
        description="Deterministic CSV, Excel, Parquet, and PDF inspection, querying, extraction, and conversion.",
        instructions=_SERVER_INSTRUCTIONS,
        version=__version__,
        website_url="https://www.datagrunt.io/",
    )

    @server.resource(
        "datagrunt://server/info",
        name="server_info",
        title="Datagrunt MCP Server Info",
        description="Capabilities, limits, and active policy flags of this datagrunt MCP server.",
        mime_type="application/json",
    )
    def get_server_info() -> str:
        return json.dumps(mcp_tools.server_info(resolved_config, sandbox), indent=2)

    @server.tool(
        name="list_files",
        title="List Data Files",
        description=(
            "List supported data files (CSV, TSV, Excel, Parquet, PDF, and verified PDF bundles) "
            "inside the server's configured sandbox roots."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    async def list_files(
        directory: str | None = None,
        recursive: bool = False,
        glob: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        return await _run_tool(
            limiter,
            mcp_tools.list_files,
            sandbox,
            directory=directory,
            recursive=recursive,
            glob=glob,
            limit=limit,
        )

    @server.tool(
        name="inspect_file",
        title="Inspect Data File",
        description=(
            "Inspect a CSV, TSV, Excel, Parquet, PDF, or PDF bundle and return deterministic "
            "structural metadata (delimiter/dialect, columns, normalized column names, sheets, "
            "row counts, PDF page/element summaries, and DuckDB table name)."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    async def inspect_file(
        path: str,
        sheet: str | int | None = None,
        lenient: bool = False,
        pdf_ocr: str = "auto",
    ) -> dict[str, Any]:
        return await _run_tool(
            limiter,
            mcp_tools.inspect_file,
            resolved_config,
            sandbox,
            path,
            sheet=sheet,
            lenient=lenient,
            pdf_ocr=pdf_ocr,
        )

    @server.tool(
        name="read_sample",
        title="Read Tabular Sample",
        description=(
            "Read a bounded sample or paginated slice of rows from a CSV, TSV, Excel, or Parquet file. "
            "Supports column selection, offset pagination, and deterministic column name normalization."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    async def read_sample(
        path: str,
        n_rows: int = 20,
        offset: int = 0,
        sheet: str | int | None = None,
        columns: list[str] | None = None,
        normalize_columns: bool = False,
        lenient: bool = False,
    ) -> dict[str, Any]:
        return await _run_tool(
            limiter,
            mcp_tools.read_sample,
            resolved_config,
            sandbox,
            path,
            n_rows=n_rows,
            offset=offset,
            sheet=sheet,
            columns=columns,
            normalize_columns=normalize_columns,
            lenient=lenient,
        )

    @server.tool(
        name="query_file",
        title="Query File With Read-Only SQL",
        description=(
            "Run a read-only DuckDB SQL query against a CSV, TSV, Excel, Parquet, or PDF file "
            "(PDFs expose their structured element frame). Query table 'data' or the file's db_table. "
            "CSV columns are loaded as VARCHAR to preserve raw values; wrap them in TRY_CAST(...) "
            "for numeric or date SQL. External file/network access and mutating SQL are blocked."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    async def query_file(
        path: str,
        sql: str,
        sheet: str | int | None = None,
        normalize_columns: bool = False,
        lenient: bool = False,
        max_rows: int | None = None,
        pdf_ocr: str = "auto",
    ) -> dict[str, Any]:
        return await _run_tool(
            limiter,
            mcp_tools.query_file,
            resolved_config,
            sandbox,
            path,
            sql,
            sheet=sheet,
            normalize_columns=normalize_columns,
            lenient=lenient,
            max_rows=max_rows,
            pdf_ocr=pdf_ocr,
        )

    if resolved_config.allow_writes:

        @server.tool(
            name="convert_file",
            title="Convert Tabular File",
            description=(
                "Convert a CSV, TSV, Excel, or Parquet file to csv, excel, json, jsonl, or parquet "
                "inside the server's configured write root."
            ),
            annotations=_WRITE_ANNOTATIONS,
        )
        async def convert_file(
            path: str,
            output_path: str,
            output_format: str,
            sheet: str | int | None = None,
            all_sheets: bool = False,
            normalize_columns: bool = False,
            lenient: bool = False,
            overwrite: bool = False,
        ) -> dict[str, Any]:
            return await _run_tool(
                limiter,
                mcp_tools.convert_file,
                resolved_config,
                sandbox,
                path,
                output_path,
                output_format,
                sheet=sheet,
                all_sheets=all_sheets,
                normalize_columns=normalize_columns,
                lenient=lenient,
                overwrite=overwrite,
            )

    if resolved_config.enable_pdf:

        @server.tool(
            name="pdf_to_markdown",
            title="Render PDF As Markdown",
            description=(
                "Deterministically render a PDF or verified PDF bundle to Markdown, optionally "
                "slicing by 1-indexed page_start/page_end and bounding output length."
            ),
            annotations=_READ_ONLY_ANNOTATIONS,
        )
        async def pdf_to_markdown(
            path: str,
            page_start: int | None = None,
            page_end: int | None = None,
            include_hidden: bool = False,
            ocr: str = "auto",
            max_chars: int | None = None,
        ) -> dict[str, Any]:
            return await _run_tool(
                limiter,
                mcp_tools.pdf_to_markdown,
                resolved_config,
                sandbox,
                path,
                page_start=page_start,
                page_end=page_end,
                include_hidden=include_hidden,
                ocr=ocr,
                max_chars=max_chars,
            )

        @server.tool(
            name="pdf_extract_elements",
            title="Extract PDF Elements",
            description=(
                "Extract structured elements (heading, paragraph, key_value, table, list, figure) "
                "with bounding boxes, scope paths, hidden-text flags, and table rows from a PDF or bundle."
            ),
            annotations=_READ_ONLY_ANNOTATIONS,
        )
        async def pdf_extract_elements(
            path: str,
            kind: str | None = None,
            page_start: int | None = None,
            page_end: int | None = None,
            include_hidden: bool = False,
            offset: int = 0,
            limit: int = 100,
            ocr: str = "auto",
        ) -> dict[str, Any]:
            return await _run_tool(
                limiter,
                mcp_tools.pdf_extract_elements,
                resolved_config,
                sandbox,
                path,
                kind=kind,
                page_start=page_start,
                page_end=page_end,
                include_hidden=include_hidden,
                offset=offset,
                limit=limit,
                ocr=ocr,
            )

        @server.tool(
            name="pdf_inspect_corpus",
            title="Inspect PDF Corpus",
            description="Load and summarize a verified v5 PDF corpus directory (corpus_manifest.json).",
            annotations=_READ_ONLY_ANNOTATIONS,
        )
        async def pdf_inspect_corpus(corpus_dir: str) -> dict[str, Any]:
            return await _run_tool(limiter, mcp_tools.pdf_inspect_corpus, resolved_config, sandbox, corpus_dir)

        if resolved_config.allow_writes:

            @server.tool(
                name="pdf_export",
                title="Export PDF",
                description=(
                    "Export a PDF (or bundle) to json, jsonl, markdown, parquet, csv, or a checksummed "
                    "v5 bundle inside the server's configured write root."
                ),
                annotations=_WRITE_ANNOTATIONS,
            )
            async def pdf_export(
                path: str,
                output_path: str,
                output_format: str,
                include_hidden: bool = False,
                overwrite: bool = False,
                ocr: str = "auto",
            ) -> dict[str, Any]:
                return await _run_tool(
                    limiter,
                    mcp_tools.pdf_export,
                    resolved_config,
                    sandbox,
                    path,
                    output_path,
                    output_format,
                    include_hidden=include_hidden,
                    overwrite=overwrite,
                    ocr=ocr,
                )

    return server


def _healthz(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok"})


def _host_pattern_is_loopback(host_pat: str) -> bool:
    """Return True when a ``Host`` allowlist pattern (e.g. ``127.0.0.1:*``, ``[::1]:*``) targets loopback."""
    cleaned = host_pat.strip()
    if cleaned.startswith("["):
        end_bracket = cleaned.find("]")
        if end_bracket == -1:
            return False
        return is_loopback_host(cleaned[: end_bracket + 1])
    host_only = cleaned.rsplit(":", 1)[0] if ":" in cleaned else cleaned
    return is_loopback_host(host_only)


def _build_transport_security(http_cfg: HTTPSettings) -> TransportSecuritySettings | None:
    """Build DNS-rebinding protection settings covering all loopback aliases and partial configs."""
    if http_cfg.allowed_hosts or http_cfg.allowed_origins:
        hosts = list(http_cfg.allowed_hosts)
        origins = list(http_cfg.allowed_origins)
        if not hosts:
            # Derive allowed Host patterns from configured Origin URLs so requests aren't 421'd.
            for origin in origins:
                netloc = urlparse(origin).netloc
                if netloc and netloc not in hosts:
                    hosts.append(netloc)
        if not origins:
            # Derive HTTPS-only origins for non-loopback hosts (never plaintext http://);
            # allow both http/https only for explicit loopback host entries.
            for host_pat in hosts:
                schemes = ("http", "https") if _host_pattern_is_loopback(host_pat) else ("https",)
                for scheme in schemes:
                    candidate = f"{scheme}://{host_pat}"
                    if candidate not in origins:
                        origins.append(candidate)
        return TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=hosts,
            allowed_origins=origins,
        )

    if is_loopback_host(http_cfg.host):
        host_token = http_cfg.host.strip().lower()
        if ":" in host_token and not host_token.startswith("["):
            host_token = f"[{host_token}]"
        hosts = list(dict.fromkeys([f"{host_token}:*", "127.0.0.1:*", "localhost:*", "[::1]:*"]))
        origins = list(
            dict.fromkeys([f"http://{host_token}:*", "http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*"])
        )
        return TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=hosts,
            allowed_origins=origins,
        )

    if not http_cfg.allow_unrestricted_hosts:
        raise ConfigurationError(
            f"Refusing to bind Streamable HTTP to non-loopback host {http_cfg.host!r} without "
            "allowed_hosts or allowed_origins configured for DNS-rebinding protection. "
            "Pass --allowed-host (or DATAGRUNT_MCP_ALLOWED_HOSTS), bind to 127.0.0.1, or explicitly "
            "opt in with --allow-unrestricted-hosts when running behind a proxy enforcing Host/Origin checks."
        )

    logger.warning(
        "Streamable HTTP bound to non-loopback host %r with allow_unrestricted_hosts=True and no "
        "allowed_hosts/allowed_origins; DNS-rebinding Host/Origin validation is disabled.",
        http_cfg.host,
    )
    return None


def create_streamable_http_app(config: MCPServerConfig | None = None) -> ASGIApp:
    """Create a hardened Starlette/ASGI Streamable HTTP app ready for Uvicorn/Gunicorn/Docker hosting.

    Fails closed if ``config.http.host`` is non-loopback without ``auth_token``
    (unless ``allow_insecure_no_auth=True`` is explicitly set).
    """
    resolved_config = config if config is not None else MCPServerConfig()
    http_cfg = resolved_config.http
    http_cfg.validate_for_hosting()

    server = create_server(resolved_config)
    transport_security = _build_transport_security(http_cfg)

    app = server.streamable_http_app(
        streamable_http_path=http_cfg.path,
        json_response=http_cfg.json_response,
        stateless_http=http_cfg.stateless_http,
        max_request_body_size=http_cfg.max_request_body_bytes,
        transport_security=transport_security,
        host=http_cfg.host,
    )
    app.routes.insert(0, Route("/healthz", _healthz, methods=["GET", "HEAD"]))

    return wrap_http_security(
        app,
        auth_token=http_cfg.auth_token,
        rate_limit_rpm=http_cfg.rate_limit_rpm,
        trust_proxy_headers=http_cfg.trust_proxy_headers,
        trusted_proxies=http_cfg.trusted_proxies,
    )


def run_server(
    config: MCPServerConfig | None = None,
    *,
    transport: Literal["stdio", "streamable-http"] = "stdio",
    log_level: str = "INFO",
) -> None:
    """Run the datagrunt MCP server over ``stdio`` or self-hosted ``streamable-http``."""
    resolved_config = config if config is not None else MCPServerConfig()
    if transport == "stdio":
        server = create_server(resolved_config)
        server.run(transport="stdio")
        return
    if transport == "streamable-http":
        app = create_streamable_http_app(resolved_config)
        uvicorn.run(
            app,
            host=resolved_config.http.host,
            port=resolved_config.http.port,
            log_level=log_level.lower(),
        )
        return
    raise ValueError(f"Unsupported transport {transport!r}; expected 'stdio' or 'streamable-http'")
