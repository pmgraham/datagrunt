"""Hardened MCP v2 transports and server-initiated capability policies (#528, I23 / I24).

Supports all three locked-in v1 MCP transports:
1. In-process ``mcp.Client(create_server(config))`` (default, zero network).
2. ``stdio`` via ``StdioServerParameters`` with explicit env allowlist so
   provider API keys never leak to child server processes (``I24`` H3).
3. Remote Streamable HTTP via ``streamable_http_client(..., http_client=...)``
   with ``check_endpoint``, loopback ``trust_env=False``, ``max_redirects=0``
   (refusing all redirects), ``_Secret`` headers revealed only at client build,
   and a bounded ``httpx2.AsyncBaseTransport`` enforcing response byte caps
   (``I24`` H1).
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import httpx2
import mcp
import mcp.types as mcp_types
from mcp.client.stdio import DEFAULT_INHERITED_ENV_VARS, StdioServerParameters, get_default_environment
from mcp.client.streamable_http import streamable_http_client

from datagrunt._llm import _Secret, check_endpoint, is_loopback_endpoint
from datagrunt._llm.http import KEY_HEADERS, RESPONSE_MAX_BYTES
from datagrunt.agent.exceptions import UnsupportedTransportError
from datagrunt.agent.security import canonical_tool_definition_sha256
from datagrunt.agent.types import ToolSpec
from datagrunt.mcp.config import MCPServerConfig
from datagrunt.mcp.server import create_server

__all__ = [
    "ElicitationRequest",
    "InProcessMCPTarget",
    "MCPTarget",
    "StdioMCPTarget",
    "StreamableHTTPMCPTarget",
    "build_hardened_http_client",
    "build_stdio_parameters",
    "open_mcp_client",
    "tool_from_mcp",
]

DEFAULT_MAX_SSE_EVENT_SIZE = 1 * 1024 * 1024  # 1 MiB
_MAX_PROGRESS_MESSAGE_CHARS = 256

# Sensitive environment variable patterns never allowed in stdio child env unless explicitly passed.
_SENSITIVE_ENV_SUBSTRINGS = ("API_KEY", "SECRET", "TOKEN", "PASSWORD", "CREDENTIAL", "PRIVATE_KEY")


@dataclass(frozen=True)
class ElicitationRequest:
    """Server-initiated MCP elicitation request passed to a dedicated elicitation callback (I6/I23)."""

    server_id: str
    message: str
    mode: str = "form"
    requested_schema: dict[str, Any] | None = None
    url: str | None = None


@dataclass(frozen=True)
class InProcessMCPTarget:
    """In-process ``datagrunt`` MCP server (default, zero subprocesses, zero network)."""

    config: MCPServerConfig | None = None
    server_id: str = "in-process:datagrunt"


@dataclass(frozen=True)
class StdioMCPTarget:
    """Subprocess ``stdio`` MCP server with explicit environment allowlist (I24 H3)."""

    command: str
    args: tuple[str, ...] = ()
    env: Mapping[str, str] = field(default_factory=dict, repr=False)
    cwd: str | Path | None = None
    server_id: str | None = None

    def resolved_server_id(self) -> str:
        if self.server_id:
            return self.server_id
        return f"stdio:{self.command}:{' '.join(self.args)}".rstrip(":")


@dataclass(frozen=True)
class StreamableHTTPMCPTarget:
    """Remote Streamable HTTP MCP server with datagrunt egress hardening (I24 H1)."""

    url: str
    headers: Mapping[str, str | _Secret] = field(default_factory=dict, repr=False)
    allow_insecure_http: bool = False
    max_response_bytes: int = RESPONSE_MAX_BYTES
    max_sse_event_size: int = DEFAULT_MAX_SSE_EVENT_SIZE
    timeout_s: float = 30.0
    read_timeout_s: float = 300.0
    server_id: str | None = None

    def normalized_url(self) -> str:
        try:
            return check_endpoint(self.url, allow_insecure_http=self.allow_insecure_http)
        except Exception as exc:
            raise UnsupportedTransportError(f"Refused remote MCP endpoint URL: {exc}") from exc

    def resolved_server_id(self) -> str:
        if self.server_id:
            return self.server_id
        return f"http:{self.normalized_url()}"


MCPTarget = InProcessMCPTarget | StdioMCPTarget | StreamableHTTPMCPTarget


class _BoundedAsyncByteStream(httpx2.AsyncByteStream):
    """Wraps an ``httpx2.AsyncByteStream`` and aborts if cumulative bytes exceed ``max_bytes``."""

    def __init__(self, inner: httpx2.AsyncByteStream, max_bytes: int) -> None:
        self._inner = inner
        self._max_bytes = max_bytes
        self._seen = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self._inner:
            self._seen += len(chunk)
            if self._seen > self._max_bytes:
                await self._inner.aclose()
                raise httpx2.StreamError(f"MCP HTTP response exceeded {self._max_bytes} byte cap")
            yield chunk

    async def aclose(self) -> None:
        await self._inner.aclose()


class _BoundedAsyncTransport(httpx2.AsyncBaseTransport):
    """Enforces ``max_response_bytes`` on every HTTP response and stream (I24 H1)."""

    def __init__(self, inner: httpx2.AsyncBaseTransport, *, max_bytes: int) -> None:
        self._inner = inner
        self._max_bytes = max_bytes

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        # C-1: Force uncompressed responses so transport byte caps cannot be bypassed by decompression bombs.
        request.headers["accept-encoding"] = "identity"
        response = await self._inner.handle_async_request(request)
        raw_encodings = response.headers.get_list("content-encoding")
        for header_val in raw_encodings:
            for token in header_val.split(","):
                enc = token.strip().lower()
                if enc and enc != "identity":
                    await response.aclose()
                    raise httpx2.StreamError(
                        f"Refused compressed MCP HTTP response (Content-Encoding: {enc!r}); only 'identity' is allowed"
                    )
        content_length = response.headers.get("content-length")
        if content_length is not None:
            try:
                declared = int(content_length)
            except ValueError:
                declared = -1
            if declared > self._max_bytes:
                await response.aclose()
                raise httpx2.StreamError(
                    f"MCP HTTP response Content-Length ({declared}) exceeded {self._max_bytes} byte cap"
                )
        bounded_stream = _BoundedAsyncByteStream(cast(httpx2.AsyncByteStream, response.stream), self._max_bytes)
        return httpx2.Response(
            status_code=response.status_code,
            headers=response.headers,
            stream=bounded_stream,
            request=request,
            extensions=response.extensions,
        )

    async def aclose(self) -> None:
        await self._inner.aclose()


def _reveal_mcp_headers(headers: Mapping[str, str | _Secret]) -> dict[str, str]:
    out: dict[str, str] = {}
    for key, val in headers.items():
        if key.lower() in KEY_HEADERS and not isinstance(val, _Secret):
            raise UnsupportedTransportError(
                f"Sensitive MCP HTTP header {key!r} must be passed as datagrunt._llm.Secret, not plain str"
            )
        out[key] = val.reveal() if isinstance(val, _Secret) else val
    return out


def build_hardened_http_client(target: StreamableHTTPMCPTarget) -> tuple[str, httpx2.AsyncClient]:
    """Construct an ``httpx2.AsyncClient`` enforcing I24 H1 egress and byte-cap policy."""
    normalized = target.normalized_url()
    loopback = is_loopback_endpoint(normalized)
    if target.max_response_bytes <= 0:
        raise ValueError("max_response_bytes must be > 0")
    if target.max_sse_event_size <= 0:
        raise ValueError("max_sse_event_size must be > 0")

    inner_transport = httpx2.AsyncHTTPTransport(trust_env=not loopback)
    bounded_transport = _BoundedAsyncTransport(inner_transport, max_bytes=target.max_response_bytes)
    timeout = httpx2.Timeout(target.timeout_s, read=target.read_timeout_s)
    revealed = _reveal_mcp_headers(target.headers)
    revealed["Accept-Encoding"] = "identity"
    client = httpx2.AsyncClient(
        headers=revealed,
        timeout=timeout,
        follow_redirects=False,
        max_redirects=0,  # Forces stream_within_origin to refuse ALL redirects (even same-origin)
        trust_env=not loopback,
        transport=bounded_transport,
    )
    return normalized, client


def build_stdio_parameters(target: StdioMCPTarget) -> StdioServerParameters:
    """Build ``StdioServerParameters`` verified to keep provider API keys out of child env (I24 H3)."""
    if not target.command or not target.command.strip():
        raise UnsupportedTransportError("StdioMCPTarget.command must be non-empty")
    # Verify mcp's default inherited env var allowlist never includes secret-bearing variables.
    for var in DEFAULT_INHERITED_ENV_VARS:
        upper = var.upper()
        if any(tok in upper for tok in _SENSITIVE_ENV_SUBSTRINGS):
            raise UnsupportedTransportError(f"Unsafe default inherited stdio env variable: {var!r}")
    base_env = get_default_environment()
    merged = dict(base_env)
    merged.update(target.env)
    return StdioServerParameters(
        command=target.command,
        args=list(target.args),
        env=merged,
        cwd=target.cwd,
    )


class _HardenedStreamableHTTPTransport(AbstractAsyncContextManager[Any]):
    """Implements ``mcp.client._transport.Transport`` around ``streamable_http_client`` + hardened ``httpx2``."""

    def __init__(self, target: StreamableHTTPMCPTarget) -> None:
        self._target = target
        self._client: httpx2.AsyncClient | None = None
        self._cm: Any = None

    async def __aenter__(self) -> Any:
        normalized, client = build_hardened_http_client(self._target)
        self._client = client
        await client.__aenter__()
        try:
            self._cm = streamable_http_client(
                normalized,
                http_client=client,
                terminate_on_close=True,
                max_sse_event_size=self._target.max_sse_event_size,
            )
            return await self._cm.__aenter__()
        except BaseException:
            await client.__aexit__(None, None, None)
            self._client = None
            raise

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Any:
        try:
            if self._cm is not None:
                await self._cm.__aexit__(exc_type, exc_val, exc_tb)
        finally:
            if self._client is not None:
                await self._client.__aexit__(exc_type, exc_val, exc_tb)
                self._client = None
        return False


def tool_from_mcp(mcp_tool: mcp_types.Tool) -> ToolSpec:
    """Convert an ``mcp.types.Tool`` into a canonical ``ToolSpec`` with definition SHA-256."""
    raw_schema = dict(mcp_tool.input_schema) if isinstance(mcp_tool.input_schema, Mapping) else {"type": "object"}
    raw_annotations: dict[str, Any] | None = None
    if mcp_tool.annotations is not None:
        raw_annotations = mcp_tool.annotations.model_dump(exclude_none=True)
    digest = canonical_tool_definition_sha256(mcp_tool.name, raw_schema, raw_annotations)
    return ToolSpec(
        name=mcp_tool.name,
        description=mcp_tool.description or "",
        input_schema=raw_schema,
        raw_annotations=raw_annotations,
        definition_sha256=digest,
    )


@asynccontextmanager
async def open_mcp_client(
    target: MCPTarget,
    *,
    allowed_roots: tuple[Path, ...] = (),
    on_tools_changed: Callable[[], None] | None = None,
    on_progress: Callable[[dict[str, Any]], None] | None = None,
    on_elicitation: Callable[[ElicitationRequest], Awaitable[mcp_types.ElicitResult | None]] | None = None,
    read_timeout_seconds: float | None = 60.0,
) -> AsyncIterator[mcp.Client]:
    """Open an ``mcp.Client`` with I23 capability policies and I24 transport hardening."""
    server_arg: Any
    if isinstance(target, InProcessMCPTarget):
        server_id = target.server_id
        server_arg = create_server(target.config)
    elif isinstance(target, StdioMCPTarget):
        server_id = target.resolved_server_id()
        server_arg = build_stdio_parameters(target)
    elif isinstance(target, StreamableHTTPMCPTarget):
        server_id = target.resolved_server_id()
        server_arg = _HardenedStreamableHTTPTransport(target)
    else:
        raise UnsupportedTransportError(f"Unsupported MCP target type: {type(target).__name__}")

    # I23: Confine advertised roots to configured agent roots.
    roots_list = [mcp_types.Root(uri=cast(Any, p.resolve().as_uri()), name=p.name) for p in allowed_roots]

    async def _list_roots(context: Any) -> mcp_types.ListRootsResult | mcp_types.ErrorData:
        del context
        return mcp_types.ListRootsResult(roots=roots_list)

    # I23 / I-6: Dedicated elicitation handler; declines by default and never shares write-approval flags.
    async def _handle_elicitation(context: Any, params: Any) -> mcp_types.ElicitResult | mcp_types.ErrorData:
        del context
        if on_elicitation is None:
            return mcp_types.ElicitResult(action="decline")
        raw_schema = getattr(params, "requestedSchema", None)
        if raw_schema is None:
            raw_schema = getattr(params, "requested_schema", None)
        schema_dict = dict(raw_schema) if isinstance(raw_schema, Mapping) else None
        raw_url = getattr(params, "url", None)
        mode = str(getattr(params, "mode", None) or ("url" if raw_url else "form"))
        req = ElicitationRequest(
            server_id=server_id,
            message=str(getattr(params, "message", "")),
            mode=mode,
            requested_schema=schema_dict,
            url=str(raw_url) if raw_url is not None else None,
        )
        res = await on_elicitation(req)
        if res is None:
            return mcp_types.ElicitResult(action="decline")
        # Fail closed if a form elicitation claims "accept" without structured content.
        if res.action == "accept" and schema_dict is not None and not isinstance(res.content, dict):
            return mcp_types.ElicitResult(action="decline")
        return res

    # I23: Handle notifications/tools/list_changed and bounded progress notifications.
    async def _message_handler(message: Any) -> None:
        root = getattr(message, "root", message)
        if isinstance(root, mcp_types.ToolListChangedNotification):
            if on_tools_changed is not None:
                on_tools_changed()
        elif isinstance(root, mcp_types.ProgressNotification):
            if on_progress is not None:
                params = root.params
                raw_msg = getattr(params, "message", None)
                bounded_msg = str(raw_msg)[:_MAX_PROGRESS_MESSAGE_CHARS] if raw_msg is not None else None
                on_progress(
                    {
                        "progress_token": getattr(params, "progress_token", None),
                        "progress": getattr(params, "progress", None),
                        "total": getattr(params, "total", None),
                        "message": bounded_msg,
                    }
                )

    # I23: sampling_callback is intentionally omitted -> server-initiated LLM sampling denied by default.
    client = mcp.Client(
        server_arg,
        read_timeout_seconds=read_timeout_seconds,
        sampling_callback=None,
        list_roots_callback=_list_roots,
        elicitation_callback=_handle_elicitation,
        message_handler=_message_handler,
    )
    async with client:
        yield client
