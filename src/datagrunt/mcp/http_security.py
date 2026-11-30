"""ASGI security middleware for self-hosted Streamable HTTP MCP servers.

Provides defense-in-depth for hosted deployments:
- Constant-time Bearer token verification (never accepting tokens in URLs).
- Bounded-memory per-client sliding-window rate limiting.
- Strict HTTP method allowlisting and hardened security response headers.
"""

from __future__ import annotations

import hmac
import ipaddress
import json
import math
import time
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any

__all__ = [
    "ALLOWED_HTTP_METHODS",
    "BearerAuthMiddleware",
    "RateLimitMiddleware",
    "SecurityHeadersMiddleware",
    "wrap_http_security",
]

ASGIScope = MutableMapping[str, Any]
ASGIMessage = MutableMapping[str, Any]
ASGIReceive = Callable[[], Awaitable[ASGIMessage]]
ASGISend = Callable[[ASGIMessage], Awaitable[None]]
ASGIApp = Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]]

ALLOWED_HTTP_METHODS = frozenset({"GET", "POST", "DELETE", "OPTIONS", "HEAD"})

_SECURITY_HEADERS: tuple[tuple[bytes, bytes], ...] = (
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
    (b"cache-control", b"no-store"),
    (b"content-security-policy", b"default-src 'none'; frame-ancestors 'none'"),
    (b"permissions-policy", b"camera=(), microphone=(), geolocation=()"),
)


async def _send_json(
    send: ASGISend,
    status: int,
    payload: dict[str, Any],
    *,
    extra_headers: tuple[tuple[bytes, bytes], ...] = (),
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
        *_SECURITY_HEADERS,
        *extra_headers,
    ]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})


def _get_header(scope: MutableMapping[str, Any], name: bytes) -> bytes | None:
    target = name.lower()
    for key, value in scope.get("headers", ()):
        if key.lower() == target:
            return value
    return None


class SecurityHeadersMiddleware:
    """Enforces HTTP method allowlist and injects hardened security response headers."""

    def __init__(self, app: ASGIApp, *, allowed_methods: frozenset[str] = ALLOWED_HTTP_METHODS) -> None:
        self._app = app
        self._allowed_methods = allowed_methods

    async def __call__(self, scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        if scope.get("type") != "http":
            await self._app(scope, receive, send)
            return

        method = str(scope.get("method", "")).upper()
        if method not in self._allowed_methods:
            allow_header = ", ".join(sorted(self._allowed_methods)).encode("ascii")
            await _send_json(
                send,
                405,
                {"error": "method_not_allowed"},
                extra_headers=((b"allow", allow_header),),
            )
            return

        async def send_with_headers(message: ASGIMessage) -> None:
            if message.get("type") == "http.response.start":
                raw_headers = list(message.get("headers", ()))
                existing = {k.lower() for k, _ in raw_headers}
                for key, val in _SECURITY_HEADERS:
                    if key not in existing:
                        raw_headers.append((key, val))
                message = {**message, "headers": raw_headers}
            await send(message)

        await self._app(scope, receive, send_with_headers)


class BearerAuthMiddleware:
    """Constant-time Bearer token gate for Streamable HTTP MCP endpoints."""

    def __init__(
        self,
        app: ASGIApp,
        token: str,
        *,
        exempt_paths: frozenset[str] = frozenset({"/healthz"}),
    ) -> None:
        if not token or not token.strip():
            raise ValueError("Bearer auth token must be non-empty")
        self._app = app
        self._expected_bytes = token.encode("utf-8")
        self._exempt_paths = exempt_paths

    async def __call__(self, scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        scope_type = scope.get("type")
        if scope_type not in ("http", "websocket"):
            await self._app(scope, receive, send)
            return

        path = str(scope.get("path", ""))
        method = str(scope.get("method", "")).upper()
        if scope_type == "http" and path in self._exempt_paths and method in ("GET", "HEAD"):
            await self._app(scope, receive, send)
            return

        auth_header = _get_header(scope, b"authorization")
        valid = False
        if auth_header is not None:
            try:
                decoded = auth_header.decode("utf-8")
            except UnicodeDecodeError:
                decoded = ""
            scheme, _, provided = decoded.partition(" ")
            if (
                scheme.lower() == "bearer"
                and provided
                and hmac.compare_digest(provided.encode("utf-8"), self._expected_bytes)
            ):
                valid = True

        if not valid:
            if scope_type == "websocket":
                await send({"type": "websocket.close", "code": 1008})
                return
            await _send_json(
                send,
                401,
                {"error": "unauthorized"},
                extra_headers=((b"www-authenticate", b"Bearer"),),
            )
            return

        await self._app(scope, receive, send)


def _normalize_client_bucket(client: Any) -> str:
    """Return a rate-limit key for ``scope['client']``, grouping IPv6 addresses by /64."""
    if not client or len(client) < 1:
        return "unknown"
    raw = str(client[0]).strip()
    try:
        addr = ipaddress.ip_address(raw)
    except ValueError:
        return raw or "unknown"
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped is not None:
            return str(addr.ipv4_mapped)
        return str(ipaddress.IPv6Network((addr, 64), strict=False))
    return str(addr)


class RateLimitMiddleware:
    """Bounded-memory sliding-window per-client HTTP rate limiter."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        requests_per_minute: int,
        window_seconds: float = 60.0,
        max_tracked_clients: int = 4096,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if requests_per_minute < 1:
            raise ValueError("requests_per_minute must be >= 1")
        self._app = app
        self._limit = requests_per_minute
        self._window = window_seconds
        self._max_clients = max_tracked_clients
        self._clock = clock
        self._buckets: OrderedDict[str, deque[float]] = OrderedDict()

    async def __call__(self, scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        if scope.get("type") != "http":
            await self._app(scope, receive, send)
            return

        client_key = _normalize_client_bucket(scope.get("client"))
        now = self._clock()
        cutoff = now - self._window

        bucket = self._buckets.get(client_key)
        if bucket is None:
            if len(self._buckets) >= self._max_clients:
                self._buckets.popitem(last=False)
            bucket = deque()
            self._buckets[client_key] = bucket
        else:
            self._buckets.move_to_end(client_key)

        while bucket and bucket[0] <= cutoff:
            bucket.popleft()

        if len(bucket) >= self._limit:
            retry_after = max(1, math.ceil(bucket[0] + self._window - now))
            await _send_json(
                send,
                429,
                {"error": "rate_limit_exceeded"},
                extra_headers=((b"retry-after", str(retry_after).encode("ascii")),),
            )
            return

        bucket.append(now)
        await self._app(scope, receive, send)


def wrap_http_security(
    app: ASGIApp,
    *,
    auth_token: str | None = None,
    rate_limit_rpm: int = 120,
    clock: Callable[[], float] = time.monotonic,
) -> ASGIApp:
    """Wrap an ASGI app with security headers, rate limiting, and optional bearer auth.

    Order of execution (outermost -> innermost):
    1. ``SecurityHeadersMiddleware`` (method allowlist + response headers on all responses including 401/429)
    2. ``RateLimitMiddleware`` (protects auth + MCP endpoints from floods)
    3. ``BearerAuthMiddleware`` (enforces constant-time bearer auth when configured)
    4. Underlying MCP Starlette app
    """
    wrapped: ASGIApp = app
    if auth_token is not None:
        wrapped = BearerAuthMiddleware(wrapped, auth_token)
    if rate_limit_rpm > 0:
        wrapped = RateLimitMiddleware(wrapped, requests_per_minute=rate_limit_rpm, clock=clock)
    wrapped = SecurityHeadersMiddleware(wrapped)
    return wrapped
