"""Internal shared bounded HTTP transport for LLM wire adapters (#528).

Importing this module imports ``httpx``; import it only from code paths that
require the ``[rationalize]`` or ``[agent]`` extra.
"""

from __future__ import annotations

from datagrunt.rationalization.providers.http import (
    KEY_HEADERS,
    RESPONSE_MAX_BYTES,
    TRANSIENT_STATUSES,
    CancelSignal,
    HeaderValue,
    HttpClient,
    HttpReply,
    retry_after_seconds,
)

__all__ = [
    "KEY_HEADERS",
    "RESPONSE_MAX_BYTES",
    "TRANSIENT_STATUSES",
    "CancelSignal",
    "HeaderValue",
    "HttpClient",
    "HttpReply",
    "retry_after_seconds",
]
