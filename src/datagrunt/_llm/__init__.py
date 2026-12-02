"""Internal shared LLM primitives used by both ``datagrunt.rationalization`` and ``datagrunt.agent`` (#528).

Importing ``datagrunt._llm`` imports neither ``httpx`` nor ``pydantic``: HTTP
transport lives in :mod:`datagrunt._llm.http` and is imported only when a wire
adapter sends requests.
"""

from __future__ import annotations

from datagrunt.rationalization._canonical import canonical_copy, strict_loads
from datagrunt.rationalization.providers.base import (
    OLLAMA_BASE_URL,
    OPENAI_BASE_URL,
    PROVIDER_KINDS,
    ModelString,
    PermanentProviderError,
    ProviderError,
    ProviderKind,
    TransientProviderError,
    _Secret,
    api_key_from_env,
    bounded_detail,
    check_endpoint,
    check_gcp_label,
    check_path_segment,
    endpoint_model_id,
    is_loopback_endpoint,
    parse_model_string,
)
from datagrunt.rationalization.providers.google_cloud import (
    ANTHROPIC_VERSION,
    API_VERSION,
    GoogleCloudAuth,
    GoogleCloudTarget,
    TokenSource,
    check_access,
    host_for,
    model_id_for,
)

Secret = _Secret

__all__ = [
    "ANTHROPIC_VERSION",
    "API_VERSION",
    "OLLAMA_BASE_URL",
    "OPENAI_BASE_URL",
    "PROVIDER_KINDS",
    "GoogleCloudAuth",
    "GoogleCloudTarget",
    "ModelString",
    "PermanentProviderError",
    "ProviderError",
    "ProviderKind",
    "Secret",
    "TokenSource",
    "TransientProviderError",
    "_Secret",
    "api_key_from_env",
    "bounded_detail",
    "canonical_copy",
    "check_access",
    "check_endpoint",
    "check_gcp_label",
    "check_path_segment",
    "endpoint_model_id",
    "host_for",
    "is_loopback_endpoint",
    "model_id_for",
    "parse_model_string",
    "strict_loads",
]
