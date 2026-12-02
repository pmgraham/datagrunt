"""Per-model capability registry and deterministic token estimation fallback (#528).

Unknown models fail closed with ``native_tool_calling=False`` and
``tool_choice_forcing=False`` so ``I10`` R1 never silently degrades.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from typing import Any

from datagrunt._llm import parse_model_string
from datagrunt.agent.types import TokenUsage

__all__ = [
    "CONSERVATIVE_UNKNOWN_CAPABILITIES",
    "ModelCapabilities",
    "estimate_tokens",
    "estimate_usage",
    "resolve_capabilities",
]


@dataclass(frozen=True)
class ModelCapabilities:
    """Loop-driving capability profile for a model."""

    native_tool_calling: bool = False
    parallel_tool_calls: bool = False
    tool_choice_forcing: bool = False
    context_window: int = 32_768
    vision: bool = False
    reports_usage: bool = False


CONSERVATIVE_UNKNOWN_CAPABILITIES = ModelCapabilities()

_CLOUD_128K = ModelCapabilities(True, True, True, 128_000, True, True)
_CLOUD_200K = ModelCapabilities(True, True, True, 200_000, True, True)
_CLOUD_256K = ModelCapabilities(True, True, True, 256_000, True, True)
_CLOUD_1M = ModelCapabilities(True, True, True, 1_000_000, True, True)
_OLLAMA_32K = ModelCapabilities(True, True, False, 32_768, False, False)
_OLLAMA_128K = ModelCapabilities(True, True, False, 128_000, False, False)

_BUILTIN_TABLE: tuple[tuple[str, str, ModelCapabilities], ...] = (
    ("openai", "gpt-4", _CLOUD_128K),
    ("openai", "gpt-5", _CLOUD_256K),
    ("openai", "o1", _CLOUD_200K),
    ("openai", "o3", _CLOUD_200K),
    ("openai", "o4", _CLOUD_200K),
    ("anthropic", "claude-", _CLOUD_200K),
    ("gemini", "gemini-", _CLOUD_1M),
    ("ollama", "qwen2.5", _OLLAMA_32K),
    ("ollama", "qwen3", _OLLAMA_32K),
    ("ollama", "llama3.1", _OLLAMA_128K),
    ("ollama", "llama3.2", _OLLAMA_128K),
    ("ollama", "llama3.3", _OLLAMA_128K),
    ("ollama", "mistral", _OLLAMA_32K),
    ("ollama", "gpt-oss", _OLLAMA_128K),
)

_OVERRIDE_FIELDS = frozenset(
    {
        "native_tool_calling",
        "parallel_tool_calls",
        "tool_choice_forcing",
        "context_window",
        "vision",
        "reports_usage",
    }
)


def _lookup_kind_and_name(model_id: str) -> tuple[str, str]:
    if model_id.startswith("google-cloud:"):
        tail = model_id.rsplit("/", 1)[-1].lower()
        if tail.startswith("claude-"):
            return ("anthropic", tail)
        if tail.startswith("gemini-"):
            return ("gemini", tail)
        return ("google-cloud", tail)
    if ":" in model_id:
        try:
            parsed = parse_model_string(model_id)
            return (parsed.kind, parsed.model.lower())
        except Exception:  # noqa: BLE001 - custom CallableModel / non-standard IDs
            kind, _, rest = model_id.partition(":")
            return (kind.lower(), rest.lower())
    return ("unknown", model_id.lower())


def resolve_capabilities(
    model_id: str,
    *,
    overrides: dict[str, Any] | None = None,
    model_default: ModelCapabilities | None = None,
) -> tuple[ModelCapabilities, bool]:
    """Resolve capabilities for ``model_id``, returning ``(capabilities, was_overridden)``."""
    kind, name = _lookup_kind_and_name(model_id)
    base_name = name.rsplit("/", 1)[-1]

    resolved = model_default if model_default is not None else CONSERVATIVE_UNKNOWN_CAPABILITIES
    for entry_kind, prefix, caps in _BUILTIN_TABLE:
        if kind == entry_kind and (name.startswith(prefix) or base_name.startswith(prefix)):
            resolved = caps
            break
        if kind == "openai-compatible" and entry_kind in ("openai", "anthropic", "gemini", "ollama"):
            if base_name.startswith(prefix):
                resolved = replace(caps, tool_choice_forcing=False)
                break

    if not overrides:
        return resolved, False
    unknown = set(overrides) - _OVERRIDE_FIELDS
    if unknown:
        raise ValueError(f"Unknown capability override fields: {sorted(unknown)}")
    return replace(resolved, **overrides), True


def estimate_tokens(text: str) -> int:
    """Deterministic byte-based token estimate (4 UTF-8 bytes per token, minimum 1 for non-empty)."""
    if not text:
        return 0
    return max(1, math.ceil(len(text.encode("utf-8")) / 4))


def estimate_usage(prompt_text: str, completion_text: str) -> TokenUsage:
    """Return a deterministic ``TokenUsage(..., estimated=True)`` when a provider omits usage."""
    inp = estimate_tokens(prompt_text)
    out = estimate_tokens(completion_text)
    return TokenUsage(input_tokens=inp, output_tokens=out, total_tokens=inp + out, estimated=True)
