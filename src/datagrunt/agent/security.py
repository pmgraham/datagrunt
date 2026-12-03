"""Security, provenance, tool classification, barrier dispatch, and content translation (#528).

Implements:
- ``I13``: Untrusted tool-result data-only delimited envelope with per-result
  and cumulative byte caps and provenance extraction.
- ``I14``: Default-deny tool classification (allowlist keyed on server identity,
  tool name, and canonical definition SHA-256 is the ONLY upgrade to ``read``;
  server annotations can ONLY downgrade to ``write``), approval hashes bound to
  ``definition_sha256 || tool_name || canonical_args``, and write-barrier batching.
- ``I29``: Deterministic MCP tool-result content-type translation.
"""

from __future__ import annotations

import hashlib
import html
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from datagrunt.agent.capabilities import ModelCapabilities
from datagrunt.agent.types import ToolCall, ToolResult, ToolSpec

__all__ = [
    "BUILTIN_DATAGRUNT_READ_TOOLS",
    "DEFAULT_CUMULATIVE_RESULT_BYTES",
    "DEFAULT_PER_RESULT_BYTES",
    "AllowlistEntry",
    "ApprovalRequest",
    "DispatchBatch",
    "ToolClassification",
    "annotations_confirm_readonly",
    "approval_hash",
    "canonical_json",
    "canonical_tool_definition_sha256",
    "classify_tool",
    "extract_provenance",
    "is_valid_tool_name",
    "plan_barrier_batches",
    "translate_mcp_result_content",
    "wrap_tool_result",
]

ToolClassification = Literal["read", "write"]

BUILTIN_DATAGRUNT_READ_TOOLS = frozenset(
    {
        "list_files",
        "inspect_file",
        "read_sample",
        "query_file",
        "pdf_extract_elements",
        "pdf_to_markdown",
    }
)
"""Read-only tools built into datagrunt's own in-process ``create_server(config)``."""

DEFAULT_PER_RESULT_BYTES = 64 * 1024
DEFAULT_CUMULATIVE_RESULT_BYTES = 512 * 1024

_CLOSING_TAG = "</datagrunt_tool_result>"
_ENVELOPE_TAG_RE = re.compile(r"<\s*/?\s*datagrunt_tool_result\b", re.IGNORECASE)
_VALID_TOOL_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def is_valid_tool_name(name: str) -> bool:
    """Return ``True`` if ``name`` satisfies provider tool-name constraints (``^[A-Za-z0-9_-]{1,64}$``)."""
    return bool(_VALID_TOOL_NAME_RE.match(name))


def _escape_attr(value: str) -> str:
    cleaned = "".join(ch if ord(ch) >= 0x20 and ord(ch) != 0x7F else " " for ch in value)
    return html.escape(cleaned, quote=True)


def _neutralize_envelope_tags(body: str) -> str:
    """Neutralize all case/whitespace variants of opening and closing ``datagrunt_tool_result`` tags (I-1)."""
    return _ENVELOPE_TAG_RE.sub(lambda m: "&lt;" + m.group(0)[1:], body)


@dataclass(frozen=True)
class AllowlistEntry:
    """Explicit read-tool allowlist entry keyed by server identity, tool name, and definition hash (I14)."""

    server_id: str
    tool_name: str
    definition_sha256: str


@dataclass(frozen=True)
class ApprovalRequest:
    """Payload passed to the write-approval callback before executing a write tool (I14 / I36)."""

    call_id: str
    server_id: str
    tool_name: str
    arguments: dict[str, Any]
    canonical_arguments: str
    definition_sha256: str
    approval_hash: str
    reason: str = "write_tool"
    raw_annotations: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class DispatchBatch:
    """One execution step in barrier-ordered dispatch (I14)."""

    kind: Literal["read_batch", "write_barrier"]
    calls: tuple[ToolCall, ...]


def canonical_json(value: Any) -> str:
    """Serialize ``value`` deterministically for hashing and approval binding."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def canonical_tool_definition_sha256(
    name: str,
    input_schema: Mapping[str, Any],
    annotations: Mapping[str, Any] | None = None,
) -> str:
    """Compute SHA-256 over a tool's canonical ``(name, inputSchema, annotations)`` triple (I14 / I23)."""
    payload = {
        "name": name,
        "input_schema": dict(input_schema),
        "annotations": dict(annotations) if annotations is not None else None,
    }
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def approval_hash(definition_sha256: str, tool_name: str, arguments: Mapping[str, Any]) -> str:
    """Bind approval to ``SHA-256(definition_sha256 || tool_name || canonical_arguments)`` (I14)."""
    joined = f"{definition_sha256}\x1f{tool_name}\x1f{canonical_json(dict(arguments))}"
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def annotations_confirm_readonly(annotations: Mapping[str, Any] | None) -> bool:
    """Return ``True`` only when server annotations explicitly assert read-only and non-destructive."""
    if not isinstance(annotations, Mapping):
        return False
    read_only = annotations.get("readOnlyHint")
    if read_only is None:
        read_only = annotations.get("read_only_hint")
    destructive = annotations.get("destructiveHint")
    if destructive is None:
        destructive = annotations.get("destructive_hint")
    return read_only is True and destructive is not True


def _annotation_downgrades_to_write(annotations: Mapping[str, Any] | None) -> bool:
    """Return ``True`` if server-supplied annotations indicate non-read-only or destructive behavior."""
    if not annotations:
        return False
    # Support both camelCase (MCP wire JSON) and snake_case (mcp.types.ToolAnnotations.model_dump())
    read_only = annotations.get("readOnlyHint")
    if read_only is None:
        read_only = annotations.get("read_only_hint")
    destructive = annotations.get("destructiveHint")
    if destructive is None:
        destructive = annotations.get("destructive_hint")
    return read_only is False or destructive is True


def classify_tool(
    tool: ToolSpec,
    *,
    server_id: str,
    allowlist: frozenset[AllowlistEntry],
) -> ToolClassification:
    """Classify a tool under I14 precedence: allowlist is the ONLY upgrade to ``read``; annotations only downgrade."""
    entry = AllowlistEntry(
        server_id=server_id,
        tool_name=tool.name,
        definition_sha256=tool.definition_sha256,
    )
    if entry not in allowlist:
        # Never trust readOnlyHint=True on non-allowlisted tools (I14 rule 2 & 3).
        return "write"
    if _annotation_downgrades_to_write(tool.raw_annotations):
        return "write"
    return "read"


def plan_barrier_batches(
    calls: Sequence[ToolCall],
    classifications: Mapping[str, ToolClassification],
) -> list[DispatchBatch]:
    """Partition tool calls in emission order with each write as a full barrier (I14).

    Consecutive ``read`` calls between barriers are grouped into a single
    ``read_batch`` (eligible for concurrent execution). Every ``write`` (or
    unknown) call is its own ``write_barrier``.
    """
    batches: list[DispatchBatch] = []
    pending_reads: list[ToolCall] = []

    for call in calls:
        cls = classifications.get(call.name, "write")
        if cls == "read":
            pending_reads.append(call)
        else:
            if pending_reads:
                batches.append(DispatchBatch(kind="read_batch", calls=tuple(pending_reads)))
                pending_reads = []
            batches.append(DispatchBatch(kind="write_barrier", calls=(call,)))

    if pending_reads:
        batches.append(DispatchBatch(kind="read_batch", calls=tuple(pending_reads)))

    return batches


def extract_provenance(tool_name: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
    """Extract file path, SQL query + hash, and page range provenance from tool arguments (I13)."""
    prov: dict[str, Any] = {"tool": tool_name}
    path = arguments.get("path") or arguments.get("directory")
    if isinstance(path, str) and path:
        prov["path"] = path
    output_path = arguments.get("output_path")
    if isinstance(output_path, str) and output_path:
        prov["output_path"] = output_path
    sql = arguments.get("sql")
    if isinstance(sql, str) and sql:
        prov["sql"] = sql
        prov["sql_sha256"] = hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]
    pages = arguments.get("pages")
    if pages is not None:
        prov["pages"] = pages
    return prov


def _truncate_utf8(raw: str, max_bytes: int) -> tuple[str, bool, int]:
    encoded = raw.encode("utf-8")
    total_bytes = len(encoded)
    if total_bytes <= max_bytes:
        return raw, False, total_bytes
    if max_bytes <= 0:
        return "", True, total_bytes
    cut = encoded[:max_bytes].decode("utf-8", errors="ignore")
    return cut, True, total_bytes


def wrap_tool_result(
    *,
    call_id: str,
    tool_name: str,
    raw_content: str,
    is_error: bool = False,
    provenance: Mapping[str, Any] | None = None,
    per_result_max_bytes: int = DEFAULT_PER_RESULT_BYTES,
    remaining_cumulative_bytes: int = DEFAULT_CUMULATIVE_RESULT_BYTES,
    nonce: str | None = None,
) -> tuple[ToolResult, int]:
    """Wrap raw MCP tool output in a delimited untrusted-data envelope with byte caps (I13 / I-1).

    Returns ``(ToolResult, bytes_consumed)``.
    """
    effective_cap = max(0, min(per_result_max_bytes, remaining_cumulative_bytes))
    body, truncated, raw_bytes = _truncate_utf8(raw_content, effective_cap)
    # Neutralize case/whitespace variants of opening and closing envelope tags.
    safe_body = _neutralize_envelope_tags(body)
    consumed = len(body.encode("utf-8"))

    prov_dict = dict(provenance) if provenance else {"tool": tool_name}
    nonce_attr = f' nonce="{_escape_attr(nonce)}"' if nonce else ""
    envelope = (
        f'<datagrunt_tool_result tool="{_escape_attr(tool_name)}" call_id="{_escape_attr(call_id)}"'
        f'{nonce_attr} bytes="{raw_bytes}" truncated="{str(truncated).lower()}" '
        f'is_error="{str(is_error).lower()}">\n'
        f"{safe_body}\n"
        f"{_CLOSING_TAG}"
    )
    return (
        ToolResult(
            call_id=call_id,
            name=tool_name,
            content=envelope,
            is_error=is_error,
            truncated=truncated,
            byte_count=raw_bytes,
            provenance=prov_dict,
        ),
        consumed,
    )


def translate_mcp_result_content(
    mcp_result: Any,
    *,
    capabilities: ModelCapabilities,
    max_embedded_bytes: int = DEFAULT_PER_RESULT_BYTES,
) -> tuple[str, bool]:
    """Deterministically translate an MCP ``CallToolResult`` across content types (I29).

    Returns ``(rendered_text, is_error)``.
    """
    is_error = bool(getattr(mcp_result, "is_error", False) or getattr(mcp_result, "isError", False))

    structured = getattr(mcp_result, "structured_content", None)
    if structured is None:
        structured = getattr(mcp_result, "structuredContent", None)
    if structured is not None:
        return json.dumps(structured, ensure_ascii=False, sort_keys=True), is_error

    content_blocks = getattr(mcp_result, "content", None) or ()
    parts: list[str] = []
    for block in content_blocks:
        btype = getattr(block, "type", None) or (block.get("type") if isinstance(block, dict) else None)
        if btype == "text":
            text = getattr(block, "text", None) if not isinstance(block, dict) else block.get("text", "")
            parts.append(str(text or ""))
        elif btype == "image":
            mime = (
                getattr(block, "mime_type", None)
                or getattr(block, "mimeType", None)
                or (block.get("mimeType") if isinstance(block, dict) else None)
                or "image/*"
            )
            data = getattr(block, "data", None) if not isinstance(block, dict) else block.get("data", "")
            size = len(str(data or ""))
            if capabilities.vision:
                parts.append(f"[image mime={mime} base64_chars={size}]")
            else:
                parts.append(f"[omitted image: model is not vision-capable; mime={mime} base64_chars={size}]")
        elif btype == "resource":
            res = getattr(block, "resource", None) if not isinstance(block, dict) else block.get("resource")
            uri = str(getattr(res, "uri", None) or (res.get("uri") if isinstance(res, dict) else "unknown"))
            text_val = getattr(res, "text", None) if not isinstance(res, dict) else res.get("text")
            if isinstance(text_val, str) and len(text_val.encode("utf-8")) <= max_embedded_bytes:
                parts.append(f"[resource uri={uri}]\n{text_val}")
            else:
                parts.append(f"[resource_ref uri={uri}]")
        else:
            parts.append(f"[unsupported content block type={btype!r}]")
    return "\n".join(parts), is_error
