"""Pure per-dialect JSON Schema normalizer with losslessness reporting (#528, I12).

Translates canonical MCP ``inputSchema`` and ``submit_final_answer`` Pydantic
schemas into provider-accepted subsets while explicitly distinguishing:
- Semantically lossless rewrites (inlining non-recursive ``$defs``/``$ref``,
  translating ``Optional[T]`` to dialect nullable, stripping non-validating
  metadata like ``title``/``examples``/``$schema``).
- Validating-constraint losses (recursive ``$ref``, unsupported multi-branch
  unions, dropped validation keywords), reported as exact JSON-pointer paths.
"""

from __future__ import annotations

import copy
import functools
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from datagrunt.agent._safe_regex import UnsafeRegexError, safe_regex_search
from datagrunt.agent.types import Dialect

__all__ = [
    "NormalizedSchema",
    "normalize_schema",
    "validate_arguments_against_schema",
]

_MAX_SCHEMA_DEPTH = 32
_MAX_SCHEMA_NODES = 2048
_MAX_PATTERN_INPUT_LEN = 4096

# Non-validating metadata stripped safely during normalization.
_METADATA_KEYS = frozenset({"$schema", "$id", "$comment", "title", "examples", "default"})

# Keywords that Gemini's OpenAPI 3.0 function-declaration subset rejects or ignores.
_GEMINI_UNSUPPORTED_VALIDATORS = frozenset(
    {
        "pattern",
        "format",
        "minLength",
        "maxLength",
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "multipleOf",
        "minItems",
        "maxItems",
        "uniqueItems",
        "minProperties",
        "maxProperties",
        "additionalProperties",
        "patternProperties",
        "dependentRequired",
        "dependentSchemas",
        "const",
        "not",
        "if",
        "then",
        "else",
        "prefixItems",
    }
)


@dataclass(frozen=True)
class NormalizedSchema:
    """Result of normalizing a JSON Schema for a provider dialect."""

    schema: dict[str, Any]
    losses: tuple[str, ...] = ()

    @property
    def is_lossless(self) -> bool:
        return not self.losses


def _escape_ptr(segment: str) -> str:
    return segment.replace("~", "~0").replace("/", "~1")


def _join_ptr(base: str, segment: str) -> str:
    return f"{base}/{_escape_ptr(segment)}"


def _resolve_ref(
    ref: str,
    defs: Mapping[str, Any],
    root: Mapping[str, Any],
) -> dict[str, Any] | None:
    if ref.startswith("#/$defs/"):
        key = ref[len("#/$defs/") :]
        target = defs.get(key)
        return copy.deepcopy(target) if isinstance(target, dict) else None
    if ref.startswith("#/definitions/"):
        key = ref[len("#/definitions/") :]
        target = defs.get(key)
        return copy.deepcopy(target) if isinstance(target, dict) else None
    if ref == "#":
        return copy.deepcopy(dict(root))
    return None


def _extract_optional_branch(branches: list[Any]) -> dict[str, Any] | None:
    """If ``branches`` represents ``Optional[T]`` (one non-null branch + one null branch), return ``T``."""
    if len(branches) != 2:
        return None
    non_null: list[dict[str, Any]] = []
    null_count = 0
    for item in branches:
        is_null = (
            isinstance(item, dict)
            and item.get("type") == "null"
            and set(item.keys()) <= {"type", "title", "description"}
        )
        if is_null:
            null_count += 1
        elif isinstance(item, dict):
            non_null.append(item)
        else:
            return None
    if null_count == 1 and len(non_null) == 1:
        return non_null[0]
    return None


def _count_dict_nodes(obj: Any, limit: int) -> int:
    """Count dict/list nodes in ``obj`` up to ``limit + 1`` without recursing deeply."""
    count = 0
    stack: list[Any] = [obj]
    while stack:
        cur = stack.pop()
        if isinstance(cur, dict):
            count += 1
            if count > limit:
                return count
            stack.extend(cur.values())
        elif isinstance(cur, list):
            stack.extend(cur)
    return count


def _normalize_node(
    node: Any,
    *,
    dialect: Dialect,
    defs: Mapping[str, Any],
    root: Mapping[str, Any],
    pointer: str,
    active_refs: frozenset[str],
    losses: list[str],
    depth: int,
    budget: list[int],
    ref_memo: dict[str, tuple[dict[str, Any], tuple[str, ...]]],
) -> dict[str, Any]:
    budget[0] += 1
    if depth > _MAX_SCHEMA_DEPTH or budget[0] > _MAX_SCHEMA_NODES:
        losses.append(f"{pointer}/$complexity")
        return {"type": "object"}

    if not isinstance(node, dict):
        return {"type": "object"}

    # Handle $ref inlining (detect cycles + memoize + bound total expanded nodes, I-2)
    if "$ref" in node:
        ref = node["$ref"]
        if not isinstance(ref, str) or ref in active_refs:
            losses.append(f"{pointer}/$ref")
            return {"type": "object", "description": str(node.get("description", "recursive reference"))}

        if ref in ref_memo:
            cached_node, cached_losses = ref_memo[ref]
            remaining = _MAX_SCHEMA_NODES - budget[0]
            needed = _count_dict_nodes(cached_node, remaining)
            if needed > remaining:
                budget[0] = _MAX_SCHEMA_NODES + 1
                losses.append(f"{pointer}/$complexity")
                return {"type": "object"}
            budget[0] += needed
            losses.extend(cached_losses)
            inlined = copy.deepcopy(cached_node)
            if "description" in node and isinstance(node["description"], str) and "description" not in inlined:
                inlined["description"] = node["description"]
            return inlined

        target = _resolve_ref(ref, defs, root)
        if target is None:
            losses.append(f"{pointer}/$ref")
            return {"type": "object"}

        sub_losses: list[str] = []
        norm_target = _normalize_node(
            target,
            dialect=dialect,
            defs=defs,
            root=root,
            pointer=pointer,
            active_refs=active_refs | {ref},
            losses=sub_losses,
            depth=depth + 1,
            budget=budget,
            ref_memo=ref_memo,
        )
        # Only memoize cycle-free, within-budget resolutions so recursive refs still report per-site losses
        if budget[0] <= _MAX_SCHEMA_NODES and not any(loss.endswith("/$ref") for loss in sub_losses):
            ref_memo[ref] = (copy.deepcopy(norm_target), tuple(sub_losses))
        losses.extend(sub_losses)
        if "description" in node and isinstance(node["description"], str) and "description" not in norm_target:
            norm_target["description"] = node["description"]
        return norm_target

    out: dict[str, Any] = {}

    # Handle combinators: anyOf / oneOf / allOf
    for comb in ("anyOf", "oneOf"):
        if comb in node and isinstance(node[comb], list):
            opt_branch = _extract_optional_branch(node[comb])
            if opt_branch is not None:
                merged = dict(opt_branch)
                if "description" in node and "description" not in merged:
                    merged["description"] = node["description"]
                norm_inner = _normalize_node(
                    merged,
                    dialect=dialect,
                    defs=defs,
                    root=root,
                    pointer=pointer,
                    active_refs=active_refs,
                    losses=losses,
                    depth=depth + 1,
                    budget=budget,
                    ref_memo=ref_memo,
                )
                if dialect == "gemini":
                    norm_inner["nullable"] = True
                    return norm_inner
                # OpenAI & Anthropic preserve Optional[T] via anyOf with null
                return {"anyOf": [norm_inner, {"type": "null"}]}
            # Multi-branch union
            if dialect == "gemini":
                losses.append(_join_ptr(pointer, comb))
                # Best-effort fallback for callable MCP inputSchema; fatal for output_schema
                first_dict = next((b for b in node[comb] if isinstance(b, dict)), {"type": "string"})
                return _normalize_node(
                    first_dict,
                    dialect=dialect,
                    defs=defs,
                    root=root,
                    pointer=_join_ptr(pointer, comb),
                    active_refs=active_refs,
                    losses=losses,
                    depth=depth + 1,
                    budget=budget,
                    ref_memo=ref_memo,
                )
            out[comb] = [
                _normalize_node(
                    branch,
                    dialect=dialect,
                    defs=defs,
                    root=root,
                    pointer=_join_ptr(_join_ptr(pointer, comb), str(idx)),
                    active_refs=active_refs,
                    losses=losses,
                    depth=depth + 1,
                    budget=budget,
                    ref_memo=ref_memo,
                )
                for idx, branch in enumerate(node[comb])
            ]

    if "allOf" in node and isinstance(node["allOf"], list):
        if len(node["allOf"]) == 1 and isinstance(node["allOf"][0], dict):
            single = dict(node["allOf"][0])
            if "description" in node and "description" not in single:
                single["description"] = node["description"]
            return _normalize_node(
                single,
                dialect=dialect,
                defs=defs,
                root=root,
                pointer=pointer,
                active_refs=active_refs,
                losses=losses,
                depth=depth + 1,
                budget=budget,
                ref_memo=ref_memo,
            )
        if dialect == "gemini":
            losses.append(_join_ptr(pointer, "allOf"))
            merged_props: dict[str, Any] = {}
            merged_req: list[str] = []
            for idx, branch in enumerate(node["allOf"]):
                norm_b = _normalize_node(
                    branch,
                    dialect=dialect,
                    defs=defs,
                    root=root,
                    pointer=_join_ptr(_join_ptr(pointer, "allOf"), str(idx)),
                    active_refs=active_refs,
                    losses=losses,
                    depth=depth + 1,
                    budget=budget,
                    ref_memo=ref_memo,
                )
                if isinstance(norm_b.get("properties"), dict):
                    merged_props.update(norm_b["properties"])
                if isinstance(norm_b.get("required"), list):
                    merged_req.extend(str(r) for r in norm_b["required"] if str(r) not in merged_req)
            out["type"] = "object"
            if merged_props:
                out["properties"] = merged_props
            if merged_req:
                out["required"] = merged_req
            return out
        out["allOf"] = [
            _normalize_node(
                branch,
                dialect=dialect,
                defs=defs,
                root=root,
                pointer=_join_ptr(_join_ptr(pointer, "allOf"), str(idx)),
                active_refs=active_refs,
                losses=losses,
                depth=depth + 1,
                budget=budget,
                ref_memo=ref_memo,
            )
            for idx, branch in enumerate(node["allOf"])
        ]

    for key, val in node.items():
        if key in ("$defs", "definitions", "anyOf", "oneOf", "allOf"):
            continue
        if key in _METADATA_KEYS:
            continue
        if key == "type":
            if isinstance(val, list):
                # JSON Schema 2020-12 ["string", "null"]
                non_null_types = [t for t in val if t != "null"]
                has_null = "null" in val
                if dialect == "gemini":
                    if len(non_null_types) == 1:
                        out["type"] = non_null_types[0]
                        if has_null:
                            out["nullable"] = True
                    else:
                        losses.append(_join_ptr(pointer, "type"))
                        out["type"] = non_null_types[0] if non_null_types else "string"
                else:
                    out["type"] = list(val)
            else:
                out["type"] = val
            continue
        if key == "properties" and isinstance(val, dict):
            out["properties"] = {
                prop_name: _normalize_node(
                    prop_schema,
                    dialect=dialect,
                    defs=defs,
                    root=root,
                    pointer=_join_ptr(_join_ptr(pointer, "properties"), prop_name),
                    active_refs=active_refs,
                    losses=losses,
                    depth=depth + 1,
                    budget=budget,
                    ref_memo=ref_memo,
                )
                for prop_name, prop_schema in val.items()
            }
            continue
        if key == "items":
            if isinstance(val, dict):
                out["items"] = _normalize_node(
                    val,
                    dialect=dialect,
                    defs=defs,
                    root=root,
                    pointer=_join_ptr(pointer, "items"),
                    active_refs=active_refs,
                    losses=losses,
                    depth=depth + 1,
                    budget=budget,
                    ref_memo=ref_memo,
                )
            else:
                losses.append(_join_ptr(pointer, "items"))
            continue
        if key == "required" and isinstance(val, list):
            out["required"] = [str(item) for item in val]
            continue
        if key == "enum" and isinstance(val, list):
            if dialect == "gemini" and any(not isinstance(item, str) for item in val):
                # Gemini OpenAPI enum only accepts string enums cleanly
                losses.append(_join_ptr(pointer, "enum"))
            else:
                out["enum"] = list(val)
            continue
        if key == "description" and isinstance(val, str):
            out["description"] = val
            continue
        if key == "nullable" and isinstance(val, bool):
            if dialect == "gemini":
                out["nullable"] = val
            continue
        # Dialect-specific validating keywords
        if dialect == "gemini" and key in _GEMINI_UNSUPPORTED_VALIDATORS:
            # additionalProperties: true is default open-object behavior (lossless)
            if key == "additionalProperties" and val is True:
                continue
            losses.append(_join_ptr(pointer, key))
            continue
        out[key] = copy.deepcopy(val)

    return out


@functools.lru_cache(maxsize=256)
def _normalize_schema_cached(dialect: Dialect, canonical_raw: str) -> NormalizedSchema:
    root = json.loads(canonical_raw)
    defs: dict[str, Any] = {}
    if isinstance(root.get("$defs"), dict):
        defs.update(root["$defs"])
    if isinstance(root.get("definitions"), dict):
        defs.update(root["definitions"])

    losses: list[str] = []
    budget = [0]
    ref_memo: dict[str, tuple[dict[str, Any], tuple[str, ...]]] = {}
    normalized = _normalize_node(
        root,
        dialect=dialect,
        defs=defs,
        root=root,
        pointer="#",
        active_refs=frozenset(),
        losses=losses,
        depth=0,
        budget=budget,
        ref_memo=ref_memo,
    )
    if "type" not in normalized and "anyOf" not in normalized and "oneOf" not in normalized:
        normalized["type"] = "object"
        normalized.setdefault("properties", {})

    unique_losses = tuple(dict.fromkeys(losses))
    return NormalizedSchema(schema=normalized, losses=unique_losses)


def normalize_schema(schema: Mapping[str, Any], dialect: Dialect) -> NormalizedSchema:
    """Normalize ``schema`` for ``dialect`` and return ``(normalized_schema, losses)``."""
    canonical_raw = json.dumps(dict(schema), sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    cached = _normalize_schema_cached(dialect, canonical_raw)
    return NormalizedSchema(schema=copy.deepcopy(cached.schema), losses=cached.losses)


def _type_matches(value: Any, expected: str) -> bool:
    if expected == "null":
        return value is None
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "integer":
        return type(value) is int
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "string":
        return isinstance(value, str)
    if expected == "array":
        return isinstance(value, list)
    if expected == "object":
        return isinstance(value, dict)
    return True


def _validate_value(
    value: Any,
    schema: Mapping[str, Any],
    *,
    path: str,
    defs: Mapping[str, Any],
    root: Mapping[str, Any],
    errors: list[str],
    depth: int,
) -> None:
    if depth > _MAX_SCHEMA_DEPTH:
        return
    if "$ref" in schema and isinstance(schema["$ref"], str):
        resolved = _resolve_ref(schema["$ref"], defs, root)
        if resolved is not None:
            _validate_value(value, resolved, path=path, defs=defs, root=root, errors=errors, depth=depth + 1)
        return

    expected_type = schema.get("type")
    if isinstance(expected_type, str):
        if not _type_matches(value, expected_type):
            errors.append(f"field '{path}' expected type {expected_type}, got {type(value).__name__}")
            return
    elif isinstance(expected_type, list):
        if not any(_type_matches(value, t) for t in expected_type if isinstance(t, str)):
            errors.append(f"field '{path}' expected one of {expected_type}, got {type(value).__name__}")
            return

    if "const" in schema and value != schema["const"]:
        errors.append(f"field '{path}' must equal {schema['const']!r}")

    enum_vals = schema.get("enum")
    if isinstance(enum_vals, list) and value not in enum_vals:
        errors.append(f"field '{path}' must be one of {enum_vals!r}")

    if isinstance(value, str):
        min_len = schema.get("minLength")
        if isinstance(min_len, int) and len(value) < min_len:
            errors.append(f"field '{path}' length {len(value)} < minLength {min_len}")
        max_len = schema.get("maxLength")
        if isinstance(max_len, int) and len(value) > max_len:
            errors.append(f"field '{path}' length {len(value)} > maxLength {max_len}")
        pattern = schema.get("pattern")
        if isinstance(pattern, str):
            if len(value) > _MAX_PATTERN_INPUT_LEN:
                errors.append(
                    f"field '{path}' length {len(value)} exceeds max pattern validation length {_MAX_PATTERN_INPUT_LEN}"
                )
            else:
                try:
                    if not safe_regex_search(pattern, value):
                        errors.append(f"field '{path}' does not match pattern {pattern!r}")
                except UnsafeRegexError as exc:
                    errors.append(f"field '{path}' has invalid or unsafe pattern {pattern!r}: {exc}")

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        minimum = schema.get("minimum")
        if isinstance(minimum, (int, float)) and value < minimum:
            errors.append(f"field '{path}' value {value} < minimum {minimum}")
        maximum = schema.get("maximum")
        if isinstance(maximum, (int, float)) and value > maximum:
            errors.append(f"field '{path}' value {value} > maximum {maximum}")
        exc_min = schema.get("exclusiveMinimum")
        if isinstance(exc_min, (int, float)) and value <= exc_min:
            errors.append(f"field '{path}' value {value} <= exclusiveMinimum {exc_min}")
        exc_max = schema.get("exclusiveMaximum")
        if isinstance(exc_max, (int, float)) and value >= exc_max:
            errors.append(f"field '{path}' value {value} >= exclusiveMaximum {exc_max}")

    if isinstance(value, list):
        min_items = schema.get("minItems")
        if isinstance(min_items, int) and len(value) < min_items:
            errors.append(f"field '{path}' has {len(value)} items < minItems {min_items}")
        max_items = schema.get("maxItems")
        if isinstance(max_items, int) and len(value) > max_items:
            errors.append(f"field '{path}' has {len(value)} items > maxItems {max_items}")
        items_schema = schema.get("items")
        if isinstance(items_schema, Mapping):
            for idx, item in enumerate(value):
                _validate_value(
                    item,
                    items_schema,
                    path=f"{path}[{idx}]",
                    defs=defs,
                    root=root,
                    errors=errors,
                    depth=depth + 1,
                )

    if isinstance(value, Mapping):
        required = schema.get("required")
        if isinstance(required, list):
            for field_name in required:
                if field_name not in value:
                    missing_path = f"{path}.{field_name}" if path else str(field_name)
                    errors.append(f"missing required field '{missing_path}'")
        properties = schema.get("properties")
        if isinstance(properties, dict):
            if schema.get("additionalProperties") is False:
                extra = sorted(set(value.keys()) - set(properties.keys()))
                if extra:
                    prefix = f"{path}: " if path else ""
                    errors.append(f"{prefix}unexpected fields: {', '.join(extra)}")
            for name, prop_schema in properties.items():
                if name not in value or not isinstance(prop_schema, Mapping):
                    continue
                child_path = f"{path}.{name}" if path else str(name)
                _validate_value(
                    value[name],
                    prop_schema,
                    path=child_path,
                    defs=defs,
                    root=root,
                    errors=errors,
                    depth=depth + 1,
                )


def validate_arguments_against_schema(arguments: Mapping[str, Any], schema: Mapping[str, Any]) -> list[str]:
    """Recursive local validation of tool arguments against canonical JSON Schema (I12 / M-6).

    Enforces ``required``, ``type``, ``enum``, ``const``, numeric bounds,
    string length/pattern, array bounds/items, ``additionalProperties: false``,
    and nested object properties before dispatching an MCP tool whose schema
    incurred dialect normalization losses.
    """
    if not isinstance(arguments, Mapping):
        return ["arguments must be a JSON object"]
    defs: dict[str, Any] = {}
    if isinstance(schema.get("$defs"), dict):
        defs.update(schema["$defs"])
    if isinstance(schema.get("definitions"), dict):
        defs.update(schema["definitions"])
    errors: list[str] = []
    _validate_value(arguments, schema, path="", defs=defs, root=schema, errors=errors, depth=0)
    return errors
