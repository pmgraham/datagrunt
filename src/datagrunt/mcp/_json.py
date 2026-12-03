"""Pure-stdlib deterministic JSON primitive conversion for MCP tools (#532)."""

from __future__ import annotations

import base64
import datetime
import decimal
import math
import uuid
from typing import Any

__all__ = ["json_safe_value"]


def json_safe_value(value: Any) -> Any:
    """Convert DuckDB/Polars/Arrow Python values into deterministic JSON-serializable primitives.

    Preserves precision and distinctness (preserve, not transform):
    - ``Decimal`` values serialize as strings so high-precision values never lose digits.
    - Non-finite floats (``NaN``, ``+Inf``, ``-Inf``) serialize as explicit strings so
      they remain distinct from SQL ``NULL`` (``None``).
    """
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return value
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return value.total_seconds()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, (list, tuple)):
        return [json_safe_value(item) for item in value]
    if isinstance(value, dict):
        return {str(k): json_safe_value(v) for k, v in value.items()}
    return str(value)
