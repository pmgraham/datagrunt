"""Hardened read-only SQL validation and sandboxed DuckDB execution for MCP."""

from __future__ import annotations

import json
import threading
from typing import Any

import duckdb
import pyarrow as pa

from datagrunt.mcp._json import json_safe_value
from datagrunt.mcp.config import DEFAULT_MAX_SQL_RESULT_BYTES, SQL_MEMORY_RE
from datagrunt.mcp.exceptions import UnsafeSQLError

__all__ = [
    "ALLOWED_LEADING_KEYWORDS",
    "ALLOWED_STATEMENT_TYPES",
    "FORBIDDEN_FUNCTIONS",
    "FORBIDDEN_KEYWORDS",
    "MAX_SQL_LENGTH",
    "execute_readonly_sql",
    "json_safe_value",
    "validate_readonly_sql",
]

MAX_SQL_LENGTH = 32_768

ALLOWED_STATEMENT_TYPES = frozenset(
    {
        duckdb.StatementType.SELECT,
        duckdb.StatementType.EXPLAIN,
    }
)

ALLOWED_LEADING_KEYWORDS = frozenset(
    {
        "SELECT",
        "WITH",
        "EXPLAIN",
        "DESCRIBE",
        "SUMMARIZE",
        "SHOW",
        "VALUES",
    }
)

FORBIDDEN_KEYWORDS = frozenset(
    {
        "ALTER",
        "ATTACH",
        "BEGIN",
        "CALL",
        "CHECKPOINT",
        "COMMIT",
        "COPY",
        "CREATE",
        "DEALLOCATE",
        "DELETE",
        "DETACH",
        "DROP",
        "EXECUTE",
        "EXPORT",
        "FORCE",
        "GRANT",
        "IMPORT",
        "INSERT",
        "INSTALL",
        "LOAD",
        "MERGE",
        "PRAGMA",
        "PREPARE",
        "RESET",
        "REVOKE",
        "ROLLBACK",
        "SET",
        "TRANSACTION",
        "TRUNCATE",
        "UPDATE",
        "USE",
        "VACUUM",
    }
)

# Defense-in-depth blocklist on top of DuckDB's `enable_external_access=false`:
# blocks file-reading table functions and environment/secret/settings introspection.
FORBIDDEN_FUNCTIONS = frozenset(
    {
        "CURRENT_SETTING",
        "DELTA_SCAN",
        "DUCKDB_EXTENSIONS",
        "DUCKDB_SECRETS",
        "DUCKDB_SETTINGS",
        "GETENV",
        "GLOB",
        "ICEBERG_SCAN",
        "PARQUET_FILE_METADATA",
        "PARQUET_METADATA",
        "PARQUET_SCAN",
        "PARQUET_SCHEMA",
        "POSTGRES_SCAN",
        "READ_BLOB",
        "READ_CSV",
        "READ_CSV_AUTO",
        "READ_JSON",
        "READ_JSON_AUTO",
        "READ_JSON_OBJECTS",
        "READ_JSON_OBJECTS_AUTO",
        "READ_NDJSON",
        "READ_NDJSON_AUTO",
        "READ_NDJSON_OBJECTS",
        "READ_PARQUET",
        "READ_TEXT",
        "READ_XLSX",
        "SNIFF_CSV",
        "SQLITE_SCAN",
        "WHICH_SECRET",
    }
)


def _tokenize_sql(sql: str) -> list[tuple[str, str]]:
    """Tokenize SQL into ``(kind, value)`` pairs while stripping comments and quoted literals.

    Handles standard single-quoted strings, DuckDB C-escape ``E'...'`` / ``e'...'``
    strings (where ``\\`` escapes the next character), double-quoted identifiers
    (preserving their uppercased unescaped name for function-blocklist checks),
    PostgreSQL/DuckDB dollar-quoted strings (``$$...$$`` / ``$tag$...$tag$``),
    ``--`` line comments, and nested ``/* ... */`` block comments.
    """
    tokens: list[tuple[str, str]] = []
    n = len(sql)
    i = 0

    while i < n:
        ch = sql[i]

        if ch.isspace():
            i += 1
            continue

        # Line comment: -- ... \n
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            continue

        # Nested block comment: /* ... */
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if depth != 0:
                raise UnsafeSQLError("Unterminated block comment in SQL query")
            continue

        # DuckDB / Postgres C-style escape string: E'...' or e'...'
        if ch in ("E", "e") and i + 1 < n and sql[i + 1] == "'":
            i += 2
            closed = False
            while i < n:
                if sql[i] == "\\":
                    i += 2
                    continue
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                i += 1
            if not closed:
                raise UnsafeSQLError("Unterminated escape string literal in SQL query")
            tokens.append(("STRING", ""))
            continue

        # Standard single-quoted string literal
        if ch == "'":
            i += 1
            closed = False
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                i += 1
            if not closed:
                raise UnsafeSQLError("Unterminated string literal in SQL query")
            tokens.append(("STRING", ""))
            continue

        # Double-quoted identifier — retain unescaped uppercase name so quoted function calls
        # like "duckdb_settings"() or "current_setting"('x') cannot bypass FORBIDDEN_FUNCTIONS.
        if ch == '"':
            i += 1
            chars: list[str] = []
            closed = False
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        chars.append('"')
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                chars.append(sql[i])
                i += 1
            if not closed:
                raise UnsafeSQLError("Unterminated quoted identifier in SQL query")
            tokens.append(("IDENT", "".join(chars).upper()))
            continue

        # Dollar-quoted string literal: $tag$...$tag$
        if ch == "$":
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            if j < n and sql[j] == "$":
                tag = sql[i : j + 1]
                end = sql.find(tag, j + 1)
                if end == -1:
                    raise UnsafeSQLError("Unterminated dollar-quoted string in SQL query")
                i = end + len(tag)
                tokens.append(("STRING", ""))
                continue

        if ch == ";":
            tokens.append(("SEMI", ";"))
            i += 1
            continue

        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] in ("_", "$")):
                j += 1
            tokens.append(("WORD", sql[i:j].upper()))
            i = j
            continue

        tokens.append(("OTHER", ch))
        i += 1

    return tokens


def validate_readonly_sql(sql: str) -> str:
    """Validate that ``sql`` is a single, read-only analytical statement.

    Combines lexical inspection (blocking mutating keywords and restricted
    external/introspection functions even when double-quoted) with DuckDB's own
    parser (``extract_statements``) so lexer/parser discrepancies cannot smuggle
    extra statements.
    """
    if not isinstance(sql, str):
        raise UnsafeSQLError(f"sql must be a string, got {type(sql).__name__}")
    if "\x00" in sql:
        raise UnsafeSQLError("sql must not contain NUL bytes")
    stripped = sql.strip()
    if not stripped:
        raise UnsafeSQLError("sql must not be empty")
    if len(stripped) > MAX_SQL_LENGTH:
        raise UnsafeSQLError(f"sql exceeds maximum length of {MAX_SQL_LENGTH} characters")

    tokens = _tokenize_sql(stripped)
    if not tokens:
        raise UnsafeSQLError("sql contains no executable tokens")

    # Allow a single trailing semicolon; reject any other semicolon (multi-statement).
    if tokens[-1][0] == "SEMI":
        tokens = tokens[:-1]
        if not tokens:
            raise UnsafeSQLError("sql contains no executable tokens")
        stripped = stripped.rstrip().removesuffix(";").rstrip()

    if any(kind == "SEMI" for kind, _ in tokens):
        raise UnsafeSQLError("Multiple SQL statements are not allowed")

    first_kind, first_val = tokens[0]
    if first_kind != "WORD" or first_val not in ALLOWED_LEADING_KEYWORDS:
        raise UnsafeSQLError(
            f"Only read-only queries starting with {sorted(ALLOWED_LEADING_KEYWORDS)} are allowed; "
            f"got {first_val or first_kind!r}"
        )

    for idx, (kind, val) in enumerate(tokens):
        if kind == "WORD" and val in FORBIDDEN_KEYWORDS:
            raise UnsafeSQLError(f"Disallowed SQL keyword {val!r} in read-only query")
        if kind in ("WORD", "IDENT") and val in FORBIDDEN_FUNCTIONS:
            next_is_call = idx + 1 < len(tokens) and tokens[idx + 1] == ("OTHER", "(")
            if next_is_call or val == "GETENV":
                raise UnsafeSQLError(f"Disallowed SQL function {val!r} in sandboxed query")

    return stripped


def _deduplicate_columns(raw_columns: list[str]) -> list[str]:
    """Ensure duplicate SQL output column names never silently collapse in row dicts."""
    seen: dict[str, int] = {}
    result: list[str] = []
    for name in raw_columns:
        count = seen.get(name, 0)
        if count == 0:
            result.append(name)
        else:
            candidate = f"{name}_{count}"
            while candidate in seen:
                count += 1
                candidate = f"{name}_{count}"
            result.append(candidate)
            seen[candidate] = 1
        seen[name] = count + 1
    return result


def _value_definitely_exceeds_budget(val: Any, limit: int) -> bool:
    """Fast pre-check before JSON/base64 serialization for huge string/binary cells."""
    if isinstance(val, str):
        return len(val) > limit
    if isinstance(val, (bytes, bytearray, memoryview)):
        return len(val) > limit
    return False


def execute_readonly_sql(
    table_name: str,
    arrow_table: pa.Table,
    sql: str,
    *,
    max_rows: int,
    max_memory: str = "512MB",
    max_result_bytes: int = DEFAULT_MAX_SQL_RESULT_BYTES,
    timeout_s: float = 30.0,
    alias: str = "data",
) -> dict[str, Any]:
    """Execute a validated single-statement read-only SQL query in a locked-down DuckDB session.

    Uses DuckDB's own parser (``conn.extract_statements``) to verify single-statement
    read-only ``StatementType`` and executes the parsed statement object directly,
    guarded by a ``threading.Timer`` calling ``conn.interrupt()`` after ``timeout_s``
    and a cumulative serialized JSON byte cap ``max_result_bytes``.
    """
    cleaned_sql = validate_readonly_sql(sql)
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows < 1:
        raise ValueError(f"max_rows must be a positive integer, got {max_rows!r}")
    if not isinstance(max_memory, str) or not SQL_MEMORY_RE.match(max_memory):
        raise ValueError(f"max_memory must match '<positive int>(KB|MB|GB)' (e.g. '512MB'), got {max_memory!r}")
    if isinstance(max_result_bytes, bool) or not isinstance(max_result_bytes, int) or max_result_bytes < 1:
        raise ValueError(f"max_result_bytes must be a positive integer, got {max_result_bytes!r}")
    if (
        isinstance(timeout_s, bool)
        or not isinstance(timeout_s, (int, float))
        or not (0.01 <= float(timeout_s) <= 300.0)
    ):
        raise ValueError(f"timeout_s must be between 0.01 and 300.0 seconds, got {timeout_s!r}")

    conn = duckdb.connect(":memory:")
    timer: threading.Timer | None = None
    timed_out = False

    def _on_timeout() -> None:
        nonlocal timed_out
        timed_out = True
        try:
            conn.interrupt()
        except Exception:  # noqa: BLE001 - connection may already be closing
            pass

    try:
        conn.register(table_name, arrow_table)
        if alias and alias != table_name:
            conn.register(alias, arrow_table)

        # Lock down the session BEFORE parsing or running any user SQL.
        conn.execute("SET temp_directory=''")
        conn.execute("SET autoinstall_known_extensions=false")
        conn.execute("SET autoload_known_extensions=false")
        conn.execute("SET enable_external_access=false")
        conn.execute(f"SET max_memory='{max_memory}'")
        conn.execute("SET threads=1")
        conn.execute("SET lock_configuration=true")

        # Verify lockdown took effect (fail closed).
        reported = conn.sql(
            "SELECT current_setting('temp_directory'), current_setting('enable_external_access')"
        ).fetchall()
        if reported != [("", False)]:
            raise UnsafeSQLError("DuckDB sandbox lockdown verification failed")

        # Authoritative parse via DuckDB's own C++ parser: eliminates lexer/parser skew.
        try:
            statements = conn.extract_statements(cleaned_sql)
        except duckdb.Error as exc:
            first_line = str(exc).splitlines()[0] if str(exc) else "SQL parse error"
            raise UnsafeSQLError(f"SQL error: {first_line}") from exc

        if len(statements) != 1:
            raise UnsafeSQLError("Multiple SQL statements are not allowed")
        stmt = statements[0]
        if stmt.type not in ALLOWED_STATEMENT_TYPES:
            raise UnsafeSQLError(f"Disallowed SQL statement type {stmt.type.name!r} in read-only query")

        timer = threading.Timer(timeout_s, _on_timeout)
        timer.daemon = True
        timer.start()

        try:
            cursor = conn.execute(stmt)
            description = cursor.description or []
            columns = _deduplicate_columns([col[0] for col in description])
            cumulative_bytes = len(json.dumps(columns, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) + 2
            rows: list[dict[str, Any]] = []
            truncated = False

            while True:
                raw_row = cursor.fetchone()
                if raw_row is None:
                    break
                if len(rows) >= max_rows:
                    truncated = True
                    break
                if any(_value_definitely_exceeds_budget(val, max_result_bytes) for val in raw_row):
                    if not rows:
                        raise UnsafeSQLError(f"SQL query result exceeds max_result_bytes ({max_result_bytes} bytes)")
                    truncated = True
                    break
                safe_row = {col: json_safe_value(val) for col, val in zip(columns, raw_row)}
                row_bytes = len(json.dumps(safe_row, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) + (
                    1 if rows else 0
                )
                if cumulative_bytes + row_bytes > max_result_bytes:
                    if not rows:
                        raise UnsafeSQLError(f"SQL query result exceeds max_result_bytes ({max_result_bytes} bytes)")
                    truncated = True
                    break
                cumulative_bytes += row_bytes
                rows.append(safe_row)
        except duckdb.InterruptException as exc:
            if timed_out:
                raise UnsafeSQLError(f"SQL query timed out after {timeout_s:g}s") from exc
            raise UnsafeSQLError("SQL query was interrupted") from exc
        except duckdb.PermissionException as exc:
            # Never leak host paths from DuckDB's PermissionException message.
            raise UnsafeSQLError("SQL query blocked by DuckDB sandbox") from exc
        except duckdb.Error as exc:
            first_line = str(exc).splitlines()[0] if str(exc) else "SQL execution failed"
            raise UnsafeSQLError(f"SQL error: {first_line}") from exc

        return {
            "table_name": table_name,
            "alias": alias,
            "columns": columns,
            "row_count": len(rows),
            "truncated": truncated,
            "rows": rows,
        }
    finally:
        if timer is not None:
            timer.cancel()
        conn.close()
