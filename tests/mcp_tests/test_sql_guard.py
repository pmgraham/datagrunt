"""Unit and adversarial security tests for read-only SQL validation and DuckDB sandboxing."""

from __future__ import annotations

import datetime
import decimal
import uuid

import pyarrow as pa
import pytest

from datagrunt.mcp.exceptions import UnsafeSQLError
from datagrunt.mcp.sql_guard import (
    MAX_SQL_LENGTH,
    execute_readonly_sql,
    json_safe_value,
    validate_readonly_sql,
)


class TestValidateReadonlySQL:
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM data",
            "  SELECT a, b FROM data WHERE name = 'DROP TABLE; DELETE' ; ",
            'SELECT "COPY", "DELETE" FROM data',
            "WITH cte AS (SELECT * FROM data) SELECT COUNT(*) FROM cte",
            "/* leading /* nested */ comment */ SELECT 1",
            "-- line comment\nSELECT $$COPY data TO '/tmp/x'$$ AS lit FROM data",
            "DESCRIBE data",
            "SUMMARIZE data",
            "EXPLAIN SELECT * FROM data",
            "SHOW TABLES",
            "VALUES (1, 'ok')",
        ],
    )
    def test_valid_readonly_queries_pass(self, sql: str) -> None:
        cleaned = validate_readonly_sql(sql)
        assert cleaned
        assert not cleaned.endswith(";")

    @pytest.mark.parametrize(
        "bad_sql",
        [
            "",
            "   ",
            "-- just a comment",
            ";",
            "SELECT 1; SELECT 2",
            "SELECT 1; DROP TABLE data",
            "COPY data TO '/tmp/evil.csv'",
            "ATTACH '/tmp/evil.db' AS evil",
            "INSTALL httpfs",
            "LOAD spatial",
            "SET enable_external_access = true",
            "PRAGMA database_list",
            "CALL duckdb_secrets()",
            "CREATE TABLE evil AS SELECT 1",
            "DROP TABLE data",
            "INSERT INTO data VALUES (1)",
            "UPDATE data SET a = 2",
            "DELETE FROM data",
            "SELECT * FROM read_text('/etc/passwd')",
            "SELECT * FROM read_csv('/etc/passwd')",
            "SELECT * FROM read_parquet('/tmp/secret.parquet')",
            "SELECT * FROM glob('/etc/*')",
            "SELECT getenv('DATAGRUNT_MCP_AUTH_TOKEN')",
            "SELECT current_setting('temp_directory')",
            "SELECT * FROM duckdb_secrets()",
            'SELECT name, value FROM "duckdb_settings"()',
            "SELECT \"current_setting\"('temp_directory')",
            "SELECT \"getenv\"('DATAGRUNT_MCP_AUTH_TOKEN')",
            "SELECT E'\\'' AS x; CREATE TABLE z AS SELECT 1; SELECT * FROM z --'",
            "SELECT E'unterminated\\",
            "SELECT 'unterminated",
            'SELECT "unterminated',
            "SELECT $$unterminated",
            "/* unterminated /* comment */",
            "SELECT 1\x00",
            "SELECT " + "1+" * (MAX_SQL_LENGTH // 2) + "1",
        ],
    )
    def test_unsafe_or_malformed_sql_rejected(self, bad_sql: str) -> None:
        with pytest.raises(UnsafeSQLError):
            validate_readonly_sql(bad_sql)

    def test_non_string_sql_rejected(self) -> None:
        with pytest.raises(UnsafeSQLError):
            validate_readonly_sql(123)  # type: ignore[arg-type]


class TestExecuteReadonlySQL:
    def test_queries_both_alias_and_native_table_name_with_truncation(self) -> None:
        table = pa.table({"id": [1, 2, 3, 4, 5], "label": ["a", "b", "c", "d", "e"]})

        res_alias = execute_readonly_sql(
            "tbl_sales_1234abcd",
            table,
            "SELECT id, label FROM data WHERE id >= 2 ORDER BY id",
            max_rows=2,
        )
        assert res_alias["table_name"] == "tbl_sales_1234abcd"
        assert res_alias["alias"] == "data"
        assert res_alias["columns"] == ["id", "label"]
        assert res_alias["row_count"] == 2
        assert res_alias["truncated"] is True
        assert res_alias["rows"] == [{"id": 2, "label": "b"}, {"id": 3, "label": "c"}]

        res_native = execute_readonly_sql(
            "tbl_sales_1234abcd",
            table,
            "SELECT COUNT(*) AS n FROM tbl_sales_1234abcd",
            max_rows=10,
        )
        assert res_native["truncated"] is False
        assert res_native["rows"] == [{"n": 5}]

    def test_duckdb_sandbox_blocks_syntax_and_external_access_errors(self) -> None:
        table = pa.table({"x": [1, 2]})
        with pytest.raises(UnsafeSQLError, match="SQL error"):
            execute_readonly_sql("tbl_x", table, "SELECT nonexistent_col FROM data", max_rows=10)
        with pytest.raises(ValueError):
            execute_readonly_sql("tbl_x", table, "SELECT * FROM data", max_rows=0)

    def test_duplicate_columns_preserved_and_timeout_enforced(self) -> None:
        table = pa.table({"x": [1, 2]})
        dup = execute_readonly_sql("tbl_x", table, "SELECT 1 AS a, 2 AS a, 3 AS a_1", max_rows=5)
        assert dup["columns"] == ["a", "a_1", "a_1_1"]
        assert dup["rows"] == [{"a": 1, "a_1": 2, "a_1_1": 3}]

        with pytest.raises(UnsafeSQLError, match="timed out"):
            execute_readonly_sql(
                "tbl_x",
                table,
                "SELECT sum(hash(range)) FROM range(1000000000)",
                max_rows=5,
                timeout_s=0.1,
            )

    def test_json_safe_value_handles_all_temporal_numeric_and_binary_types(self) -> None:
        uid = uuid.uuid4()
        assert json_safe_value(None) is None
        assert json_safe_value(True) is True
        assert json_safe_value(42) == 42
        assert json_safe_value(3.5) == 3.5
        assert json_safe_value(float("nan")) == "NaN"
        assert json_safe_value(float("inf")) == "Infinity"
        assert json_safe_value(float("-inf")) == "-Infinity"
        assert json_safe_value(decimal.Decimal("12.50")) == "12.50"
        assert json_safe_value(decimal.Decimal("NaN")) == "NaN"
        assert json_safe_value(datetime.date(2026, 11, 30)) == "2026-11-30"
        assert json_safe_value(datetime.time(12, 30, 0)) == "12:30:00"
        assert json_safe_value(datetime.timedelta(seconds=90)) == 90.0
        assert json_safe_value(uid) == str(uid)
        assert json_safe_value(b"hi") == "aGk="
        assert json_safe_value([1, {"k": b"a"}]) == [1, {"k": "YQ=="}]
        assert json_safe_value(object()).startswith("<object")
