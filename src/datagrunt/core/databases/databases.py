"""Module for interfacing with databases."""

# standard library
import logging
import os
import re
import secrets
import shutil
import tempfile
import warnings
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from functools import cached_property
from pathlib import Path

# third party libraries
import duckdb

# local imports
from datagrunt.core.csv_io import (
    CSVColumnNameNormalizer,
    CSVDelimiter,
    CSVDialect,
    _check_csv_ragged_and_warn,
    _count_leading_physical_lines_before_header,
)
from datagrunt.core.file_io._safe_write import validate_export_filename
from datagrunt.core.file_io.fileproperties import database_table_name_for_path, validate_regular_file

logger = logging.getLogger(__name__)

# Implicit DuckDB disk/network side effects turned off on private in-memory
# connections (mirrors datagrunt.pdf._database.private_connection).
_DUCKDB_WRITES_OFF = (
    "SET temp_directory=''",
    "SET autoinstall_known_extensions=false",
    "SET autoload_known_extensions=false",
    "SET allow_community_extensions=false",
    "SET allow_persistent_secrets=false",
)
_DUCKDB_WRITE_SETTINGS = (
    "SELECT current_setting('temp_directory'), "
    "current_setting('autoinstall_known_extensions'), "
    "current_setting('autoload_known_extensions'), "
    "current_setting('allow_community_extensions'), "
    "current_setting('allow_persistent_secrets')"
)
_DUCKDB_WRITES_OFF_REPORTED = [("", False, False, False, False)]
_DUCKDB_GLOB_CHARS = frozenset("*?[]")


def private_in_memory_connection(*, disable_external_access: bool = False, lock_configuration: bool = False):
    """Return a private in-memory DuckDB connection with disk spill, extension loading, and persistent secrets disabled.

    Args:
        disable_external_access: When ``True``, also disable filesystem and
            network access (``SET enable_external_access=false``).
        lock_configuration: When ``True``, prevent subsequent ``SET`` statements
            from weakening settings (``SET lock_configuration=true``).

    Raises:
        RuntimeError: If DuckDB does not report the expected hardened settings
            after applying configuration statements.
    """
    conn = duckdb.connect(":memory:")
    try:
        for statement in _DUCKDB_WRITES_OFF:
            conn.execute(statement)
        reported = conn.sql(_DUCKDB_WRITE_SETTINGS).fetchall()
        if reported != _DUCKDB_WRITES_OFF_REPORTED:
            raise RuntimeError(f"DuckDB reports hardened settings {reported!r} after {'; '.join(_DUCKDB_WRITES_OFF)}")
        if disable_external_access:
            conn.execute("SET enable_external_access=false")
            if conn.sql("SELECT current_setting('enable_external_access')").fetchall() != [(False,)]:
                raise RuntimeError("DuckDB failed to disable enable_external_access")
        if lock_configuration:
            conn.execute("SET lock_configuration=true")
            if conn.sql("SELECT current_setting('lock_configuration')").fetchall() != [(True,)]:
                raise RuntimeError("DuckDB failed to lock configuration")
    except BaseException:
        conn.close()
        raise
    return conn


def _confined_read_connection(allowed_paths: Sequence[Path]):
    """Return a locked-down DuckDB connection permitted to read only ``allowed_paths``."""
    conn = private_in_memory_connection()
    try:
        escaped_list = ", ".join("'" + p.as_posix().replace("'", "''") + "'" for p in allowed_paths)
        conn.execute(f"SET allowed_paths=[{escaped_list}]")
        conn.execute("SET enable_external_access=false")
        conn.execute("SET lock_configuration=true")
        locked = conn.sql(
            "SELECT current_setting('enable_external_access'), current_setting('lock_configuration')"
        ).fetchall()
        if locked != [(False, True)]:
            raise RuntimeError(f"DuckDB failed to confine read connection: {locked!r}")
    except BaseException:
        conn.close()
        raise
    return conn


def _has_glob_chars(text: str) -> bool:
    """Return True if ``text`` contains any DuckDB glob wildcard metacharacter."""
    return any(ch in _DUCKDB_GLOB_CHARS for ch in text)


class DuckDBQueries:
    """Class to store DuckDB database queries and query strings."""

    def __init__(self, filepath, lenient=False):
        """
        Initialize the DuckDBQueries class.

        Each instance owns a private in-memory DuckDB connection so that
        concurrent readers/writers - or simply multiple instances in the
        same process - never share global state. Combined with a table name
        that is unique per file path, this prevents one file's table from
        silently overwriting another's.

        Args:
            filepath (str or Path): Path to the file.
            lenient (bool): Whether to run in lenient mode.
        """
        self.filepath = Path(filepath)
        self.lenient = lenient
        self.database_table_name = self._set_database_table_name()
        # Opened lazily on first access via the ``connection`` property. Many
        # construction paths (reading a table name, or any polars/pyarrow read)
        # never touch DuckDB, so eagerly opening a connection here would waste
        # one on every such instance.
        self._connection = None
        # Tracks how the cached table was imported (None until first import,
        # then True/False for normalize_columns) so create_table can reuse the
        # table for matching calls and re-import only when the mode changes.
        self._imported_normalize_columns = None
        # Scoped literal path used during confined read_csv sessions so paths
        # with glob metacharacters (*, ?, [..]) never expand sibling files.
        self._import_path_override: Path | None = None

    @property
    def _escaped_filepath_literal(self):
        """Return the file path as a single-quote-escaped SQL string literal.

        DuckDB string literals are single-quoted, so a path containing an
        apostrophe (e.g. ``o'hara.csv``) must double the quote to avoid
        producing broken SQL. Refuses direct SQL interpolation of filenames
        containing glob metacharacters outside a confined literal session.
        """
        if self._import_path_override is not None:
            return self._import_path_override.as_posix().replace("'", "''")
        if _has_glob_chars(self.filepath.name):
            raise ValueError(
                f"Refusing to interpolate glob metacharacters in filename {self.filepath.name!r} "
                "into SQL read_csv; use create_table() or sample_dataframe()."
            )
        return Path(self.filepath).as_posix().replace("'", "''")

    @contextmanager
    def _literal_import_session(self) -> Iterator[list[Path]]:
        """Yield allowed paths for a confined DuckDB ``read_csv`` session.

        When the resolved path contains DuckDB glob metacharacters (``*``,
        ``?``, ``[``, ``]``), binds a short-lived literal link inside a private
        ``0o700`` temporary directory so DuckDB opens only that exact regular
        file and never glob-expands sibling files.
        """
        validate_regular_file(self.filepath)
        resolved = self.filepath.resolve()
        prev_override = self._import_path_override
        if not _has_glob_chars(resolved.as_posix()):
            self._import_path_override = resolved
            try:
                yield [resolved]
            finally:
                self._import_path_override = prev_override
            return

        with tempfile.TemporaryDirectory(prefix="dg_csv_lit_") as tmpdir:
            link = Path(tmpdir) / "input.csv"
            try:
                os.symlink(resolved, link)
            except OSError:
                try:
                    os.link(resolved, link)
                except OSError:
                    shutil.copyfile(resolved, link)
            allowed = [link, resolved]
            self._import_path_override = link
            try:
                yield allowed
            finally:
                self._import_path_override = prev_override

    def _import_into_connection(self) -> None:
        """Import the CSV through a confined DuckDB session and load into ``self.connection``."""
        with self._literal_import_session() as allowed:
            import_sql = self.import_csv_query()
            confined = _confined_read_connection(allowed)
            tmp_view = f"__dg_import_{secrets.token_hex(6)}"
            try:
                confined.sql(import_sql)
                batch_reader = confined.sql(f"SELECT * FROM {self.database_table_name}").arrow()
                self.connection.register(tmp_view, batch_reader)
                try:
                    self.connection.sql(
                        f"CREATE OR REPLACE TABLE {self.database_table_name} AS SELECT * FROM {tmp_view}"
                    )
                finally:
                    self.connection.unregister(tmp_view)
            finally:
                confined.close()

    @property
    def connection(self):
        """Return this instance's DuckDB connection, opening it on first use.

        The connection is created lazily so that constructing a
        ``DuckDBQueries`` (e.g. just to read ``database_table_name``) does not
        open a connection. The public attribute name is unchanged, so existing
        callers that do ``self.connection.sql(...)`` continue to work exactly
        as they did with the previous eager attribute.
        """
        if self._connection is None:
            self._connection = private_in_memory_connection()
        return self._connection

    @cached_property
    def skip_rows(self):
        """Leading physical lines DuckDB must skip before the header.

        DuckDB's read_csv ``skip`` operates on physical lines and, unlike
        Polars/PyArrow, does not natively ignore leading blank lines. Skip
        every leading physical line up to (but not including) the header,
        which ``header=true`` then consumes. See issue #85. ``max(..., 0)``
        guards files with no header line (empty/blank), where the helper
        returns 0 and DuckDB rejects a negative ``skip``.

        Computed lazily: only the DuckDB import path consumes this, so
        Polars/PyArrow engines (which build a DuckDBQueries only for the table
        name) never pay the leading-line scan.
        """
        return max(_count_leading_physical_lines_before_header(self.filepath) - 1, 0)

    def load_spatial_extension(self, connection):
        """Deprecated and disabled: remote DuckDB extension installs are forbidden.

        Excel exports use local XlsxWriter via ``write_excel()``.
        """
        del connection
        warnings.warn(
            "DuckDBQueries.load_spatial_extension() is deprecated and disabled; "
            "Excel exports use local XlsxWriter via write_excel().",
            DeprecationWarning,
            stacklevel=2,
        )
        raise RuntimeError(
            "DuckDBQueries.load_spatial_extension() is disabled for security: "
            "installing remote DuckDB extensions over the network is not permitted."
        )

    @cached_property
    def delimiter(self):
        """Get the delimiter."""
        return CSVDelimiter(self.filepath).delimiter

    @cached_property
    def quotechar(self):
        """Get the quote character."""
        try:
            return CSVDialect(self.filepath).quotechar
        except Exception:  # noqa: BLE001 - dialect sniffing is best-effort; default to "
            logger.debug("Quote-char sniffing failed for %s; defaulting to double quote", self.filepath, exc_info=True)
            return '"'

    @staticmethod
    def _escape_sql_literal(value):
        """Escape a value for use inside a single-quoted SQL string literal.

        Doubling embedded apostrophes prevents an export path containing a
        quote (e.g. ``my'data.csv``) from terminating the literal early and
        producing broken ``COPY ... TO '...'`` SQL.

        Args:
            value (str): The raw string to place inside a literal.

        Returns:
            str: The escaped string (without the surrounding quotes).
        """
        return str(value).replace("'", "''")

    @staticmethod
    def _escape_identifier(name):
        """Escape a column name for use inside a double-quoted SQL identifier.

        DuckDB identifiers are double-quoted, so a quote in a column name (which
        can come straight from a CSV header cell) must be doubled or it
        terminates the identifier early and produces broken SQL.

        Args:
            name (str): The raw column name.

        Returns:
            str: The escaped name (without the surrounding double quotes).
        """
        return str(name).replace('"', '""')

    @staticmethod
    def _build_lenient_columns_param(columns):
        """Build the ``columns={...}`` struct for a lenient ``read_csv`` call.

        Each column name becomes a single-quoted SQL string literal, so any
        apostrophe in a header cell must be doubled or it terminates the literal
        early and produces broken SQL.

        Args:
            columns (list[str]): Header-derived column names.

        Returns:
            str: A DuckDB struct literal mapping each column to ``'VARCHAR'``.
        """
        entries = ", ".join(f"'{name.replace(chr(39), chr(39) * 2)}': 'VARCHAR'" for name in columns)
        return "{" + entries + "}"

    def close(self):
        """Close this instance's DuckDB connection.

        Provides deterministic disposal of the per-instance in-memory
        connection. Safe to call multiple times. There is intentionally no
        ``__del__``: relying on the garbage collector to close connections is
        unreliable - timing is non-deterministic and module globals may already
        be torn down at interpreter shutdown.

        Note: any lazy ``DuckDBPyRelation`` still referencing this connection
        becomes invalid once it is closed, so only call ``close()`` once you are
        done with results derived from this instance.
        """
        # Only close if a connection was actually opened, and reset the backing
        # attribute so a later access transparently reopens one (preserving the
        # always-usable contract of the previous eager attribute).
        if self._connection is not None:
            self._connection.close()
            self._connection = None
            # The imported table lived in the in-memory database that was just
            # destroyed; reset the import cache so a reopened connection
            # re-imports instead of reusing a table that no longer exists.
            self._imported_normalize_columns = None

    def __enter__(self):
        """Enter a ``with`` block, returning this instance."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Close the connection on leaving the ``with`` block (normal or error).

        ``close()`` is idempotent and resets the lazy-connection/import-cache
        state, so the instance stays usable after the block - a later access
        transparently reopens. Returns ``None`` so any in-flight exception
        propagates.
        """
        self.close()

    def _format_filename_string(self):
        """Remove all non alphanumeric characters from the file stem."""
        return re.sub(r"[^a-zA-Z0-9]", "", self.filepath.stem)

    def _set_database_table_name(self):
        """Return a unique, deterministic table name for this file.

        The name combines a constant ``tbl_`` prefix with the sanitized file
        stem and a short hash of the file's absolute path. The hash is
        deterministic, so every DuckDBQueries instance created for the same
        file agrees on the same table name (callers can therefore still
        reference ``db_table`` in their queries). At the same time, two
        different files that happen to share a stem (e.g. ``dirA/data.csv``
        and ``dirB/data.csv``) resolve to distinct tables and cannot overwrite
        each other.

        The ``tbl_`` prefix guarantees the name starts with a letter. The table
        name is interpolated unquoted into every query, and DuckDB rejects an
        unquoted identifier that begins with a digit, so a numeric-leading
        filename (e.g. ``2026_sales.csv``) would otherwise produce a
        ParserException (issue #149).

        Returns:
            str: The unique table name.
        """
        return database_table_name_for_path(self.filepath)

    def set_export_filename(self, default_filename, export_filename=None):
        """Return the validated local export filename if explicitly provided, else the default.

        Raises ``ValueError`` when ``export_filename`` is empty/whitespace-only,
        contains NUL bytes, uses a URI scheme (e.g. ``s3://``, ``https://``), or
        does not name a file.
        """
        return validate_export_filename(default_filename, export_filename, param_name="export_filename")

    def import_csv_query(self):
        """Query to import a CSV file into a DuckDB table.

        Returns:
            str: The query to import the CSV file.
        """
        if self.lenient:
            from datagrunt.core.csv_io import CSVColumns

            cols = CSVColumns(self.filepath, delimiter=self.delimiter).columns
            cols_param = self._build_lenient_columns_param(cols)
            return f"""
                CREATE OR REPLACE TABLE {self.database_table_name} AS
                SELECT *
                FROM read_csv('{self._escaped_filepath_literal}',
                                delim='{self._escape_sql_literal(self.delimiter)}',
                                header=true,
                                columns={cols_param},
                                quote='{self.quotechar.replace("'", "''")}',
                                null_padding=true,
                                all_varchar=True,
                                auto_detect=false,
                                strict_mode=false,
                                skip={self.skip_rows});
                """
        # comment='' pins comment handling OFF despite auto_detect=true. The
        # sniffer otherwise infers comment='#' for files mixing a leading '#'
        # block with '#'-prefixed data rows and swallows the data rows
        # (issue #141). Leading comment blocks are already handled via skip,
        # and mid-file '#' lines are data on the polars/pyarrow engines.
        else:
            return f"""
                CREATE OR REPLACE TABLE {self.database_table_name} AS
                SELECT *
                FROM read_csv('{self._escaped_filepath_literal}',
                                auto_detect=true,
                                comment='',
                                delim='{self._escape_sql_literal(self.delimiter)}',
                                header=true,
                                quote='{self.quotechar.replace("'", "''")}',
                                null_padding=true,
                                all_varchar=True,
                                strict_mode=true,
                                skip={self.skip_rows});
                """

    def import_csv_query_normalize_columns(self):
        """
        Query to import a CSV file into a DuckDB table and normalize column
        names.

        Returns:
            str: The query to import the CSV file and normalize column names.
        """
        if self.lenient:
            from datagrunt.core.csv_io import CSVColumns

            cols = CSVColumns(self.filepath, delimiter=self.delimiter).columns
            cols_param = self._build_lenient_columns_param(cols)
            return f"""
                CREATE OR REPLACE TABLE {self.database_table_name} AS
                SELECT *
                FROM read_csv('{self._escaped_filepath_literal}',
                                delim='{self._escape_sql_literal(self.delimiter)}',
                                header=true,
                                columns={cols_param},
                                quote='{self.quotechar.replace("'", "''")}',
                                null_padding=true,
                                all_varchar=True,
                                auto_detect=false,
                                strict_mode=false,
                                normalize_names=true,
                                skip={self.skip_rows});
                """
        else:
            return f"""
                CREATE OR REPLACE TABLE {self.database_table_name} AS
                SELECT *
                FROM read_csv('{self._escaped_filepath_literal}',
                                auto_detect=true,
                                comment='',
                                delim='{self._escape_sql_literal(self.delimiter)}',
                                header=true,
                                quote='{self.quotechar.replace("'", "''")}',
                                null_padding=true,
                                all_varchar=True,
                                strict_mode=true,
                                normalize_names=true,
                                skip={self.skip_rows});
                """

    def select_from_duckdb_table(self):
        """Query to select from a DuckDB table."""
        return f"SELECT * FROM {self.database_table_name}"

    def sample_csv_query(self, limit):
        """Query to stream the first ``limit`` rows directly from the CSV file.

        Unlike :meth:`import_csv_query`, this does not create a table; the
        ``LIMIT`` lets DuckDB stop reading once enough rows are produced, so the
        whole file is never materialized just to return a small sample. The
        ``read_csv`` options mirror :meth:`import_csv_query` so the sampled rows
        and column headers match a full import.

        Args:
            limit (int): The maximum number of rows to return.

        Returns:
            str: The SQL query to stream the sample rows.

        Raises:
            ValueError: If ``limit`` is not a positive integer.
        """
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError(f"limit must be a positive integer, got {limit!r}")
        if self.lenient:
            from datagrunt.core.csv_io import CSVColumns

            cols = CSVColumns(self.filepath, delimiter=self.delimiter).columns
            cols_param = self._build_lenient_columns_param(cols)
            read_csv = f"""read_csv('{self._escaped_filepath_literal}',
                                delim='{self._escape_sql_literal(self.delimiter)}',
                                header=true,
                                columns={cols_param},
                                quote='{self.quotechar.replace("'", "''")}',
                                null_padding=true,
                                all_varchar=True,
                                auto_detect=false,
                                strict_mode=false,
                                skip={self.skip_rows})"""
        else:
            read_csv = f"""read_csv('{self._escaped_filepath_literal}',
                                auto_detect=true,
                                comment='',
                                delim='{self._escape_sql_literal(self.delimiter)}',
                                header=true,
                                quote='{self.quotechar.replace("'", "''")}',
                                null_padding=true,
                                all_varchar=True,
                                strict_mode=true,
                                skip={self.skip_rows})"""
        return f"SELECT * FROM {read_csv} LIMIT {limit}"

    def export_csv_query(self, filename):
        """
        Query to export a DuckDB table to a CSV file.

        Args:
            filename (str): The name of the output file.

        Returns:
            str: The SQL query to export the table to a CSV file.
        """
        filename = self._escape_sql_literal(validate_export_filename(filename, filename, param_name="filename"))
        return f"COPY {self.database_table_name} TO '{filename}' (FORMAT CSV, HEADER, DELIMITER ',');"  # noqa: E501

    def export_excel_query(self, filename):
        """
        Query to export a DuckDB table to an Excel file.

        Args:
            filename (str): The name of the output file.

        Returns:
            str: The SQL query to export the table to an Excel file.
        """
        filename = self._escape_sql_literal(validate_export_filename(filename, filename, param_name="filename"))
        return f"""
            COPY (SELECT * FROM {self.database_table_name})
            TO '{filename}'(FORMAT GDAL, DRIVER 'xlsx')
        """

    def export_json_query(self, filename):
        """
        Query to export a DuckDB table to a JSON file.

        Args:
            filename (str): The name of the output file.

        Returns:
            str: The SQL query to export the table to a JSON file.
        """
        filename = self._escape_sql_literal(validate_export_filename(filename, filename, param_name="filename"))
        return f"COPY (SELECT * FROM {self.database_table_name}) TO '{filename}' (FORMAT JSON, ARRAY true)"  # noqa: E501

    def export_json_newline_delimited_query(self, filename):
        """
        Query to export a DuckDB table to a JSON file with newline delimited.

        Args:
            filename (str): The name of the output file.

        Returns:
            str: The SQL query to export the table to a JSON file with newline
            delimited.
        """
        filename = self._escape_sql_literal(validate_export_filename(filename, filename, param_name="filename"))
        return f"COPY (SELECT * FROM {self.database_table_name}) TO '{filename}' (FORMAT JSON)"  # noqa: E501

    def export_parquet_query(self, filename):
        """
        Query to export a DuckDB table to a Parquet file.

        Args:
            filename (str): The name of the output file.

        Returns:
            str: The SQL query to export the table to a Parquet file.
        """
        filename = self._escape_sql_literal(validate_export_filename(filename, filename, param_name="filename"))
        return f"COPY (SELECT * FROM {self.database_table_name}) TO '{filename}' (FORMAT PARQUET)"  # noqa: E501

    def update_and_normalize_column_names(self):
        """Query to update column names in a DuckDB table.

        DuckDB has a built-in function to normalize column names. However,
        the format of the column names from the native DuckDB function often
        differs from the class CSVColumnNameNormalizer. Because other types
        of engines throughout the ecosystem may have different conventions,
        this method uses the CSVColumnNameNormalizer class to ensure
        consistent naming conventions across different processing engines.

        The rename is done as a single atomic rebuild rather than a sequence of
        ``ALTER TABLE ... RENAME COLUMN`` statements. Sequential renames can
        collide mid-flight: if two distinct headers normalize to the same name
        (e.g. ``Col A`` and ``col_a`` both -> ``col_a``), an intermediate rename
        would target a name a not-yet-renamed column still holds, raising a
        CatalogException. Projecting every column to its new name in one
        ``CREATE OR REPLACE TABLE ... AS SELECT`` avoids any intermediate state.
        """
        self._import_into_connection()
        table_columns = self.connection.sql(f"SELECT * FROM {self.database_table_name} LIMIT 0").columns
        normalizer = CSVColumnNameNormalizer(self.filepath, columns=table_columns)
        # The normalizer guarantees the new names are unique among themselves,
        # so the projection below cannot produce a duplicate output column.
        # Double-quote-escape both identifiers; a quote in a header cell would
        # otherwise break the projection SQL (#82).
        projections = ", ".join(
            f'"{self._escape_identifier(old_name)}" AS "{self._escape_identifier(new_name)}"'
            for old_name, new_name in zip(table_columns, normalizer.columns_normalized)
        )
        rebuild_sql = (
            f"CREATE OR REPLACE TABLE {self.database_table_name} AS "
            f"SELECT {projections} FROM {self.database_table_name}"
        )
        self.connection.sql(rebuild_sql)

    def _table_is_current(self, normalize_columns):
        """Return True if the cached table already matches the requested import.

        The table name is deterministic per file path, so once the import has
        run on this instance's connection the table can be reused - but only
        when the requested ``normalize_columns`` mode matches how the table was
        originally imported. A mode change requires a fresh import.

        Args:
            normalize_columns (bool): The requested normalization mode.

        Returns:
            bool: Whether the existing table can be reused as-is.
        """
        return self._imported_normalize_columns == normalize_columns

    def create_table(self, normalize_columns=False):
        """Create a DuckDB table from the CSV file.

        The import is skipped when the table already exists on this instance's
        connection with the same ``normalize_columns`` mode: the table name is
        deterministic per file path, so a single import serves every subsequent
        matching call. This keeps repeated reads - notably ``query_data`` - from
        paying a full file import each time (issue #104). A change in
        ``normalize_columns`` triggers a fresh import so column names stay
        correct.

        Args:
            normalize_columns (bool): Whether to normalize column names.

        Returns:
            duckdb.DuckDBPyRelation: A lazy ``SELECT *`` over the table. It runs
            when consumed (``.pl()``, ``.arrow()``, ``.fetchall()``), so callers
            that only need the table to exist pay no query. Not ``.execute()``d
            here: DuckDB 2.0 removed ``DuckDBPyRelation.execute()`` (#377).
        """
        if not self._table_is_current(normalize_columns):
            if self.lenient:
                _check_csv_ragged_and_warn(self.filepath, self.delimiter)
            if normalize_columns:
                self.update_and_normalize_column_names()
            else:
                self._import_into_connection()
            self._imported_normalize_columns = normalize_columns
        return self.connection.sql(self.select_from_duckdb_table())

    def sample_dataframe(self, limit, normalize_columns=False):
        """Return the first ``limit`` rows of the CSV as a Polars DataFrame.

        Streams the rows via :meth:`sample_csv_query` inside a confined DuckDB
        connection rather than importing the full file into a table, so memory
        and time stay bounded by the sample size and sibling files cannot be
        glob-expanded. Column normalization is applied to the small result
        frame, matching the headers a full import would produce.

        Args:
            limit (int): The maximum number of rows to return.
            normalize_columns (bool): Whether to normalize column names.

        Returns:
            polars.DataFrame: The sampled rows.
        """
        if self.lenient:
            _check_csv_ragged_and_warn(self.filepath, self.delimiter)
        with self._literal_import_session() as allowed:
            sample_sql = self.sample_csv_query(limit)
            confined = _confined_read_connection(allowed)
            try:
                dataframe = confined.sql(sample_sql).pl()
            finally:
                confined.close()
        if normalize_columns:
            dataframe = self._normalize_dataframe_columns(dataframe)
        return dataframe

    def _normalize_dataframe_columns(self, dataframe):
        """Applies column name normalization to a Polars DataFrame.
        Args:
            dataframe (polars.DataFrame): The DataFrame to normalize.
        Returns:
            polars.DataFrame: The normalized DataFrame.
        """
        column_normalizer = CSVColumnNameNormalizer(self.filepath)
        normalized_mapping = {
            col: column_normalizer.columns_to_normalized_mapping.get(col, col) for col in dataframe.columns
        }
        return dataframe.rename(normalized_mapping)

    def sql_query_to_dataframe(self, sql_query, normalize_columns=False):
        """
        Query to convert a SQL query to a Polars DataFrame.

        Args:
            sql_query (str): The SQL query to execute.
            normalize_columns (optional, bool): Whether to normalize column
            names.

        Returns:
            polars.DataFrame: The resulting DataFrame.
        """
        # Create (or reuse) the table with ORIGINAL column names so the user's
        # SQL can reference them. create_table caches per connection, so running
        # several queries against the same instance imports the file once
        # instead of re-importing on every call (issue #189); it also handles
        # the lenient ragged-row warning on actual import.
        self.create_table(normalize_columns=False)

        # Execute the user's query
        result_df = self.connection.sql(sql_query).pl()

        if normalize_columns:
            result_df = self._normalize_dataframe_columns(result_df)

        return result_df
