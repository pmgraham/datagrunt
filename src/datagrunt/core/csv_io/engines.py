"""Module to create engines for data processing."""

# standard library
import json
from abc import ABC, abstractmethod
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Dict, List, Optional, Union

# third party libraries
import polars as pl
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from duckdb import DuckDBPyRelation

# local libraries
from datagrunt.core.csv_io._compute_python import _capped_lines
from datagrunt.core.csv_io.csvcomponents import (
    CSVColumnNameNormalizer,
    CSVColumns,
    _check_csv_ragged_and_warn,
    _count_leading_comments,
    _count_leading_physical_lines_before_header,
    _is_legacy_mac_newlines,
)
from datagrunt.core.csv_io.protocol import (
    DataFrameDerivedReaderMixin,
)
from datagrunt.core.csv_io.protocol import (
    arrow_to_polars as _arrow_to_polars,
)
from datagrunt.core.csv_io.protocol import (
    resolve_normalize_columns as _resolve_normalize_columns,
)
from datagrunt.core.csv_io.protocol import (
    resolve_sample_rows as _resolve_sample_rows,
)
from datagrunt.core.file_io._safe_write import (
    atomic_binary_writer,
    atomic_staged_path,
    atomic_text_writer,
    polars_write_atomic,
)
from datagrunt.core.file_io.fileproperties import validate_regular_file


def _has_midfile_comments(filepath):
    """Return True if a ``#`` comment line appears after the leading comment block.

    PyArrow's CSV reader has no comment support and only the leading block is
    skipped via ``skip_rows``. A comment line further down the file (which the
    polars and duckdb engines tolerate) would otherwise crash the parser, so we
    detect it here to route around the native PyArrow reader. errors="ignore"
    so a non-UTF-8 byte can't crash this lightweight probe (issue #76).
    """
    in_leading_block = True
    with open(filepath, "r", encoding="utf-8-sig", errors="ignore") as f:
        for line in _capped_lines(f):
            stripped = line.strip()
            is_comment_or_blank = stripped.startswith("#") or not stripped
            if in_leading_block:
                if is_comment_or_blank:
                    continue
                in_leading_block = False
            elif stripped.startswith("#"):
                return True
    return False


def _polars_read_csv(filepath, delimiter, truncate_ragged_lines, n_rows=None, **kwargs):
    """Read a CSV file with Polars using the parity-critical option set.

    All three Polars-backed read paths must agree on these parameters.
    ``skip_rows`` skips only the LEADING comment block. Using
    ``comment_prefix`` here would also drop any data row whose first field
    begins with ``#`` (e.g. a hex color like ``#FF0000``), silently losing
    rows (issue #73). ``glob`` is always pinned ``False`` so filenames with
    wildcard metacharacters never disclose sibling files.

    Args:
        filepath: Path to the CSV file.
        delimiter: Field separator character.
        truncate_ragged_lines: Whether to silently truncate rows with more
            fields than the header (lenient / ragged mode).
        n_rows: Maximum number of data rows to read, or ``None`` for all.
        **kwargs: Direct native Polars options overrides.

    Returns:
        A Polars DataFrame with all columns kept as their raw string values
        (``infer_schema=False``).
    """
    if kwargs.get("glob"):
        raise ValueError("glob expansion is disabled for single-file CSV reads.")
    options = {
        "separator": delimiter,
        "truncate_ragged_lines": truncate_ragged_lines,
        "infer_schema": False,
        "n_rows": n_rows,
        "skip_rows": _count_leading_comments(filepath),
    }
    options.update(kwargs)
    options["glob"] = False
    return pl.read_csv(filepath, **options)


def _polars_read_to_string_arrow(filepath, delimiter, truncate_ragged_lines, n_rows=None):
    """Read a CSV via Polars and return an all-string PyArrow table.

    Calls ``_polars_read_csv`` then converts to Arrow and casts every column
    to ``pa.string()``. Shared by the two PyArrow engine paths that fall back
    to Polars (ragged rows and mid-file ``#`` comments that crash PyArrow's
    native reader).

    Args:
        filepath: Path to the CSV file.
        delimiter: Field separator character.
        truncate_ragged_lines: Whether to silently truncate ragged rows.
        n_rows: Maximum number of data rows to read, or ``None`` for all.

    Returns:
        A PyArrow table with every column typed as ``pa.string()``.
    """
    df = _polars_read_csv(filepath, delimiter, truncate_ragged_lines, n_rows=n_rows)
    table = df.to_arrow()
    return table.cast(pa.schema([(name, pa.string()) for name in table.column_names]))


@dataclass
class CSVEngineProperties:
    """Base properties for CSV operations."""

    filepath: Path
    dataframe_sample_rows: int = 20
    csv_export_filename: str = "output.csv"
    excel_export_filename: str = "output.xlsx"
    json_export_filename: str = "output.json"
    json_newline_export_filename: str = "output.jsonl"
    parquet_export_filename: str = "output.parquet"
    valid_engines: tuple = ("duckdb", "polars", "pyarrow")
    value_error_message: str = (
        "Reader engine '{engine}' is not 'duckdb', 'polars', or 'pyarrow'. "
        "Pass either 'duckdb', 'polars', or 'pyarrow' as valid engine params."
    )
    missing_file_message: str = "File '{filepath}'. No such file or directory."


class _DuckDBBackedEngine(ABC):
    """Shared DuckDB-connection ownership for the CSV reader/writer engines.

    Holds the per-engine ``DuckDBQueries`` (and the derived table name) plus the
    idempotent ``close()`` both engine families need, so neither base duplicates
    connection setup/teardown.
    """

    def __init__(self, filepath, lenient=False, normalize_columns=False):
        from datagrunt.core.databases import DuckDBQueries

        self.filepath = Path(filepath)
        self.lenient = lenient
        self.normalize_columns = normalize_columns
        validate_regular_file(
            self.filepath,
            missing_message=CSVEngineProperties.missing_file_message.format(filepath=self.filepath),
        )
        self.queries = DuckDBQueries(self.filepath, lenient=self.lenient)
        self.db_table = self.queries.database_table_name

    def close(self):
        """Close the underlying DuckDB connection.

        Idempotent. Only the DuckDB engine ever opens a connection (the
        polars/pyarrow engines leave it lazily unopened), so for those engines
        this resets already-clean state. The engine stays usable afterward.
        """
        self.queries.close()


class CSVBaseReaderEngine(_DuckDBBackedEngine):
    """Abstract base class defining the interface for reader engines."""

    def __init__(self, filepath, lenient=False, normalize_columns=False):
        """Initialize the reader engine (adds the sniffed delimiter).

        Args:
            filepath (str or Path): Path to the file to read.
            lenient (bool): Whether to run in lenient mode.
            normalize_columns (bool): Whether to normalize column names for
            every operation on this engine. A per-call argument overrides it.
        """
        super().__init__(filepath, lenient=lenient, normalize_columns=normalize_columns)
        self.delimiter = self.queries.delimiter

    @abstractmethod
    def get_sample(self, normalize_columns: Optional[bool] = None, n_rows: Optional[int] = None) -> pl.DataFrame:
        """Return a sample of the data as a Polars DataFrame.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
            n_rows (int or None): Number of sample rows. ``None`` (default)
            uses ``CSVEngineProperties.dataframe_sample_rows`` (20).

        Returns:
            A Polars DataFrame containing the sample rows.
        """
        pass

    @abstractmethod
    def to_dataframe(self, normalize_columns: Optional[bool] = None) -> pl.DataFrame:
        """Convert data to a dataframe.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass

    @abstractmethod
    def to_arrow_table(self, normalize_columns: Optional[bool] = None) -> pa.Table:
        """
        Convert data to a PyArrow table.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass

    @abstractmethod
    def to_dicts(self, normalize_columns: Optional[bool] = None) -> List[Dict]:
        """
        Convert data to a list of dictionaries.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass

    @abstractmethod
    def query_data(
        self, sql_query: str, normalize_columns: Optional[bool] = None
    ) -> Union[DuckDBPyRelation, pl.DataFrame]:
        """
        Query the data using SQL.

        Args:
            sql_query (str): SQL query to execute.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass


class CSVBaseWriterEngine(_DuckDBBackedEngine):
    """Abstract base class defining the interface for writer engines."""

    @abstractmethod
    def write_csv(self, export_filename, normalize_columns=None):
        """Write data to CSV format.

        Args:
            export_filename (str): Path to the file to write.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass

    @abstractmethod
    def write_excel(self, export_filename, normalize_columns=None):
        """
        Write data to Excel format.

        Args:
            export_filename (str): Path to the file to write.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass

    @abstractmethod
    def write_json(self, export_filename, normalize_columns=None):
        """Write data to JSON format.

        Args:
            export_filename (str): Path to the file to write.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass

    @abstractmethod
    def write_json_newline_delimited(self, export_filename, normalize_columns=None):
        """
        Write data to JSON Lines format.

        Args:
            export_filename (str): Path to the file to write.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass

    @abstractmethod
    def write_parquet(self, export_filename, normalize_columns=None):
        """
        Write data to Parquet format.

        Args:
            export_filename (str): Path to the file to write.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        pass


class CSVReaderDuckDBEngine(CSVBaseReaderEngine):
    """
    Class to read CSV files and convert CSV files powered by DuckDB.
    """

    def get_sample(self, normalize_columns=None, n_rows=None):
        """
        Return a sample of the CSV as a Polars DataFrame.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
            n_rows (int or None): Number of sample rows. ``None`` (default)
            uses ``CSVEngineProperties.dataframe_sample_rows`` (20).

        Returns:
            A Polars DataFrame containing the sample rows.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        sample_rows = _resolve_sample_rows(n_rows, CSVEngineProperties.dataframe_sample_rows)
        # The engine is cached on the CSVReader, so the streaming-sample
        # connection is reused by later reads and released when the reader goes
        # out of scope (its connection is reference-counted), or earlier via the
        # optional close()/`with`. datagrunt manages this; callers never must.
        return self.queries.sample_dataframe(sample_rows, normalize_columns)

    def to_dataframe(self, normalize_columns=None, **kwargs):
        """
        Converts CSV to a Polars dataframe.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
            **kwargs: Ignored keyword arguments (for consistent interface).

        Returns:
            A Polars dataframe.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        # Keep the import alive on the cached engine so a follow-up read/query
        # reuses it; released when the reader goes out of scope (reference-counted),
        # or earlier via the optional close().
        return self.queries.create_table(normalize_columns).pl()

    def to_arrow_table(self, normalize_columns=None):
        """
        Converts CSV to a PyArrow table.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.

        Returns:
            A PyArrow table.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        # Keep the import alive on the cached engine for follow-up reads/queries;
        # released when the reader goes out of scope (reference-counted), or
        # earlier via the optional close().
        result = self.queries.create_table(normalize_columns).arrow()
        if isinstance(result, pa.Table):
            return result
        return result.read_all()

    def to_dicts(self, normalize_columns=None):
        """
        Converts CSV to a list of Python dictionaries.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.

        Returns:
            A list of dictionaries.
        """
        # to_dataframe materializes the frame and keeps the import alive for
        # reuse; this is a thin wrapper.
        return self.to_dataframe(normalize_columns).to_dicts()

    def _normalize_relation_columns(self, relation):
        """
        Applies column name normalization to a DuckDBPyRelation.
        Args:
            relation (duckdb.DuckDBPyRelation): The relation to normalize.
        Returns:
            duckdb.DuckDBPyRelation: The normalized relation.
        """
        current_columns = relation.columns
        column_normalizer = CSVColumnNameNormalizer(self.filepath)
        projections = []
        for col in current_columns:
            normalized_name = column_normalizer.columns_to_normalized_mapping.get(col, col)
            # Double-quote-escape both identifiers; a quote in a header-derived
            # column name would otherwise break the projection SQL.
            safe_col = col.replace('"', '""')
            safe_normalized = normalized_name.replace('"', '""')
            projections.append(f'"{safe_col}" AS "{safe_normalized}"')
        return relation.project(", ".join(projections))

    def query_data(self, sql_query, normalize_columns=None):
        """Queries a CSV file after importing into DuckDB.

        Args:
            sql_query (str): Query to run against DuckDB.
            normalize_columns (bool or None): ``None`` (default) inherits the
                instance-level setting: the table is created in the configured
                vocabulary, so the query is written and returned with the same
                column names. An explicit bool keeps the legacy behavior: the
                query runs against the original names and only the result
                columns are renamed.

        Returns:
            A DuckDB DuckDBPyRelation with the query results.

        Example if DuckDB Engine:
            dg = CSVReader('myfile.csv', normalize_columns=True)
            query = f"SELECT col_one, col_two FROM {dg.db_table}"
            dg.query_data(query)

        Note:
            The returned relation is lazy and bound to this reader's shared
            DuckDB table. Mixing inherit-mode and explicit ``normalize_columns``
            calls on the same reader re-imports that table with a different
            column vocabulary, so evaluate (e.g. ``.pl()``) any relation you
            need to keep before issuing a query in the other mode.
        """  # noqa: E501
        if normalize_columns is None:
            # Instance-level mode: the table itself carries the configured
            # column names, so query vocabulary and result vocabulary match.
            self.queries.create_table(normalize_columns=self.normalize_columns)
            # The relation is lazy and bound to this engine's connection; it
            # survives engine GC but not a later mode flip or close().
            return self.queries.connection.sql(sql_query)

        # Legacy per-call mode: the table keeps original column names so the
        # user's query can reference them; only the result is renamed.
        self.queries.create_table(normalize_columns=False)
        result_relation = self.queries.connection.sql(sql_query)
        if normalize_columns:
            result_relation = self._normalize_relation_columns(result_relation)
        return result_relation


class CSVReaderPolarsEngine(DataFrameDerivedReaderMixin, CSVBaseReaderEngine):
    """
    Class to read CSV files and convert CSV files powered by Polars.
    """

    def _create_dataframe(self, normalize_columns=False, sample=False, sample_rows=None, **kwargs):
        """Read the CSV into a Polars dataframe.

        Args:
            normalize_columns (bool): Whether to normalize column names.
            sample (bool): When True, read only the leading sample rows.
            sample_rows (int or None): Number of sample rows to read when
            ``sample`` is True. ``None`` uses
            ``CSVEngineProperties.dataframe_sample_rows`` (20).
            **kwargs: Overrides/options for Polars read_csv.

        Returns:
            A Polars dataframe.
        """
        if _is_legacy_mac_newlines(self.filepath):
            raise ValueError(
                "Polars engine does not support legacy Mac OS carriage return (\\r) newlines. "
                "Please use engine='duckdb' or convert the file to Unix/Windows newlines."
            )
        if self.lenient:
            _check_csv_ragged_and_warn(self.filepath, self.delimiter)

        n_rows = kwargs.pop("n_rows", None)
        if sample:
            n_rows = sample_rows if sample_rows is not None else CSVEngineProperties.dataframe_sample_rows

        df = _polars_read_csv(
            self.filepath,
            self.delimiter,
            self.lenient,
            n_rows=n_rows,
            **kwargs,
        )
        if normalize_columns:
            df = df.rename(CSVColumnNameNormalizer(self.filepath, columns=df.columns).columns_to_normalized_mapping)
        return df

    def get_sample(self, normalize_columns=None, n_rows=None):
        """
        Return a sample of the CSV file.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
            n_rows (int or None): Number of sample rows. ``None`` (default)
            uses ``CSVEngineProperties.dataframe_sample_rows`` (20).

        Returns:
            A Polars dataframe.
        """
        resolved = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        sample_rows = _resolve_sample_rows(n_rows, CSVEngineProperties.dataframe_sample_rows)
        return self._create_dataframe(resolved, sample=True, sample_rows=sample_rows)

    def to_dataframe(self, normalize_columns=None, **kwargs):
        """
        Converts CSV to a Polars dataframe.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
            **kwargs: Keyword arguments passed to the Polars read_csv.

        Returns:
            A Polars dataframe.
        """
        return self._create_dataframe(_resolve_normalize_columns(self.normalize_columns, normalize_columns), **kwargs)

    def query_data(self, sql_query, normalize_columns=None):
        """
        Queries a CSV file after importing into DuckDB.

        Args:
            sql_query (str): Query to run against DuckDB.
            normalize_columns (bool or None): ``None`` (default) inherits the
                instance-level setting: the table is created in the configured
                vocabulary, so the query is written and returned with the same
                column names. An explicit bool keeps the legacy behavior: the
                query runs against the original names and only the result
                columns are renamed.

        Returns:
            A Polars DataFrame with the query results.
        """
        # The result is a fully-materialized polars DataFrame, so the
        # connection can be disposed deterministically (unlike the duckdb
        # engine, whose query_data returns a live relation).
        try:
            if normalize_columns is None:
                self.queries.create_table(normalize_columns=self.normalize_columns)
                return self.queries.connection.sql(sql_query).pl()
            return self.queries.sql_query_to_dataframe(sql_query, normalize_columns)
        finally:
            self.queries.close()


class CSVWriterDuckDBEngine(CSVBaseWriterEngine):
    """
    Class to convert CSV files to various other supported file types powered
    by DuckDB.
    """

    def write_csv(self, export_filename=None, normalize_columns=None):
        """
        Query to export a DuckDB table to a CSV file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.csv_export_filename, export_filename)
        # COPY executes eagerly on .sql(); the import stays on the cached engine
        # so multi-format export reuses it (released on GC, not per call).
        with atomic_staged_path(filename) as staged:
            self.queries.create_table(normalize_columns)
            self.queries.connection.sql(self.queries.export_csv_query(str(staged)))

    def write_excel(self, export_filename=None, normalize_columns=None):
        """
        Export a DuckDB table to an Excel (.xlsx) file via Polars/XlsxWriter.

        Avoids downloading DuckDB's remote ``spatial`` extension over the
        network while preserving DuckDB CSV parsing semantics.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.excel_export_filename, export_filename)
        df = self.queries.create_table(normalize_columns).pl()
        polars_write_atomic(df, "write_excel", filename)

    def write_json(self, export_filename=None, normalize_columns=None):
        """
        Query to export a DuckDB table to a JSON file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.json_export_filename, export_filename)
        with atomic_staged_path(filename) as staged:
            self.queries.create_table(normalize_columns)
            self.queries.connection.sql(self.queries.export_json_query(str(staged)))

    def write_json_newline_delimited(self, export_filename=None, normalize_columns=None):
        """
        Query to export a DuckDB table to a JSON newline delimited file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.json_newline_export_filename, export_filename)
        with atomic_staged_path(filename) as staged:
            self.queries.create_table(normalize_columns)
            self.queries.connection.sql(self.queries.export_json_newline_delimited_query(str(staged)))

    def write_parquet(self, export_filename=None, normalize_columns=None):
        """
        Query to export a DuckDB table to a Parquet file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.parquet_export_filename, export_filename)
        with atomic_staged_path(filename) as staged:
            self.queries.create_table(normalize_columns)
            self.queries.connection.sql(self.queries.export_parquet_query(str(staged)))


class CSVWriterPolarsEngine(CSVBaseWriterEngine):
    """Class to write CSVs to other file formats powered by Polars."""

    def __init__(self, filepath, lenient=False, normalize_columns=False):
        super().__init__(filepath, lenient=lenient, normalize_columns=normalize_columns)
        # Cache the parsed frame per resolved normalize_columns value so that
        # exporting one instance to several formats parses the source once.
        self._frame_cache = {}

    def _dataframe(self, normalize_columns):
        """Return the parsed Polars frame, reading the source once per mode.

        Writes never mutate the frame, so the same frame is safely shared
        across export formats. Keyed on the resolved ``normalize_columns`` bool
        so raw and normalized exports stay independent.
        """
        if normalize_columns not in self._frame_cache:
            self._frame_cache[normalize_columns] = CSVReaderPolarsEngine(
                self.filepath, lenient=self.lenient
            ).to_dataframe(normalize_columns)
        return self._frame_cache[normalize_columns]

    def write_csv(self, export_filename=None, normalize_columns=None):
        """
        Export a Polars dataframe to a CSV file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.csv_export_filename, export_filename)
        df = self._dataframe(normalize_columns)
        polars_write_atomic(df, "write_csv", filename)

    def write_excel(self, export_filename=None, normalize_columns=None):
        """
        Export a Polars dataframe to an Excel file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.excel_export_filename, export_filename)
        df = self._dataframe(normalize_columns)
        polars_write_atomic(df, "write_excel", filename)

    def write_json(self, export_filename=None, normalize_columns=None):
        """
        Export a Polars dataframe to a JSON file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.json_export_filename, export_filename)
        df = self._dataframe(normalize_columns)
        polars_write_atomic(df, "write_json", filename)

    def write_json_newline_delimited(self, export_filename=None, normalize_columns=None):
        """
        Export a Polars dataframe to a JSON newline delimited file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.json_newline_export_filename, export_filename)
        df = self._dataframe(normalize_columns)
        polars_write_atomic(df, "write_ndjson", filename)

    def write_parquet(self, export_filename=None, normalize_columns=None):
        """
        Export a Polars dataframe to a Parquet file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.parquet_export_filename, export_filename)
        df = self._dataframe(normalize_columns)
        polars_write_atomic(df, "write_parquet", filename)


class _PyArrowEngineMixin:
    """Helpers shared by the PyArrow reader and writer engines."""

    # Declared, not assigned: always mixed into a _DuckDBBackedEngine
    # subclass, which sets this instance attribute in its own __init__.
    filepath: Path

    @cached_property
    def _midfile_comments(self):
        """Whether the file has a mid-file ``#`` comment, scanned once per instance.

        The scan is O(file) to prove absence, so caching avoids repeating it on
        every conversion/export performed on the same engine instance.
        """
        return _has_midfile_comments(self.filepath)

    def _normalize_arrow_columns(self, table, columns):
        """Return ``table`` with its columns renamed to their normalized form.

        ``columns`` are the original headers used to build the mapping; the
        rename is applied to the table's current column names.
        """
        normalizer = CSVColumnNameNormalizer(self.filepath, columns=columns)
        new_names = [normalizer.columns_to_normalized_mapping.get(name, name) for name in table.column_names]
        return table.rename_columns(new_names)


class CSVReaderPyArrowEngine(_PyArrowEngineMixin, CSVBaseReaderEngine):
    """
    Class to read CSV files and convert CSV files powered by PyArrow.
    """

    def _polars_fallback_table(self, columns, normalize_columns, truncate_ragged_lines, n_rows=None):
        """Parse the CSV with Polars and convert it to an Arrow table.

        Used whenever the native PyArrow reader cannot handle the input: lenient
        (ragged) mode and files with mid-file ``#`` comment lines (which crash
        PyArrow's parser). Skips only the LEADING comment block — using
        ``comment_prefix`` would also drop any data row whose first field
        begins with ``#`` (e.g. a hex color), silently losing rows (issue #73)
        — so the result matches the polars reference engine row-for-row.

        Args:
            columns (list): Original column names, used for normalization lookup.
            normalize_columns (bool): Whether to normalize column names.
            truncate_ragged_lines (bool): Whether to truncate ragged rows.
            n_rows (int, optional): Limit the number of rows read (for samples).

        Returns:
            A PyArrow table with all columns cast to string.
        """
        table = _polars_read_to_string_arrow(self.filepath, self.delimiter, truncate_ragged_lines, n_rows=n_rows)
        if normalize_columns:
            table = self._normalize_arrow_columns(table, columns)
        return table

    def _create_table(self, normalize_columns=False, sample=False, sample_rows=None):
        """Create a PyArrow table from the CSV file (all columns cast to string).

        Args:
            normalize_columns (bool): Whether to normalize column names.
            sample (bool): When True, read only the leading sample rows.
            sample_rows (int or None): Number of sample rows to read when
            ``sample`` is True. ``None`` uses
            ``CSVEngineProperties.dataframe_sample_rows`` (20).

        Returns:
            A PyArrow table.
        """
        columns = CSVColumns(self.filepath, delimiter=self.delimiter).columns
        string_schema = pa.schema([(name, pa.string()) for name in columns])

        if _is_legacy_mac_newlines(self.filepath):
            raise ValueError(
                "PyArrow engine does not support legacy Mac OS carriage return (\\r) newlines. "
                "Please use engine='duckdb' or convert the file to Unix/Windows newlines."
            )
        sample_rows = sample_rows if sample_rows is not None else CSVEngineProperties.dataframe_sample_rows
        fallback_rows = sample_rows if sample else None
        if self.lenient:
            _check_csv_ragged_and_warn(self.filepath, self.delimiter)
            # Fallback to Polars to parse the ragged CSV, then convert to Arrow.
            return self._polars_fallback_table(
                columns, normalize_columns, truncate_ragged_lines=True, n_rows=fallback_rows
            )
        if self._midfile_comments:
            # PyArrow's native reader crashes on comment lines past the leading
            # block; defer to Polars so the rows match the polars reference
            # engine (issue #90).
            return self._polars_fallback_table(
                columns, normalize_columns, truncate_ragged_lines=False, n_rows=fallback_rows
            )
        skip_count = _count_leading_physical_lines_before_header(self.filepath)
        read_options = pacsv.ReadOptions(column_names=columns, skip_rows=skip_count)
        parse_options = pacsv.ParseOptions(delimiter=self.delimiter)
        convert_options = pacsv.ConvertOptions(column_types=string_schema)
        if sample:
            table = self._read_sample_table(read_options, parse_options, convert_options, string_schema, sample_rows)
        else:
            table = pacsv.read_csv(
                self.filepath,
                read_options=read_options,
                parse_options=parse_options,
                convert_options=convert_options,
            )
        if normalize_columns:
            table = self._normalize_arrow_columns(table, columns)
        return table

    def _read_sample_table(self, read_options, parse_options, convert_options, string_schema, sample_rows):
        """Stream batches until ``sample_rows`` rows are collected, then slice the head.

        Avoids materializing the whole file just to take a small sample.
        """
        reader = pacsv.open_csv(
            self.filepath,
            read_options=read_options,
            parse_options=parse_options,
            convert_options=convert_options,
        )
        batches = []
        collected = 0
        try:
            while collected < sample_rows:
                batch = reader.read_next_batch()
                if batch.num_rows == 0:
                    continue
                batches.append(batch)
                collected += batch.num_rows
        except StopIteration:
            # Fewer rows than the sample size; return whatever was read.
            pass
        finally:
            reader.close()
        return pa.Table.from_batches(batches, schema=string_schema).slice(0, sample_rows)

    def get_sample(self, normalize_columns=None, n_rows=None):
        """
        Return a sample of the CSV file.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
            n_rows (int or None): Number of sample rows. ``None`` (default)
            uses ``CSVEngineProperties.dataframe_sample_rows`` (20).

        Returns:
            A Polars DataFrame containing the sample rows.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        sample_rows = _resolve_sample_rows(n_rows, CSVEngineProperties.dataframe_sample_rows)
        return _arrow_to_polars(self._create_table(normalize_columns, sample=True, sample_rows=sample_rows))

    def to_dataframe(self, normalize_columns=None, **kwargs) -> pl.DataFrame:
        """
        Converts CSV to a Polars dataframe.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
            **kwargs: Ignored keyword arguments (for consistent interface).

        Returns:
            A Polars dataframe.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        return _arrow_to_polars(self._create_table(normalize_columns))

    def to_arrow_table(self, normalize_columns=None):
        """
        Converts CSV to a PyArrow table.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.

        Returns:
            A PyArrow table.
        """
        return self._create_table(_resolve_normalize_columns(self.normalize_columns, normalize_columns))

    def to_dicts(self, normalize_columns=None):
        """
        Converts CSV to a list of Python dictionaries.

        Args:
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.

        Returns:
            A list of dictionaries.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        return _arrow_to_polars(self._create_table(normalize_columns)).to_dicts()

    def query_data(self, sql_query, normalize_columns=None):
        """
        Queries a CSV file after importing into DuckDB.

        Args:
            sql_query (str): Query to run against DuckDB.
            normalize_columns (bool or None): ``None`` (default) inherits the
                instance-level setting: the table is created in the configured
                vocabulary, so the query is written and returned with the same
                column names. An explicit bool keeps the legacy behavior: the
                query runs against the original names and only the result
                columns are renamed.

        Returns:
            A Polars DataFrame with the query results.
        """
        # The result is a fully-materialized polars DataFrame, so the
        # connection can be disposed deterministically (unlike the duckdb
        # engine, whose query_data returns a live relation).
        try:
            if normalize_columns is None:
                self.queries.create_table(normalize_columns=self.normalize_columns)
                return self.queries.connection.sql(sql_query).pl()
            return self.queries.sql_query_to_dataframe(sql_query, normalize_columns)
        finally:
            self.queries.close()


class CSVWriterPyArrowEngine(_PyArrowEngineMixin, CSVBaseWriterEngine):
    """Class to write CSVs to other file formats powered by PyArrow."""

    def __init__(self, filepath, lenient=False, normalize_columns=False):
        super().__init__(filepath, lenient=lenient, normalize_columns=normalize_columns)
        # Cache the parsed table per resolved normalize_columns value so that
        # exporting one instance to several formats parses the source once.
        # PyArrow tables are immutable and writes never mutate them, so the same
        # table is safely shared across export formats (mirrors the Polars
        # writer's _frame_cache).
        self._table_cache = {}

    def _table(self, normalize_columns):
        """Return the parsed PyArrow table, reading the source once per mode."""
        if normalize_columns not in self._table_cache:
            self._table_cache[normalize_columns] = self._create_table(normalize_columns)
        return self._table_cache[normalize_columns]

    def _create_table(self, normalize_columns=False):
        """Create a PyArrow table for writing operations (all columns as string)."""
        columns = CSVColumns(self.filepath, delimiter=self.queries.delimiter).columns
        string_schema = pa.schema([(name, pa.string()) for name in columns])

        if _is_legacy_mac_newlines(self.filepath):
            raise ValueError(
                "PyArrow engine does not support legacy Mac OS carriage return (\\r) newlines. "
                "Please use engine='duckdb' or convert the file to Unix/Windows newlines."
            )
        if self.lenient or self._midfile_comments:
            if self.lenient:
                _check_csv_ragged_and_warn(self.filepath, self.queries.delimiter)
            # Fallback to Polars: it parses ragged rows and skips mid-file ``#``
            # comment lines that the native PyArrow reader chokes on (issue #90).
            table = _polars_read_to_string_arrow(self.filepath, self.queries.delimiter, self.lenient)
        else:
            skip_count = _count_leading_physical_lines_before_header(self.filepath)
            table = pacsv.read_csv(
                self.filepath,
                read_options=pacsv.ReadOptions(column_names=columns, skip_rows=skip_count),
                parse_options=pacsv.ParseOptions(delimiter=self.queries.delimiter),
                convert_options=pacsv.ConvertOptions(column_types=string_schema),
            )
        if normalize_columns:
            table = self._normalize_arrow_columns(table, columns)
        return table

    def write_csv(self, export_filename=None, normalize_columns=None):
        """
        Export a PyArrow table to a CSV file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.csv_export_filename, export_filename)
        table = self._table(normalize_columns)
        with atomic_binary_writer(filename) as fh:
            pacsv.write_csv(table, fh)

    def write_excel(self, export_filename=None, normalize_columns=None):
        """
        Export a PyArrow table to an Excel file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.excel_export_filename, export_filename)
        table = self._table(normalize_columns)
        polars_write_atomic(_arrow_to_polars(table), "write_excel", filename)

    def write_json(self, export_filename=None, normalize_columns=None):
        """
        Export a PyArrow table to a JSON file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.json_export_filename, export_filename)
        table = self._table(normalize_columns)
        # to_pylist does the Arrow->Python conversion in C, producing the same
        # list-of-dicts the per-row loop built, without the Python-level scan.
        with atomic_text_writer(filename, encoding="utf-8") as f:
            json.dump(table.to_pylist(), f, indent=4)

    def write_json_newline_delimited(self, export_filename=None, normalize_columns=None):
        """
        Export a PyArrow table to a JSON newline delimited file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.json_newline_export_filename, export_filename)
        table = self._table(normalize_columns)
        # Convert per record batch (C-level) instead of cell-by-cell in Python,
        # while still streaming one line at a time to keep memory bounded.
        with atomic_text_writer(filename, encoding="utf-8") as f:
            for batch in table.to_batches():
                for record in batch.to_pylist():
                    f.write(json.dumps(record) + "\n")

    def write_parquet(self, export_filename=None, normalize_columns=None):
        """
        Export a PyArrow table to a Parquet file.

        Args:
            export_filename (optional, str): The name of the output file.
            normalize_columns (bool or None): Whether to normalize column
            names. ``None`` (default) inherits the instance-level setting.
        """
        normalize_columns = _resolve_normalize_columns(self.normalize_columns, normalize_columns)
        filename = self.queries.set_export_filename(CSVEngineProperties.parquet_export_filename, export_filename)
        table = self._table(normalize_columns)
        with atomic_binary_writer(filename) as fh:
            pq.write_table(table, fh)
