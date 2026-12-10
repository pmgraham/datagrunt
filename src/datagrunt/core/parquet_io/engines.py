"""Polars-backed engines for the Parquet subsystem."""

# standard library
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Any, ClassVar, Optional

# third party libraries
import polars as pl

# local libraries
from datagrunt.core.databases.databases import private_in_memory_connection
from datagrunt.core.file_io._safe_write import polars_write_atomic, validate_export_filename
from datagrunt.core.parquet_io.parquetcomponents import (
    ParquetComponents,
    normalize_parquet_columns,
    parquet_table_name,
)

DEFAULT_MAX_UNCOMPRESSED_BYTES = 512 * 1024 * 1024  # 512 MiB


def _validate_budget(max_uncompressed_bytes: int | None) -> int | None:
    if max_uncompressed_bytes is None:
        return None
    if (
        isinstance(max_uncompressed_bytes, bool)
        or not isinstance(max_uncompressed_bytes, int)
        or max_uncompressed_bytes < 1
    ):
        raise ValueError(f"max_uncompressed_bytes must be a positive integer or None, got {max_uncompressed_bytes!r}.")
    return max_uncompressed_bytes


def check_parquet_uncompressed_budget(
    filepath: Path,
    max_uncompressed_bytes: int | None,
    *,
    n_rows: int | None = None,
) -> None:
    """Guard Parquet reads against RLE/dictionary decompression and materialization bombs."""
    if max_uncompressed_bytes is None:
        return
    if filepath.stat().st_size == 0:
        return
    import pyarrow.parquet as pq

    try:
        pf = pq.ParquetFile(filepath)
    except Exception:  # noqa: BLE001 - let Polars surface corrupt parquet errors cleanly
        return

    num_cols = max(1, len(pf.schema_arrow))
    if n_rows is not None and not isinstance(n_rows, bool) and isinstance(n_rows, int) and n_rows >= 0:
        effective_rows = min(pf.metadata.num_rows, n_rows)
        needed_uncompressed = 0
        covered_rows = 0
        for idx in range(pf.num_row_groups):
            rg = pf.metadata.row_group(idx)
            needed_uncompressed += rg.total_byte_size
            covered_rows += rg.num_rows
            if covered_rows >= effective_rows:
                break
        estimated_materialized = effective_rows * num_cols * 8
    else:
        needed_uncompressed = sum(pf.metadata.row_group(i).total_byte_size for i in range(pf.num_row_groups))
        estimated_materialized = pf.metadata.num_rows * num_cols * 8

    worst = max(needed_uncompressed, estimated_materialized)
    if worst > max_uncompressed_bytes:
        raise ValueError(
            f"Uncompressed/materialized Parquet size ({worst} bytes) "
            f"exceeds max_uncompressed_bytes budget ({max_uncompressed_bytes} bytes)."
        )


@dataclass
class ParquetEngineProperties:
    """Default output filenames and tuning constants for Parquet engines."""

    filepath: Path
    dataframe_sample_rows: ClassVar[int] = 20
    csv_export_filename: str = "output.csv"
    excel_export_filename: str = "output.xlsx"
    json_export_filename: str = "output.json"
    json_newline_export_filename: str = "output.jsonl"
    parquet_export_filename: str = "output.parquet"


def _resolve_normalize(instance_value, per_call_value):
    """Return the per-call override when given, else the instance default."""
    return instance_value if per_call_value is None else per_call_value


def resolve_sample_rows(n_rows: Optional[int], default: int) -> int:
    """Resolve a per-call sample size against the engine default.

    ``None`` inherits ``default``. Anything else must be a positive int;
    bools are rejected because they are ints in Python but never a row count.
    """
    if n_rows is None:
        return default
    if isinstance(n_rows, bool) or not isinstance(n_rows, int) or n_rows < 1:
        raise ValueError(f"n_rows must be a positive integer, got {n_rows!r}.")
    return n_rows


def _freeze(value):
    """Recursively convert dicts/lists into a hashable key for caching."""
    if isinstance(value, dict):
        return tuple(sorted((k, _freeze(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(v) for v in value)
    return value


def set_parquet_export_filename(default_filename, export_filename=None):
    """Return validated ``export_filename`` if provided, else the default.

    Raises:
        ValueError: If ``export_filename`` is blank, contains NUL bytes, uses
            a URI scheme, or does not name a file.
    """
    return validate_export_filename(default_filename, export_filename, param_name="out_filename")


# Keys that select the source or glob behavior — controlled by the engine, never the caller.
_RESERVED_READ_OPTIONS = ("source", "glob")


class ParquetReaderEngine:
    """Read a Parquet file into a Polars frame and convert/query it.

    Parses each (normalize, read_options) combination at most once and caches
    the frame. Holds a DuckDB connection only when ``query_data`` is used; it is
    opened lazily and released by ``close()``.

    ``**read_options`` are forwarded verbatim to ``pl.read_parquet`` (``columns``,
    ``n_rows``, ``row_index_name``, etc.). Constructor options are defaults;
    per-call options merge over them.
    """

    def __init__(
        self,
        filepath,
        normalize_columns=False,
        *,
        max_uncompressed_bytes: int | None = DEFAULT_MAX_UNCOMPRESSED_BYTES,
        **read_options,
    ):
        self.filepath = Path(filepath)
        self.normalize_columns = normalize_columns
        self.max_uncompressed_bytes = _validate_budget(max_uncompressed_bytes)
        self._read_options = read_options
        self._components = ParquetComponents(self.filepath)
        self._frame_cache: dict[Any, pl.DataFrame] = {}
        self._connection: Any = None

    @cached_property
    def db_table(self):
        """Stable table name used by ``query_data`` registration."""
        return parquet_table_name(self.filepath)

    def _merge_read_options(self, call_options):
        """Merge constructor + per-call options; reject reserved keys."""
        merged = {**self._read_options, **call_options}
        reserved = [k for k in _RESERVED_READ_OPTIONS if k in merged]
        if reserved:
            raise ValueError(
                f"The source path and glob behavior are controlled by the engine; "
                f"do not pass {reserved} as read options."
            )
        return merged

    def _read_frame(self, normalize_columns, read_options):
        """Return the cached frame for (normalize, read_options)."""
        resolved_normalize = _resolve_normalize(self.normalize_columns, normalize_columns)
        merged_options = self._merge_read_options(read_options)
        key = (resolved_normalize, _freeze(merged_options))
        if key not in self._frame_cache:
            check_parquet_uncompressed_budget(
                self.filepath,
                self.max_uncompressed_bytes,
                n_rows=merged_options.get("n_rows"),
            )
            df = pl.read_parquet(self.filepath, glob=False, **merged_options)
            if resolved_normalize:
                mapping = dict(zip(df.columns, normalize_parquet_columns(df.columns)))
                df = df.rename(mapping)
            self._frame_cache[key] = df
        return self._frame_cache[key]

    def get_sample(self, normalize_columns=None, n_rows=None, **read_options):
        """Return the leading sample rows as a Polars frame.

        Pushes ``n_rows`` down into ``pl.read_parquet`` when the full frame is
        not already cached, avoiding full materialization for small samples.
        """
        sample_rows = resolve_sample_rows(n_rows, ParquetEngineProperties.dataframe_sample_rows)
        resolved_normalize = _resolve_normalize(self.normalize_columns, normalize_columns)
        merged_options = self._merge_read_options(read_options)
        full_key = (resolved_normalize, _freeze(merged_options))
        if full_key in self._frame_cache:
            return self._frame_cache[full_key].head(sample_rows)

        existing_n = merged_options.get("n_rows")
        effective_n = sample_rows if existing_n is None else min(sample_rows, existing_n)
        sample_call_options = {**read_options, "n_rows": effective_n}
        return self._read_frame(normalize_columns, sample_call_options).head(sample_rows)

    def to_dataframe(self, normalize_columns=None, **read_options):
        """Return the file as a Polars DataFrame."""
        return self._read_frame(normalize_columns, read_options)

    def to_arrow_table(self, normalize_columns=None, **read_options):
        """Return the file as a PyArrow Table."""
        return self._read_frame(normalize_columns, read_options).to_arrow()

    def to_dicts(self, normalize_columns=None, **read_options):
        """Return the file as a list of row dicts."""
        return self._read_frame(normalize_columns, read_options).to_dicts()

    def query_data(self, sql_query, normalize_columns=None, **read_options):
        """Register the frame under ``db_table`` and run SQL.

        Security:
            ``sql_query`` runs verbatim against the in-memory session — a
            SQL-injection vector if built from untrusted input. Validate /
            parameterize at the application layer.

        Returns:
            A live ``DuckDBPyRelation``. Re-registering replaces the prior
            table, so the table name stays stable across calls.
        """
        df = self._read_frame(normalize_columns, read_options)
        if self._connection is None:
            self._connection = private_in_memory_connection(disable_external_access=True, lock_configuration=True)
        self._connection.register(self.db_table, df.to_arrow())
        return self._connection.sql(sql_query)

    def close(self):
        """Release the DuckDB connection if one was opened. Idempotent."""
        if self._connection is not None:
            self._connection.close()
            self._connection = None


class ParquetWriterEngine:
    """Export a Parquet file to CSV/JSON/JSONL/Parquet/Excel via Polars."""

    # Map format key -> (default filename attr, Polars writer method name).
    _SINGLE_TABLE_WRITERS = {
        "csv": ("csv_export_filename", "write_csv"),
        "json": ("json_export_filename", "write_json"),
        "jsonl": ("json_newline_export_filename", "write_ndjson"),
        "parquet": ("parquet_export_filename", "write_parquet"),
        "excel": ("excel_export_filename", "write_excel"),
    }

    def __init__(
        self,
        filepath,
        normalize_columns=False,
        *,
        max_uncompressed_bytes: int | None = DEFAULT_MAX_UNCOMPRESSED_BYTES,
        **read_options,
    ):
        self.filepath = Path(filepath)
        self.normalize_columns = normalize_columns
        self._reader = ParquetReaderEngine(
            self.filepath,
            normalize_columns=normalize_columns,
            max_uncompressed_bytes=max_uncompressed_bytes,
            **read_options,
        )

    def close(self):
        """Release any resources held by the backing reader engine."""
        self._reader.close()

    def _write(self, fmt, out_filename, normalize_columns, write_options):
        """Shared dispatch for all public write_* methods."""
        default_attr, writer_method = self._SINGLE_TABLE_WRITERS[fmt]
        default_filename = getattr(ParquetEngineProperties, default_attr)
        filename = set_parquet_export_filename(default_filename, out_filename)
        df = self._reader.to_dataframe(normalize_columns)
        polars_write_atomic(df, writer_method, filename, **write_options)

    def write_csv(self, out_filename=None, normalize_columns=None, **write_options):
        """Export to CSV."""
        self._write("csv", out_filename, normalize_columns, write_options)

    def write_json(self, out_filename=None, normalize_columns=None, **write_options):
        """Export to JSON."""
        self._write("json", out_filename, normalize_columns, write_options)

    def write_json_newline_delimited(self, out_filename=None, normalize_columns=None, **write_options):
        """Export to newline-delimited JSON."""
        self._write("jsonl", out_filename, normalize_columns, write_options)

    def write_parquet(self, out_filename=None, normalize_columns=None, **write_options):
        """Export to Parquet (re-encode; ``compression=`` etc. pass through)."""
        self._write("parquet", out_filename, normalize_columns, write_options)

    def write_excel(self, out_filename=None, normalize_columns=None, **write_options):
        """Export to .xlsx."""
        self._write("excel", out_filename, normalize_columns, write_options)
