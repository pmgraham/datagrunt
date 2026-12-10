"""Factory for creating Parquet reader and writer engine instances."""

# standard library
from pathlib import Path

# local libraries
from datagrunt.core.file_io.fileproperties import validate_regular_file
from datagrunt.core.parquet_io.engines import (
    DEFAULT_MAX_UNCOMPRESSED_BYTES,
    ParquetReaderEngine,
    ParquetWriterEngine,
)


class ParquetEngineFactory:
    """Create the canonical Polars-backed Parquet engines."""

    def __init__(
        self,
        filepath,
        normalize_columns=False,
        *,
        max_uncompressed_bytes: int | None = DEFAULT_MAX_UNCOMPRESSED_BYTES,
        **read_options,
    ):
        """Initialize the factory.

        Args:
            filepath (str or Path): Path to the Parquet file.
            normalize_columns (bool): Instance-level normalization forwarded to
                the engines this factory creates.
            max_uncompressed_bytes (int or None): Maximum uncompressed/materialized
                budget in bytes (``None`` disables the check).
            **read_options: Polars ``read_parquet`` options forwarded to the
                engines this factory creates.

        Raises:
            FileNotFoundError: If the file does not exist.
            ValueError: If the path is not a regular file.
        """
        self.filepath = Path(filepath)
        self.normalize_columns = normalize_columns
        self.max_uncompressed_bytes = max_uncompressed_bytes
        self.read_options = read_options
        validate_regular_file(self.filepath, missing_message=f"Parquet file not found: {self.filepath}")

    def create_reader(self):
        """Return a new ``ParquetReaderEngine``."""
        return ParquetReaderEngine(
            self.filepath,
            normalize_columns=self.normalize_columns,
            max_uncompressed_bytes=self.max_uncompressed_bytes,
            **self.read_options,
        )

    def create_writer(self):
        """Return a new ``ParquetWriterEngine``."""
        return ParquetWriterEngine(
            self.filepath,
            normalize_columns=self.normalize_columns,
            max_uncompressed_bytes=self.max_uncompressed_bytes,
            **self.read_options,
        )
