"""Factory for creating Excel reader and writer engine instances."""

# standard library
from pathlib import Path

# local libraries
from datagrunt.core.excel_io.engines import (
    DEFAULT_MAX_UNCOMPRESSED_BYTES,
    ExcelReaderEngine,
    ExcelWriterEngine,
)
from datagrunt.core.file_io.fileproperties import validate_regular_file


class ExcelEngineFactory:
    """Create the canonical Polars/calamine-backed Excel engines."""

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
            filepath (str or Path): Path to the Excel file.
            normalize_columns (bool): Instance-level normalization forwarded to
                the engines this factory creates.
            max_uncompressed_bytes (int or None): Maximum uncompressed archive
                budget in bytes (``None`` disables the check).
            **read_options: Polars ``read_excel`` options forwarded to the
                engines this factory creates.

        Raises:
            FileNotFoundError: If the file does not exist.
            ValueError: If the path is not a regular file.
        """
        self.filepath = Path(filepath)
        self.normalize_columns = normalize_columns
        self.max_uncompressed_bytes = max_uncompressed_bytes
        self.read_options = read_options
        validate_regular_file(self.filepath, missing_message=f"Excel file not found: {self.filepath}")

    def create_reader(self):
        """Return a new ``ExcelReaderEngine``."""
        return ExcelReaderEngine(
            self.filepath,
            normalize_columns=self.normalize_columns,
            max_uncompressed_bytes=self.max_uncompressed_bytes,
            **self.read_options,
        )

    def create_writer(self):
        """Return a new ``ExcelWriterEngine``."""
        return ExcelWriterEngine(
            self.filepath,
            normalize_columns=self.normalize_columns,
            max_uncompressed_bytes=self.max_uncompressed_bytes,
            **self.read_options,
        )
