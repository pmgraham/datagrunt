"""Initializes the csv_io module of the datagrunt package.

Re-exports are resolved lazily (PEP 562) so importing lightweight Rust-backed
CSV metadata helpers (``CSVComponents``, ``CSVDelimiter``, etc.) does not
eagerly pull in ``polars``, ``pyarrow``, or ``duckdb`` from ``engines.py``.
"""

from importlib import import_module as _import_module
from types import MappingProxyType as _MappingProxyType
from typing import TYPE_CHECKING

__all__ = [
    "CSVDelimiter",
    "CSVDialect",
    "CSVColumns",
    "CSVColumnNameNormalizer",
    "CSVComponents",
    "CSVRows",
    "CSVStringSample",
    "CSVEngineProperties",
    "CSVReaderDuckDBEngine",
    "CSVReaderPolarsEngine",
    "CSVReaderPyArrowEngine",
    "CSVWriterDuckDBEngine",
    "CSVWriterPolarsEngine",
    "CSVWriterPyArrowEngine",
    "CSVEngineFactory",
    "CSVReaderEngineProtocol",
    "CSVWriterEngineProtocol",
    "_count_leading_comments",
    "_count_leading_physical_lines_before_header",
    "_check_csv_ragged_and_warn",
]

_CSV_IO_NAMES = _MappingProxyType(
    {
        "CSVColumnNameNormalizer": "datagrunt.core.csv_io.csvcomponents",
        "CSVColumns": "datagrunt.core.csv_io.csvcomponents",
        "CSVComponents": "datagrunt.core.csv_io.csvcomponents",
        "CSVDelimiter": "datagrunt.core.csv_io.csvcomponents",
        "CSVDialect": "datagrunt.core.csv_io.csvcomponents",
        "CSVRows": "datagrunt.core.csv_io.csvcomponents",
        "CSVStringSample": "datagrunt.core.csv_io.csvcomponents",
        "_check_csv_ragged_and_warn": "datagrunt.core.csv_io.csvcomponents",
        "_count_leading_comments": "datagrunt.core.csv_io.csvcomponents",
        "_count_leading_physical_lines_before_header": "datagrunt.core.csv_io.csvcomponents",
        "CSVEngineProperties": "datagrunt.core.csv_io.engines",
        "CSVReaderDuckDBEngine": "datagrunt.core.csv_io.engines",
        "CSVReaderPolarsEngine": "datagrunt.core.csv_io.engines",
        "CSVReaderPyArrowEngine": "datagrunt.core.csv_io.engines",
        "CSVWriterDuckDBEngine": "datagrunt.core.csv_io.engines",
        "CSVWriterPolarsEngine": "datagrunt.core.csv_io.engines",
        "CSVWriterPyArrowEngine": "datagrunt.core.csv_io.engines",
        "CSVEngineFactory": "datagrunt.core.csv_io.factories",
        "CSVReaderEngineProtocol": "datagrunt.core.csv_io.protocol",
        "CSVWriterEngineProtocol": "datagrunt.core.csv_io.protocol",
    }
)

if TYPE_CHECKING:
    from datagrunt.core.csv_io.csvcomponents import (
        CSVColumnNameNormalizer,
        CSVColumns,
        CSVComponents,
        CSVDelimiter,
        CSVDialect,
        CSVRows,
        CSVStringSample,
        _check_csv_ragged_and_warn,
        _count_leading_comments,
        _count_leading_physical_lines_before_header,
    )
    from datagrunt.core.csv_io.engines import (
        CSVEngineProperties,
        CSVReaderDuckDBEngine,
        CSVReaderPolarsEngine,
        CSVReaderPyArrowEngine,
        CSVWriterDuckDBEngine,
        CSVWriterPolarsEngine,
        CSVWriterPyArrowEngine,
    )
    from datagrunt.core.csv_io.factories import CSVEngineFactory
    from datagrunt.core.csv_io.protocol import CSVReaderEngineProtocol, CSVWriterEngineProtocol


def __getattr__(name: str) -> object:
    if name in _CSV_IO_NAMES:
        value = getattr(_import_module(_CSV_IO_NAMES[name]), name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *_CSV_IO_NAMES})
