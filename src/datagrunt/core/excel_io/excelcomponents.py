"""Shared Excel components: sheet metadata, normalization, table naming."""

# standard library
import re
import zipfile
from functools import cached_property
from pathlib import Path

# third party libraries
import fastexcel

# local libraries
from datagrunt.core.csv_io import _compute
from datagrunt.core.file_io import FileProperties

DEFAULT_MAX_UNCOMPRESSED_BYTES = 512 * 1024 * 1024  # 512 MiB
_ZIP_EXCEL_SUFFIXES = frozenset({".xlsx", ".xlsm", ".xlsb", ".xltx", ".xltm"})
_MAX_ZIP_ENTRIES = 10_000
_ZIP_READ_CHUNK_BYTES = 65_536


def validate_excel_uncompressed_budget(max_uncompressed_bytes: int | None) -> int | None:
    """Validate ``max_uncompressed_bytes`` is ``None`` or a positive integer."""
    if max_uncompressed_bytes is None:
        return None
    if (
        isinstance(max_uncompressed_bytes, bool)
        or not isinstance(max_uncompressed_bytes, int)
        or max_uncompressed_bytes < 1
    ):
        raise ValueError(f"max_uncompressed_bytes must be a positive integer or None, got {max_uncompressed_bytes!r}.")
    return max_uncompressed_bytes


def check_excel_uncompressed_budget(filepath: Path, max_uncompressed_bytes: int | None) -> None:
    """Guard ZIP-based Excel workbooks against decompression bombs and spoofed ZIP headers."""
    if max_uncompressed_bytes is None:
        return
    if filepath.suffix.lower() not in _ZIP_EXCEL_SUFFIXES:
        return
    if filepath.stat().st_size == 0:
        return
    try:
        zf = zipfile.ZipFile(filepath, "r")
    except zipfile.BadZipFile:
        return
    with zf:
        infos = zf.infolist()
        if len(infos) > _MAX_ZIP_ENTRIES:
            raise ValueError(f"Excel archive contains {len(infos)} entries, exceeding maximum ({_MAX_ZIP_ENTRIES}).")
        declared_total = sum(info.file_size for info in infos)
        if declared_total > max_uncompressed_bytes:
            raise ValueError(
                f"Uncompressed Excel archive size ({declared_total} bytes) "
                f"exceeds max_uncompressed_bytes budget ({max_uncompressed_bytes} bytes)."
            )
        actual_total = 0
        for info in infos:
            member_actual = 0
            try:
                with zf.open(info, "r") as member:
                    while chunk := member.read(_ZIP_READ_CHUNK_BYTES):
                        member_actual += len(chunk)
                        actual_total += len(chunk)
                        if actual_total > max_uncompressed_bytes:
                            raise ValueError(
                                f"Uncompressed Excel archive exceeds max_uncompressed_bytes budget "
                                f"({max_uncompressed_bytes} bytes)."
                            )
                        if member_actual > info.file_size:
                            raise ValueError(
                                f"Excel archive member {info.filename!r} decompressed size exceeds "
                                f"declared ZIP header size ({info.file_size} bytes; possible spoofed header)."
                            )
            except zipfile.BadZipFile as exc:
                raise ValueError(
                    f"Excel archive member {info.filename!r} failed ZIP integrity check "
                    f"(possible spoofed header): {exc}"
                ) from exc


def normalize_excel_columns(columns):
    """Normalize Excel column names via the shared compute backend.

    Reuses the same ``normalize_columns`` implementation as the CSV subsystem so
    Excel column normalization is byte-for-byte identical (lowercase,
    non-alphanumeric runs collapsed to ``_``, leading-digit prefix, then
    collision-safe uniquification).
    """
    return _compute.backend().normalize_columns(list(columns))


def excel_table_name(filepath):
    """Return a deterministic, SQL-safe table name for a workbook.

    Sheet-independent: ``query_data`` registers whichever sheet is selected
    under this single stable name, so callers can always reference
    ``reader.db_table`` regardless of which sheet they query.
    """
    safe = re.sub(r"[^0-9a-zA-Z_]", "_", Path(filepath).stem)
    return f"tbl_{safe}"


def resolve_sheet(sheets, sheet):
    """Resolve a sheet selector (None | name | index) to a worksheet name.

    Args:
        sheets (list[str]): Worksheet names in workbook order.
        sheet (str | int | None): ``None`` selects the first sheet; an ``int``
            selects by position; a ``str`` selects by name.

    Returns:
        str: The resolved worksheet name.

    Raises:
        ValueError: If the workbook has no sheets, or the name/index is invalid.
    """
    if not sheets:
        raise ValueError("Workbook has no sheets.")
    if sheet is None:
        return sheets[0]
    if isinstance(sheet, bool):
        raise ValueError(f"Sheet selector must be a name or index, not a bool: {sheet!r}.")
    if isinstance(sheet, int):
        try:
            return sheets[sheet]
        except IndexError:
            raise ValueError(
                f"Sheet index {sheet} out of range; workbook has {len(sheets)} sheet(s): {sheets}."
            ) from None
    if sheet in sheets:
        return sheet
    raise ValueError(f"Sheet {sheet!r} not found. Available sheets: {sheets}.")


class ExcelComponents(FileProperties):
    """Combine Excel file properties with workbook sheet metadata."""

    def __init__(self, filepath, *, max_uncompressed_bytes: int | None = DEFAULT_MAX_UNCOMPRESSED_BYTES):
        """Initialize and validate the path points at an Excel workbook.

        Args:
            filepath (str or Path): Path to the Excel file.
            max_uncompressed_bytes (int or None): Maximum uncompressed archive
                budget in bytes (``None`` disables the check).

        Raises:
            ValueError: If the file extension is not an Excel extension.
        """
        super().__init__(filepath)  # validates existence; sets self._ext
        self.max_uncompressed_bytes = validate_excel_uncompressed_budget(max_uncompressed_bytes)
        if not self.is_excel:
            raise ValueError(
                f"'{self.filepath}' is not an Excel file. "
                f"Expected one of: {', '.join(sorted(self._ext.excel_extensions))}."
            )

    @cached_property
    def sheets(self):
        """Return the worksheet names in workbook order (``[]`` if empty/blank).

        Checks the uncompressed archive budget before reading workbook metadata
        via fastexcel.
        """
        if self.is_empty or self.is_blank:
            return []
        check_excel_uncompressed_budget(self.filepath, self.max_uncompressed_bytes)
        return list(fastexcel.read_excel(str(self.filepath)).sheet_names)
