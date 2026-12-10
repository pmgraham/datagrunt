"""Module for deriving and evaluating file properties."""

# standard library
import codecs
import hashlib
import os
import re
import stat
from functools import cached_property
from pathlib import Path

DEFAULT_ENCODING = "utf-8-sig"


def validate_regular_file(filepath: str | Path, *, missing_message: str | None = None) -> os.stat_result:
    """Validate that ``filepath`` exists and resolves to a regular file.

    Rejects missing paths, directories, FIFOs, sockets, and device nodes
    (such as ``/dev/zero``) before any reader attempts to open them.

    Raises:
        FileNotFoundError: If the path does not exist.
        ValueError: If the path is a directory or non-regular special file.
    """
    path = Path(filepath)
    try:
        st = path.stat()
    except FileNotFoundError:
        raise FileNotFoundError(missing_message or f"No such file: '{path}'") from None
    if stat.S_ISDIR(st.st_mode):
        raise ValueError(f"'{path}' is a directory, not a file")
    if not stat.S_ISREG(st.st_mode):
        raise ValueError(f"'{path}' is not a regular file")
    return st


def database_table_name_for_path(filepath: str | Path) -> str:
    """Return the deterministic DuckDB table identifier for ``filepath``.

    Combines ``tbl_`` with the alphanumeric stem and an 8-hex-char SHA-1 hash
    of the resolved path so numeric stems are valid SQL identifiers and
    distinct files sharing a stem never collide.
    """
    resolved = Path(filepath)
    stem = re.sub(r"[^a-zA-Z0-9]", "", resolved.stem)
    path_hash = hashlib.sha1(str(resolved.resolve()).encode(), usedforsecurity=False).hexdigest()[:8]
    return f"tbl_{stem}_{path_hash}"


class FileExtensions:
    """Class for getting file extensions."""

    def __init__(self, filepath):
        """Initialize the FileExtensions object.

        Args:
            filepath (str or Path): Path to the file.
        """
        self.filepath = Path(filepath)

    @cached_property
    def extension(self):
        """Get the file extensions."""
        return Path(self.filepath).suffixes

    @cached_property
    def csv_extensions(self):
        """Define CSV extensions."""
        return ["csv"]

    @cached_property
    def tsv_extensions(self):
        """Define TSV extensions."""
        return ["tsv"]

    @cached_property
    def pdf_extensions(self):
        """Define PDF extensions."""
        return ["pdf"]

    @cached_property
    def parquet_extensions(self):
        """Define Parquet extensions."""
        return ["parquet"]

    @cached_property
    def excel_extensions(self):
        """Define Excel extensions."""
        return ["xlsx", "xlsm", "xlsb", "xltx", "xltm", "xls", "xlt"]

    @cached_property
    def tabular_extensions(self):
        """Define tabular extensions."""
        return list(set(self.csv_extensions + self.tsv_extensions + self.excel_extensions))

    @cached_property
    def apache_extensions(self):
        """Define Apache extensions."""
        return ["parquet", "avro"]

    @cached_property
    def semi_structured_extensions(self):
        """Define semi-structured extensions."""
        return list(set(["json", "jsonl"]))

    @cached_property
    def standard_extensions(self):
        """Define standard (non proprietary) extensions."""
        return list(
            set(self.csv_extensions + self.tsv_extensions + self.apache_extensions + self.semi_structured_extensions)
        )

    @cached_property
    def structured_extensions(self):
        """Define structured extensions."""
        return list(
            set(
                self.csv_extensions
                + self.tsv_extensions
                + self.excel_extensions
                + self.apache_extensions
                + self.tabular_extensions
            )
        )

    @cached_property
    def proprietary_extensions(self):
        """Define proprietary extensions."""
        return list(set(self.excel_extensions))


class FileStatistics:
    """Class for getting file statistics."""

    FILE_SIZE_DIVISOR = 1_000
    EXCEL_ROW_LIMIT = 1_048_576
    FILE_SIZE_ROUND_FACTOR = 5
    LARGE_FILE_FACTOR = 1.0  # size in GB

    def __init__(self, filepath):
        """Initialize the FileStatistics object.

        Args:
            filepath (str or Path): Path to the file.
        """
        self.filepath = Path(filepath)
        self.size_in_bytes = self.filepath.stat().st_size
        self.size_in_kb = round((self.size_in_bytes / self.FILE_SIZE_DIVISOR), self.FILE_SIZE_ROUND_FACTOR)
        self.size_in_mb = round((self.size_in_kb / self.FILE_SIZE_DIVISOR), self.FILE_SIZE_ROUND_FACTOR)
        self.size_in_gb = round((self.size_in_mb / self.FILE_SIZE_DIVISOR), self.FILE_SIZE_ROUND_FACTOR)
        self.size_in_tb = round((self.size_in_gb / self.FILE_SIZE_DIVISOR), self.FILE_SIZE_ROUND_FACTOR)

    @cached_property
    def modified_time(self):
        """Get the file modified time."""
        return self.filepath.stat().st_mtime

    @cached_property
    def is_large(self):
        """Check if the file is at least one gigabyte or larger in size."""
        return self.size_in_gb >= self.LARGE_FILE_FACTOR


class BlankFile:
    """Class for checking if a file is blank."""

    FILE_SIZE_MB_FACTOR = 10.0
    READ_CHUNK_SIZE = 65_536  # 64 KiB bounded reads; never the whole file at once

    def __init__(self, filepath):
        """Initialize the BlankFile object.

        Args:
            filepath (str or Path): Path to the file.
        """
        self.filepath = Path(filepath)

    @cached_property
    def is_blank(self):
        """Check if the file is blank. Blank files contain only whitespace.

        The file is read in bounded binary chunks and decoded strictly. Any
        byte sequence that is not valid text - a binary PDF/Parquet/Excel body
        or a run of invalid-UTF-8 bytes - counts as content, instead of being
        silently dropped by ``errors="ignore"`` and misreported as blank
        (issue #146). Only a file that decodes cleanly and holds nothing but
        whitespace is blank.
        """
        filestats = FileStatistics(self.filepath)

        # Very low probability of being blank if file is 10MB or larger in size
        if filestats.size_in_mb >= self.FILE_SIZE_MB_FACTOR:
            return False
        return not self._has_content()

    def _has_content(self):
        """Return True if the file holds binary bytes or non-whitespace text.

        Decoding is strict so undecodable bytes are treated as content rather
        than dropped; an incremental decoder keeps multibyte characters that
        straddle a chunk boundary intact.
        """
        decoder = codecs.getincrementaldecoder(DEFAULT_ENCODING)(errors="strict")
        with open(self.filepath, "rb") as f:
            while chunk := f.read(self.READ_CHUNK_SIZE):
                try:
                    text = decoder.decode(chunk)
                except UnicodeDecodeError:
                    return True  # undecodable bytes => binary content
                if text.strip():
                    return True
        # Flush any buffered partial character; a multibyte sequence truncated
        # at EOF is not clean text, so treat it as content.
        try:
            return bool(decoder.decode(b"", final=True).strip())
        except UnicodeDecodeError:
            return True


class EmptyFile:
    """Class for checking if a file is empty."""

    def __init__(self, filepath):
        """Initialize the EmptyFile object.

        Args:
            filepath (str or Path): Path to the file.
        """
        self.filepath = Path(filepath)

    @cached_property
    def is_empty(self):
        """Check if the file is empty."""
        return FileStatistics(self.filepath).size_in_bytes == 0


class FileProperties:
    """Base class for file objects."""

    DEFAULT_ENCODING = DEFAULT_ENCODING

    def __init__(self, filepath):
        """
        Initialize the FileBase class.

        Args:
            filepath (str or Path): Path to the file.
        """
        self.filepath = Path(filepath)
        self._validate_path()
        self.filename = self.filepath.name
        self.extension = self.filepath.suffix
        self.extension_string = self.extension.replace(".", "")

        # Instantiate helper classes
        self._stats = FileStatistics(self.filepath)
        self._ext = FileExtensions(self.filepath)
        self._empty = EmptyFile(self.filepath)
        self._blank = BlankFile(self.filepath)

        self.size_in_bytes = self._stats.size_in_bytes
        self.size_in_kb = self._stats.size_in_kb
        self.size_in_mb = self._stats.size_in_mb
        self.size_in_gb = self._stats.size_in_gb
        self.size_in_tb = self._stats.size_in_tb

    def _validate_path(self) -> None:
        """Validate the path points to an existing regular file.

        Raises:
            FileNotFoundError: If the path does not exist.
            ValueError: If the path is a directory or non-regular special file.
        """
        validate_regular_file(self.filepath)

    @cached_property
    def is_structured(self):
        """Check if the file is structured."""
        return self.extension_string.lower() in self._ext.structured_extensions  # noqa: E501

    @cached_property
    def is_semi_structured(self):
        """Check if the file is semi-structured."""
        return self.extension_string.lower() in self._ext.semi_structured_extensions  # noqa: E501

    @cached_property
    def is_unstructured(self):
        """Check if the file is unstructured."""
        is_not_standard = self.extension_string.lower() not in self._ext.standard_extensions
        is_not_semi_structured = self.extension_string.lower() not in self._ext.semi_structured_extensions
        return is_not_standard and is_not_semi_structured

    @cached_property
    def is_standard(self):
        """Check if the file is standard."""
        return self.extension_string.lower() in self._ext.standard_extensions

    @cached_property
    def is_proprietary(self):
        """Check if the file is proprietary."""
        return self.extension_string.lower() in self._ext.proprietary_extensions  # noqa: E501

    @cached_property
    def is_csv(self):
        """Check if the file is a CSV file."""
        return self.extension_string.lower() in self._ext.csv_extensions

    @cached_property
    def is_pdf(self):
        """Check if the file is a PDF file."""
        return self.extension_string.lower() in self._ext.pdf_extensions

    @cached_property
    def is_excel(self):
        """Check if the file is an Excel file."""
        return self.extension_string.lower() in self._ext.excel_extensions

    @cached_property
    def is_apache(self):
        """Check if the file is an Apache formatted file."""
        return self.extension_string.lower() in self._ext.apache_extensions

    @cached_property
    def is_parquet(self):
        """Check if the file is a Parquet file."""
        return self.extension_string.lower() in self._ext.parquet_extensions

    @cached_property
    def is_empty(self):
        """Check if the file is empty. Empty files have a size of 0 bytes."""
        return self._empty.is_empty

    @cached_property
    def is_blank(self):
        """Check if the file is blank. Blank files contain only whitespace."""
        return self._blank.is_blank

    @cached_property
    def is_large(self):
        """Check if the file is greater than or equal to 1 GB."""
        return self._stats.is_large

    @cached_property
    def is_tabular(self):
        """Check if the file is tabular."""
        return self.extension_string.lower() in self._ext.tabular_extensions

    @cached_property
    def is_tsv(self):
        """Check if the file is a TSV file."""
        return self.extension_string.lower() in self._ext.tsv_extensions
