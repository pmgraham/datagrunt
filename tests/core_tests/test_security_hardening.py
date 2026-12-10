"""Security regression tests for DuckDB hardening, spatial-free Excel export, and SAST/FIPS hygiene (DG-03/04/06)."""

from __future__ import annotations

import ast
import hashlib
from pathlib import Path

import polars as pl
import pytest

from datagrunt.core.csv_io.engines import CSVWriterDuckDBEngine
from datagrunt.core.databases.databases import DuckDBQueries
from datagrunt.core.excel_io.engines import ExcelReaderEngine
from datagrunt.core.parquet_io.engines import ParquetReaderEngine
from datagrunt.rationalization.providers.base import bounded_detail

ROOT = Path(__file__).resolve().parents[2]


class TestDuckDBLimitValidation:
    """DG-03: sample_csv_query must reject non-integer or non-positive limits before SQL interpolation."""

    @pytest.mark.parametrize(
        "bad_limit",
        [
            "1; DROP TABLE users; --",
            "10",
            True,
            False,
            0,
            -5,
            1.5,
            None,
        ],
    )
    def test_sample_csv_query_rejects_invalid_limit(self, tmp_path: Path, bad_limit: object) -> None:
        csv_path = tmp_path / "data.csv"
        csv_path.write_text("a,b\n1,2\n3,4\n", encoding="utf-8")
        queries = DuckDBQueries(csv_path)
        with pytest.raises(ValueError, match="limit"):
            queries.sample_csv_query(bad_limit)

    def test_sample_csv_query_accepts_positive_int(self, tmp_path: Path) -> None:
        csv_path = tmp_path / "data.csv"
        csv_path.write_text("a,b\n1,2\n3,4\n", encoding="utf-8")
        queries = DuckDBQueries(csv_path)
        sql = queries.sample_csv_query(1)
        assert sql.endswith("LIMIT 1")
        df = queries.sample_dataframe(1)
        assert len(df) == 1
        queries.close()


class TestDuckDBConnectionHardening:
    """DG-03: In-memory DuckDB sessions disable temp spilling and extension auto-install."""

    def test_duckdb_queries_connection_disables_temp_spill_and_autoinstall(self, tmp_path: Path) -> None:
        csv_path = tmp_path / "data.csv"
        csv_path.write_text("a,b\n1,2\n", encoding="utf-8")
        with DuckDBQueries(csv_path) as queries:
            rows = queries.connection.sql(
                "SELECT current_setting('temp_directory'), current_setting('autoinstall_known_extensions')"
            ).fetchall()
            assert rows == [("", False)]

    def test_excel_reader_query_data_disables_temp_spill_and_autoinstall(self, tmp_path: Path) -> None:
        xlsx_path = tmp_path / "sample.xlsx"
        pl.DataFrame({"x": [1, 2], "y": ["a", "b"]}).write_excel(xlsx_path)
        engine = ExcelReaderEngine(xlsx_path)
        try:
            rows = engine.query_data(
                "SELECT current_setting('temp_directory'), current_setting('autoinstall_known_extensions')"
            ).fetchall()
            assert rows == [("", False)]
        finally:
            engine.close()

    def test_parquet_reader_query_data_disables_temp_spill_and_autoinstall(self, tmp_path: Path) -> None:
        pq_path = tmp_path / "sample.parquet"
        pl.DataFrame({"x": [1, 2], "y": ["a", "b"]}).write_parquet(pq_path)
        engine = ParquetReaderEngine(pq_path)
        try:
            rows = engine.query_data(
                "SELECT current_setting('temp_directory'), current_setting('autoinstall_known_extensions')"
            ).fetchall()
            assert rows == [("", False)]
        finally:
            engine.close()


class TestCSVWriterDuckDBExcelNoSpatialDownload:
    """DG-04: CSVWriterDuckDBEngine.write_excel writes .xlsx locally via Polars/XlsxWriter without spatial."""

    @pytest.mark.parametrize("normalize_columns", [False, True])
    def test_write_excel_does_not_call_load_spatial_extension(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, normalize_columns: bool
    ) -> None:
        def _forbid_spatial(*_args: object, **_kwargs: object) -> None:
            raise AssertionError("write_excel must not download or load DuckDB's spatial extension")

        monkeypatch.setattr(DuckDBQueries, "load_spatial_extension", _forbid_spatial)

        csv_path = tmp_path / "input.csv"
        csv_path.write_text("First Name,Last Name\nAda,Lovelace\nGrace,Hopper\n", encoding="utf-8")
        out_path = tmp_path / "out.xlsx"

        writer = CSVWriterDuckDBEngine(csv_path)
        try:
            writer.write_excel(str(out_path), normalize_columns=normalize_columns)
        finally:
            writer.close()

        assert out_path.is_file()
        loaded = pl.read_excel(out_path)
        expected_cols = ["first_name", "last_name"] if normalize_columns else ["First Name", "Last Name"]
        assert loaded.columns == expected_cols
        assert loaded.height == 2


class TestFipsAndBidiSourceHygiene:
    """DG-06: Non-security SHA-1 passes usedforsecurity=False and source has no literal bidi controls."""

    def test_databases_sha1_sets_usedforsecurity_false_and_preserves_table_name(self, tmp_path: Path) -> None:
        checked_paths = (
            ROOT / "src" / "datagrunt" / "core" / "file_io" / "fileproperties.py",
            ROOT / "src" / "datagrunt" / "core" / "databases" / "databases.py",
        )
        sha1_calls = [
            node
            for src_path in checked_paths
            for node in ast.walk(ast.parse(src_path.read_text(encoding="utf-8")))
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "sha1"
        ]
        assert sha1_calls, "Expected at least one hashlib.sha1 call for database table naming"
        for call in sha1_calls:
            kw = {k.arg: k.value for k in call.keywords}
            assert "usedforsecurity" in kw
            assert isinstance(kw["usedforsecurity"], ast.Constant)
            assert kw["usedforsecurity"].value is False

        csv_path = tmp_path / "sales.csv"
        csv_path.write_text("a\n1\n", encoding="utf-8")
        expected_hash = hashlib.sha1(str(csv_path.resolve()).encode(), usedforsecurity=False).hexdigest()[:8]
        assert DuckDBQueries(csv_path).database_table_name == f"tbl_sales_{expected_hash}"

    def test_providers_base_has_no_literal_bidi_controls_and_still_strips_them(self) -> None:
        base_path = ROOT / "src" / "datagrunt" / "rationalization" / "providers" / "base.py"
        source = base_path.read_text(encoding="utf-8")
        bidi_codepoints = set(range(0x202A, 0x202F)) | set(range(0x2066, 0x206A))
        found = [(idx + 1, hex(ord(ch))) for idx, ch in enumerate(source) if ord(ch) in bidi_codepoints]
        assert found == [], f"Literal Unicode bidi characters found in base.py: {found}"

        sample = "alpha\u202abeta\u202egamma\u2066delta\u2069omega"
        assert bounded_detail(sample) == "alpha beta gamma delta omega"


class TestRustStreamingRecordCap:
    """DG-05: Rust csv_reader_streaming bounds per-record buffering on unclosed-quote CSVs."""

    def test_native_row_count_and_check_ragged_bound_oversized_unclosed_quote(self, tmp_path: Path) -> None:
        from datagrunt import _native

        oversized = tmp_path / "unclosed_quote.csv"
        with oversized.open("wb") as fh:
            fh.write(b'col1,col2\n"')
            fh.write(b"x" * (16 * 1024 * 1024 + 128 * 1024))

        with pytest.raises(OSError, match="maximum size"):
            _native.row_count_with_header(str(oversized), ",")
        assert _native.check_ragged(str(oversized), ",") is False


# ---------------------------------------------------------------------------
# PR 2 security regressions: IO-H1, IO-H2, IO-H3, IO-M1, IO-M2, IO-M3, IO-L1
# ---------------------------------------------------------------------------


class TestGlobExpansionDisabled:
    """IO-H1: Polars and DuckDB readers must treat filenames literally, never as globs."""

    @pytest.mark.skipif(
        __import__("os").name != "posix",
        reason="Literal '*' in filename is only valid on POSIX filesystems",
    )
    def test_star_csv_never_reads_sibling_files(self, tmp_path: Path) -> None:
        from datagrunt import CSVReader
        from datagrunt.core.csv_io.csvcomponents import CSVColumns, CSVStringSample
        from datagrunt.core.csv_io.engines import _polars_read_csv

        (tmp_path / "secret.csv").write_text("col\nSECRET_SIBLING\n", encoding="utf-8")
        star_csv = tmp_path / "*.csv"
        star_csv.write_text("col\nONLY_STAR\n", encoding="utf-8")

        for engine in ("polars", "duckdb", "pyarrow"):
            with CSVReader(star_csv, engine=engine) as reader:
                df = reader.to_dataframe()
                assert df["col"].to_list() == ["ONLY_STAR"], f"{engine} disclosed sibling rows"
                sample = reader.get_sample(n_rows=5)
                assert sample["col"].to_list() == ["ONLY_STAR"], f"{engine} sample disclosed sibling rows"

        assert CSVColumns(star_csv).columns == ["col"]
        assert "SECRET_SIBLING" not in CSVStringSample(star_csv).csv_string_sample
        assert "ONLY_STAR" in CSVStringSample(star_csv).csv_string_sample
        assert "SECRET_SIBLING" not in CSVStringSample(star_csv).csv_string_sample_by_quality

        with pytest.raises(ValueError, match="glob"):
            _polars_read_csv(star_csv, ",", False, glob=True)

    def test_bracketed_csv_reads_literal_file_not_sibling(self, tmp_path: Path) -> None:
        from datagrunt import CSVReader

        (tmp_path / "report1.csv").write_text("col\nSIBLING_REPORT1\n", encoding="utf-8")
        bracketed = tmp_path / "report[1].csv"
        bracketed.write_text("col\nLITERAL_BRACKET\n", encoding="utf-8")

        for engine in ("polars", "duckdb", "pyarrow"):
            with CSVReader(bracketed, engine=engine) as reader:
                df = reader.to_dataframe()
                assert df["col"].to_list() == ["LITERAL_BRACKET"], f"{engine} misread bracketed path"
                sample = reader.get_sample(n_rows=5)
                assert sample["col"].to_list() == ["LITERAL_BRACKET"]

    def test_parquet_disables_glob_and_reserves_glob_option(self, tmp_path: Path) -> None:
        pl.DataFrame({"v": ["SIBLING"]}).write_parquet(tmp_path / "report1.parquet")
        bracketed = tmp_path / "report[1].parquet"
        pl.DataFrame({"v": ["LITERAL"]}).write_parquet(bracketed)

        engine = ParquetReaderEngine(bracketed)
        assert engine.to_dataframe()["v"].to_list() == ["LITERAL"]
        assert engine.get_sample(n_rows=5)["v"].to_list() == ["LITERAL"]

        with pytest.raises(ValueError, match="glob"):
            ParquetReaderEngine(bracketed, glob=True).to_dataframe()

        with pytest.raises(ValueError, match="glob"):
            ParquetReaderEngine(bracketed).to_dataframe(glob=True)


class TestCoreWriterEgressAndSymlinkHardening:
    """IO-H2 & IO-L1: Reject URI schemes/NUL, refuse symlinks, pin credential_provider=None, fix hygiene."""

    @pytest.mark.parametrize(
        "bad_path",
        [
            "s3://bucket/exfil.csv",
            "gs://bucket/exfil.csv",
            "az://container/exfil.csv",
            "https://evil.example/upload.csv",
            "http://127.0.0.1:8080/exfil.csv",
            "hf://org/repo/file.csv",
            "file:///tmp/exfil.csv",
            "  s3://bucket/padded.csv",
            "out\x00.csv",
        ],
    )
    def test_export_filename_setters_reject_uri_schemes_and_nul(self, tmp_path: Path, bad_path: str) -> None:
        from datagrunt.core.excel_io.engines import set_excel_export_filename
        from datagrunt.core.parquet_io.engines import set_parquet_export_filename

        csv_p = tmp_path / "in.csv"
        csv_p.write_text("a,b\n1,2\n", encoding="utf-8")
        queries = DuckDBQueries(csv_p)

        with pytest.raises(ValueError):
            queries.set_export_filename("output.csv", bad_path)
        with pytest.raises(ValueError):
            queries.export_csv_query(bad_path)
        with pytest.raises(ValueError):
            set_excel_export_filename("output.csv", bad_path)
        with pytest.raises(ValueError):
            set_parquet_export_filename("output.csv", bad_path)

    @pytest.mark.skipif(__import__("os").name != "posix", reason="Symlink test requires POSIX")
    def test_core_writers_refuse_symlink_destinations(self, tmp_path: Path) -> None:
        from datagrunt import CSVWriter, ExcelWriter, ParquetWriter

        csv_p = tmp_path / "in.csv"
        csv_p.write_text("a,b\n1,2\n", encoding="utf-8")
        empty_csv = tmp_path / "empty.csv"
        empty_csv.write_text("", encoding="utf-8")
        xlsx_p = tmp_path / "in.xlsx"
        pl.DataFrame({"a": [1], "b": [2]}).write_excel(xlsx_p)
        pq_p = tmp_path / "in.parquet"
        pl.DataFrame({"a": [1], "b": [2]}).write_parquet(pq_p)

        victim = tmp_path / "victim.txt"
        victim.write_text("DO_NOT_TOUCH", encoding="utf-8")

        for engine in ("duckdb", "polars", "pyarrow"):
            for method, ext in (
                ("write_csv", "csv"),
                ("write_json", "json"),
                ("write_json_newline_delimited", "jsonl"),
                ("write_parquet", "parquet"),
                ("write_excel", "xlsx"),
            ):
                link = tmp_path / f"link_{engine}_{ext}.{ext}"
                link.symlink_to(victim)
                with CSVWriter(csv_p, engine=engine) as writer:
                    with pytest.raises(ValueError, match="symlink"):
                        getattr(writer, method)(str(link))
                assert victim.read_text(encoding="utf-8") == "DO_NOT_TOUCH"
                link.unlink()

        # Empty source CSVWriter also refuses symlink
        empty_link = tmp_path / "empty_link.csv"
        empty_link.symlink_to(victim)
        with CSVWriter(empty_csv, engine="polars") as writer:
            with pytest.raises(ValueError, match="symlink"):
                writer.write_csv(str(empty_link))
        assert victim.read_text(encoding="utf-8") == "DO_NOT_TOUCH"

        # ExcelWriter refuses symlink
        xl_link = tmp_path / "xl_link.csv"
        xl_link.symlink_to(victim)
        with ExcelWriter(xlsx_p) as xl_writer:
            with pytest.raises(ValueError, match="symlink"):
                xl_writer.write_csv(str(xl_link))
        assert victim.read_text(encoding="utf-8") == "DO_NOT_TOUCH"

        # ParquetWriter refuses symlink
        pq_link = tmp_path / "pq_link.parquet"
        pq_link.symlink_to(victim)
        with ParquetWriter(pq_p) as pq_writer:
            with pytest.raises(ValueError, match="symlink"):
                pq_writer.write_parquet(str(pq_link))
        assert victim.read_text(encoding="utf-8") == "DO_NOT_TOUCH"

    def test_parquet_writer_rejects_credential_provider_override(self, tmp_path: Path) -> None:
        from datagrunt.core.parquet_io.engines import ParquetWriterEngine

        pq_p = tmp_path / "in.parquet"
        pl.DataFrame({"a": [1]}).write_parquet(pq_p)
        writer = ParquetWriterEngine(pq_p)
        with pytest.raises(ValueError, match="credential_provider"):
            writer.write_parquet(str(tmp_path / "out.parquet"), credential_provider="auto")

    def test_duckdb_ndjson_query_specifies_format_json(self, tmp_path: Path) -> None:
        import json

        csv_p = tmp_path / "in.csv"
        csv_p.write_text("a,b\n1,hello\n2,world\n", encoding="utf-8")
        with DuckDBQueries(csv_p) as queries:
            sql = queries.export_json_newline_delimited_query("out.ndjson")
            assert "FORMAT JSON" in sql.upper()
            queries.create_table()
            out_non_json = tmp_path / "data.ndjson"
            queries.connection.sql(queries.export_json_newline_delimited_query(str(out_non_json)))
            lines = out_non_json.read_text(encoding="utf-8").splitlines()
            assert [json.loads(line) for line in lines] == [{"a": "1", "b": "hello"}, {"a": "2", "b": "world"}]

    def test_pyarrow_json_writers_use_utf8_and_csvwriter_has_no_leaked_queries(self, tmp_path: Path) -> None:
        import json

        from datagrunt import CSVWriter
        from datagrunt.core.file_io import database_table_name_for_path

        csv_p = tmp_path / "unicode.csv"
        csv_p.write_text("name,city\nRenée,München\n", encoding="utf-8")
        writer = CSVWriter(csv_p, engine="pyarrow")
        assert not hasattr(writer, "queries"), "CSVWriter must not hold a leaked secondary DuckDBQueries"
        assert writer.db_table == database_table_name_for_path(csv_p)

        out_json = tmp_path / "out.json"
        out_jsonl = tmp_path / "out.jsonl"
        writer.write_json(str(out_json))
        writer.write_json_newline_delimited(str(out_jsonl))
        assert json.loads(out_json.read_text(encoding="utf-8")) == [{"name": "Renée", "city": "München"}]
        assert json.loads(out_jsonl.read_text(encoding="utf-8").strip()) == {"name": "Renée", "city": "München"}
        writer.close()


class TestDuckDBCapabilityLockdown:
    """IO-M1: Harden private_in_memory_connection(), lock Arrow query_data, disable load_spatial_extension."""

    def test_private_in_memory_connection_disables_extensions_and_secrets(self) -> None:
        from datagrunt.core.databases.databases import private_in_memory_connection

        conn = private_in_memory_connection()
        try:
            rows = conn.sql(
                "SELECT current_setting('temp_directory'), "
                "current_setting('autoinstall_known_extensions'), "
                "current_setting('autoload_known_extensions'), "
                "current_setting('allow_community_extensions'), "
                "current_setting('allow_persistent_secrets')"
            ).fetchall()
            assert rows == [("", False, False, False, False)]
        finally:
            conn.close()

    def test_excel_and_parquet_query_data_lock_external_access_and_config(self, tmp_path: Path) -> None:
        import duckdb

        xlsx_p = tmp_path / "s.xlsx"
        pq_p = tmp_path / "s.parquet"
        secret_csv = tmp_path / "secret.csv"
        secret_csv.write_text("k\nv\n", encoding="utf-8")
        pl.DataFrame({"x": [1, 2]}).write_excel(xlsx_p)
        pl.DataFrame({"x": [1, 2]}).write_parquet(pq_p)

        for engine in (ExcelReaderEngine(xlsx_p), ParquetReaderEngine(pq_p)):
            try:
                settings = engine.query_data(
                    "SELECT current_setting('enable_external_access'), current_setting('lock_configuration')"
                ).fetchall()
                assert settings == [(False, True)]
                with pytest.raises(duckdb.Error):
                    engine.query_data(f"SELECT * FROM read_csv('{secret_csv.as_posix()}')").fetchall()
                with pytest.raises(duckdb.Error):
                    engine.query_data("SET enable_external_access=true")
            finally:
                engine.close()

    def test_load_spatial_extension_is_deprecated_and_disabled(self, tmp_path: Path) -> None:
        csv_p = tmp_path / "d.csv"
        csv_p.write_text("a\n1\n", encoding="utf-8")
        queries = DuckDBQueries(csv_p)

        executed: list[str] = []

        class _FakeConn:
            def execute(self, sql: str) -> None:
                executed.append(sql)

        with pytest.warns(DeprecationWarning, match="load_spatial_extension"):
            with pytest.raises(RuntimeError, match="disabled"):
                queries.load_spatial_extension(_FakeConn())
        assert executed == []


class TestExcelAndParquetBombGuardsAndSamplePushdown:
    """IO-H3: Uncompressed bomb budgets, get_sample pushdown, and per-sheet collision detection."""

    @pytest.mark.parametrize("suffix", [".xlsx", ".xlsb"])
    def test_excel_reader_rejects_zip_bomb_and_spoofed_header(self, tmp_path: Path, suffix: str) -> None:
        import struct
        import zipfile

        # 1. Honest-header oversized zip archive
        bomb = tmp_path / f"bomb{suffix}"
        with zipfile.ZipFile(bomb, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("xl/worksheets/sheet1.xml", b"A" * (2 * 1024 * 1024))

        engine = ExcelReaderEngine(bomb, max_uncompressed_bytes=256 * 1024)
        with pytest.raises(ValueError, match="budget|uncompressed"):
            engine.to_dataframe()

        from datagrunt import ExcelReader

        with pytest.raises(ValueError, match="budget|uncompressed"):
            _ = ExcelReader(bomb, max_uncompressed_bytes=256 * 1024).sheets

        # 2. Spoofed central-directory file_size=0 header hiding 2 MiB payload
        raw = bytearray(bomb.read_bytes())
        # Patch BOTH Local File Header (PK\x03\x04, offset +22) and Central Directory (PK\x01\x02, offset +24) to 0
        lh_pos = raw.find(b"PK\x03\x04")
        cd_pos = raw.find(b"PK\x01\x02")
        assert lh_pos != -1 and cd_pos != -1
        struct.pack_into("<I", raw, lh_pos + 22, 0)
        struct.pack_into("<I", raw, cd_pos + 24, 0)
        spoofed = tmp_path / f"spoofed{suffix}"
        spoofed.write_bytes(bytes(raw))

        engine_spoofed = ExcelReaderEngine(spoofed, max_uncompressed_bytes=256 * 1024)
        with pytest.raises(ValueError, match="budget|uncompressed|mismatch|spoof"):
            engine_spoofed.to_dataframe()

    def test_parquet_reader_rejects_rle_bomb_and_supports_custom_budget(self, tmp_path: Path) -> None:
        pq_bomb = tmp_path / "rle_bomb.parquet"
        # 200k constant rows compress to tiny bytes on disk, estimated >= 1.6 MiB materialized
        pl.DataFrame({"c": [1] * 200_000}).write_parquet(pq_bomb, compression="zstd")

        engine_strict = ParquetReaderEngine(pq_bomb, max_uncompressed_bytes=64 * 1024)
        with pytest.raises(ValueError, match="budget|uncompressed|materialized"):
            engine_strict.to_dataframe()

        # Configurable opt-out (None) permits reading when caller explicitly trusts the file
        engine_open = ParquetReaderEngine(pq_bomb, max_uncompressed_bytes=None)
        assert engine_open.to_dataframe().height == 200_000

    def test_excel_and_parquet_get_sample_push_down_n_rows(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        xlsx_p = tmp_path / "rows.xlsx"
        pq_p = tmp_path / "rows.parquet"
        pl.DataFrame({"n": list(range(50))}).write_excel(xlsx_p)
        pl.DataFrame({"n": list(range(50))}).write_parquet(pq_p)

        seen_excel_opts: list[dict[str, object]] = []
        orig_read_excel = pl.read_excel

        def _spy_excel(*args: object, **kwargs: object) -> pl.DataFrame:
            seen_excel_opts.append(dict(kwargs))
            return orig_read_excel(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(pl, "read_excel", _spy_excel)
        xl_sample = ExcelReaderEngine(xlsx_p).get_sample(n_rows=3)
        assert xl_sample.height == 3
        assert seen_excel_opts and seen_excel_opts[-1].get("read_options", {}).get("n_rows") == 3  # type: ignore[union-attr]

        seen_pq_opts: list[dict[str, object]] = []
        orig_read_parquet = pl.read_parquet

        def _spy_parquet(*args: object, **kwargs: object) -> pl.DataFrame:
            seen_pq_opts.append(dict(kwargs))
            return orig_read_parquet(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(pl, "read_parquet", _spy_parquet)
        pq_sample = ParquetReaderEngine(pq_p).get_sample(n_rows=4)
        assert pq_sample.height == 4
        assert seen_pq_opts and seen_pq_opts[-1].get("n_rows") == 4
        assert seen_pq_opts[-1].get("glob") is False

    def test_excel_writer_all_sheets_rejects_colliding_sanitized_filenames(self, tmp_path: Path) -> None:
        import xlsxwriter

        from datagrunt.core.excel_io.engines import ExcelWriterEngine

        book = tmp_path / "collide.xlsx"
        wb = xlsxwriter.Workbook(str(book))
        ws1 = wb.add_worksheet("Q1 A")
        ws1.write_row(0, 0, ["x"])
        ws1.write_row(1, 0, [1])
        ws2 = wb.add_worksheet("Q1_A")
        ws2.write_row(0, 0, ["x"])
        ws2.write_row(1, 0, [2])
        wb.close()

        out_base = tmp_path / "export.csv"
        with pytest.raises(ValueError, match="collision|collide"):
            ExcelWriterEngine(book).write_csv(str(out_base), all_sheets=True)
        # Must fail before writing any colliding file
        assert not (tmp_path / "export_Q1_A.csv").exists()


class TestBoundedPythonLineReadsAndRegularFiles:
    """IO-M2 & IO-M3 (Python): Bounded readline() + drain and stat.S_ISREG enforcement."""

    def test_capped_lines_uses_bounded_readline_never_unbounded_iteration(self) -> None:
        import io

        from datagrunt.core.csv_io import _compute_python as py

        class _BoundedReadSpy(io.StringIO):
            def __init__(self, text: str) -> None:
                super().__init__(text)
                self.readline_sizes: list[int] = []

            def __iter__(self) -> "_BoundedReadSpy":
                raise AssertionError("_capped_lines must not iterate line-by-line without a size cap")

            def __next__(self) -> str:
                raise AssertionError("_capped_lines must not call __next__ without a size cap")

            def readline(self, size: int | None = -1) -> str:
                assert size is not None and size > 0, f"Unbounded readline({size!r})"
                assert size <= py.MAX_LINE_CHARS + 1
                self.readline_sizes.append(size)
                return super().readline(size)

        long_line = ("a" * (py.MAX_LINE_CHARS + 200_000)) + "\nsecond\n"
        spy = _BoundedReadSpy(long_line)
        lines = list(py._capped_lines(spy))
        assert len(lines) == 2
        assert len(lines[0]) == py.MAX_LINE_CHARS
        assert lines[1] == "second\n"
        assert spy.readline_sizes[0] == py.MAX_LINE_CHARS + 1

    def test_has_midfile_comments_and_legacy_mac_sample_use_bounded_reads(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from datagrunt.core.csv_io import _compute_python as py
        from datagrunt.core.csv_io.csvcomponents import CSVStringSample
        from datagrunt.core.csv_io.engines import _has_midfile_comments

        monkeypatch.setattr(py, "MAX_LINE_CHARS", 64)
        csv_p = tmp_path / "wide_mid.csv"
        csv_p.write_text(("a," * 100) + "\n1,2\n# mid comment\n3,4\n", encoding="utf-8")
        assert _has_midfile_comments(csv_p) is True

        mac_p = tmp_path / "wide_mac.csv"
        mac_p.write_bytes(b"h," * 100 + b"\r1,2\r3,4\r")
        sample = CSVStringSample(mac_p).csv_string_sample
        assert len(sample.splitlines()[0]) <= 64

    @pytest.mark.skipif(__import__("os").name != "posix", reason="FIFO/device test requires POSIX")
    def test_fileproperties_and_factories_reject_fifo_and_dev_zero(self, tmp_path: Path) -> None:
        import os

        from datagrunt.core.csv_io.factories import CSVEngineFactory
        from datagrunt.core.excel_io.factories import ExcelEngineFactory
        from datagrunt.core.file_io import FileProperties
        from datagrunt.core.parquet_io.factories import ParquetEngineFactory

        fifo = tmp_path / "pipe.csv"
        os.mkfifo(fifo)

        for target in (fifo, Path("/dev/zero")):
            if not target.exists():
                continue
            with pytest.raises(ValueError, match="regular file"):
                FileProperties(target)
            with pytest.raises(ValueError, match="regular file"):
                CSVEngineFactory(target, engine="polars")
            with pytest.raises(ValueError, match="regular file"):
                ExcelEngineFactory(target)
            with pytest.raises(ValueError, match="regular file"):
                ParquetEngineFactory(target)


class TestPR2FunctionalParity:
    """Strict functional parity on legitimate CSV/Excel/Parquet inputs, pushdown samples, _capped_lines, and CLI."""

    def test_csv_exact_row_column_dtype_and_export_parity_across_engines_including_special_names(
        self, tmp_path: Path
    ) -> None:
        import json

        from datagrunt import CSVReader, CSVWriter

        # Legitimate filename with apostrophe and brackets alongside a sibling that would match a glob
        (tmp_path / "o'hara1.csv").write_text("First Name,City,Score\nWrong,Sibling,0\n", encoding="utf-8")
        special_csv = tmp_path / "o'hara[1].csv"
        special_csv.write_text(
            "# leading comment\nFirst Name,City,Score\nRenée,München,98.5\nJosé,São Paulo,100\nAda,London,#FF0000\n",
            encoding="utf-8",
        )

        frames: dict[str, pl.DataFrame] = {}
        for engine in ("polars", "duckdb", "pyarrow"):
            with CSVReader(special_csv, engine=engine) as reader:
                df = reader.to_dataframe()
                frames[engine] = df
                sample = reader.get_sample(n_rows=2)
                assert sample.equals(df.head(2)), f"{engine} sample != df.head(2)"
                assert df.columns == ["First Name", "City", "Score"]
                assert all(dt == pl.String for dt in df.dtypes)
                assert df.height == 3

        assert frames["polars"].equals(frames["duckdb"])
        assert frames["polars"].equals(frames["pyarrow"])

        # Export parity across all 3 engines and all 5 formats
        for engine in ("polars", "duckdb", "pyarrow"):
            with CSVWriter(special_csv, engine=engine, normalize_columns=True) as writer:
                out_csv = tmp_path / f"exp_{engine}.csv"
                out_json = tmp_path / f"exp_{engine}.json"
                out_jsonl = tmp_path / f"exp_{engine}.jsonl"
                out_pq = tmp_path / f"exp_{engine}.parquet"
                out_xl = tmp_path / f"exp_{engine}.xlsx"

                writer.write_csv(str(out_csv))
                writer.write_json(str(out_json))
                writer.write_json_newline_delimited(str(out_jsonl))
                writer.write_parquet(str(out_pq))
                writer.write_excel(str(out_xl))

            expected_cols = ["first_name", "city", "score"]
            expected_rows = [
                {"first_name": "Renée", "city": "München", "score": "98.5"},
                {"first_name": "José", "city": "São Paulo", "score": "100"},
                {"first_name": "Ada", "city": "London", "score": "#FF0000"},
            ]
            assert pl.read_csv(out_csv, infer_schema=False).to_dicts() == expected_rows
            assert json.loads(out_json.read_text(encoding="utf-8")) == expected_rows
            assert [json.loads(ln) for ln in out_jsonl.read_text(encoding="utf-8").splitlines()] == expected_rows
            pq_df = pl.read_parquet(out_pq)
            assert pq_df.columns == expected_cols
            assert pq_df.to_dicts() == expected_rows
            xl_df = pl.read_excel(out_xl)
            assert xl_df.columns == expected_cols
            assert xl_df.height == 3

    def test_excel_and_parquet_pushdown_sample_matches_full_head_and_exports_match(self, tmp_path: Path) -> None:
        from datagrunt import ExcelReader, ExcelWriter, ParquetReader, ParquetWriter

        source_df = pl.DataFrame(
            {
                "ID": list(range(1, 31)),
                "Name": [f"Item-{i}" for i in range(1, 31)],
                "Amount": [round(i * 1.25, 2) for i in range(1, 31)],
            }
        )
        xl_path = tmp_path / "report[2026].xlsx"
        pq_path = tmp_path / "report[2026].parquet"
        source_df.write_excel(xl_path)
        source_df.write_parquet(pq_path)

        # Fresh ExcelReader: uncached pushdown get_sample must match full to_dataframe().head(n)
        for norm in (False, True):
            for n in (1, 5, 20):
                with ExcelReader(xl_path, normalize_columns=norm) as xl_fresh:
                    pushed = xl_fresh.get_sample(n_rows=n)
                with ExcelReader(xl_path, normalize_columns=norm) as xl_full:
                    full = xl_full.to_dataframe()
                assert pushed.equals(full.head(n))
                assert pushed.dtypes == full.dtypes
                assert pushed.columns == full.columns

            for n in (1, 5, 20):
                with ParquetReader(pq_path, normalize_columns=norm) as pq_fresh:
                    pushed = pq_fresh.get_sample(n_rows=n)
                with ParquetReader(pq_path, normalize_columns=norm) as pq_full:
                    full = pq_full.to_dataframe()
                assert pushed.equals(full.head(n))
                assert pushed.dtypes == full.dtypes
                assert pushed.columns == full.columns

        # Export round-trip parity for ExcelWriter & ParquetWriter
        with ExcelWriter(xl_path) as ew:
            out_pq = tmp_path / "from_xl.parquet"
            ew.write_parquet(str(out_pq))
            assert pl.read_parquet(out_pq).equals(source_df)

        with ParquetWriter(pq_path) as pw:
            out_xl = tmp_path / "from_pq.xlsx"
            pw.write_excel(str(out_xl))
            assert pl.read_excel(out_xl).equals(source_df)

    def test_capped_lines_exact_parity_with_naive_reference_across_boundaries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import io

        from datagrunt.core.csv_io import _compute_python as py

        cap = 32
        monkeypatch.setattr(py, "MAX_LINE_CHARS", cap)

        cases = [
            "",
            "short\n",
            "no_newline",
            "a" * (cap - 1) + "\nnext\n",
            "a" * cap + "\nnext\n",
            "a" * (cap + 1) + "\nnext\n",
            "a" * (cap * 5 + 7) + "\nsecond\n" + "é" * (cap + 10) + "\nthird",
            "line1\r\n" + "b" * (cap + 5) + "\r\nline3\r\n",
            "only_overlong_" + ("z" * (cap * 4)),
        ]
        for text in cases:
            expected = [line if len(line) <= cap else line[:cap] for line in io.StringIO(text, newline=None)]
            actual = list(py._capped_lines(io.StringIO(text, newline=None)))
            assert actual == expected, f"Mismatch on case {text[:40]!r}"

    def test_cli_non_ansi_output_parity(self, tmp_path: Path) -> None:
        import io
        import json

        from datagrunt.cli import main

        csv_p = tmp_path / "legit.csv"
        csv_p.write_text("Name,City,Amount\nRenée,München,12.5\nJosé,São Paulo,42.0\n", encoding="utf-8")

        out_tbl = io.StringIO()
        assert main(["sample", str(csv_p), "-n", "2"], stdout=out_tbl, stderr=io.StringIO()) == 0
        tbl = out_tbl.getvalue()
        assert "Name" in tbl and "Renée" in tbl and "München" in tbl and "São Paulo" in tbl

        out_json = io.StringIO()
        assert main(["sample", str(csv_p), "--format", "json"], stdout=out_json, stderr=io.StringIO()) == 0
        payload = json.loads(out_json.getvalue())
        assert payload["columns"] == ["Name", "City", "Amount"]
        assert payload["rows"][0]["Name"] == "Renée"
        assert payload["rows"][1]["City"] == "São Paulo"

        out_ins = io.StringIO()
        assert main(["inspect", str(csv_p)], stdout=out_ins, stderr=io.StringIO()) == 0
        ins_text = out_ins.getvalue()
        assert "Format:    csv" in ins_text
        assert "Delimiter: ','" in ins_text
        assert "Columns (3): Name, City, Amount" in ins_text
