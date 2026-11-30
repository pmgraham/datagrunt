"""Deterministic end-to-end tool tests across CSV, Excel, Parquet, and PDF."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
import xlsxwriter
from pdf_tests.builders import PageSpec, TextRun, build_pdf

from datagrunt.mcp import tools
from datagrunt.mcp.config import MCPServerConfig
from datagrunt.mcp.exceptions import DatagruntMCPError, WriteDisabledError
from datagrunt.mcp.sandbox import PathSandbox
from datagrunt.pdf.corpus import extract_corpus


@pytest.fixture
def sample_workspace(tmp_path: Path) -> tuple[Path, Path]:
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    data_dir.mkdir()
    out_dir.mkdir()

    # CSV (semicolon-delimited with spaces in headers)
    (data_dir / "sales.csv").write_text(
        "Order ID;Customer Name;Amount\n1;Alice;100.5\n2;Bob;250.0\n3;Carol;75.25\n",
        encoding="utf-8",
    )
    (data_dir / "empty.csv").write_text("", encoding="utf-8")

    # Multi-sheet Excel workbook
    xlsx_path = data_dir / "book.xlsx"
    wb = xlsxwriter.Workbook(str(xlsx_path))
    ws1 = wb.add_worksheet("Summary")
    ws1.write_row(0, 0, ["Region", "Total Sales"])
    ws1.write_row(1, 0, ["North", 1200])
    ws1.write_row(2, 0, ["South", 850])
    ws2 = wb.add_worksheet("Details")
    ws2.write_row(0, 0, ["Item Code", "Qty"])
    ws2.write_row(1, 0, ["A1", 10])
    wb.close()

    # Parquet file
    pl.DataFrame({"User ID": [10, 20, 30], "Score": [91.5, 88.0, 95.25]}).write_parquet(data_dir / "metrics.parquet")

    # Multi-page PDF with heading, paragraph, key-value, and hidden text
    build_pdf(
        data_dir / "report.pdf",
        pages=[
            PageSpec(
                items=(
                    TextRun(text="Quarterly Report", x=72, y=72, font="Helvetica-Bold", size=18),
                    TextRun(text="Status: Final", x=72, y=110, size=11),
                    TextRun(text="Revenue grew steadily across all regions.", x=72, y=140, size=11),
                    TextRun(text="secret white text", x=72, y=180, size=11, rgb=(1.0, 1.0, 1.0)),
                )
            ),
            PageSpec(
                items=(
                    TextRun(text="Appendix", x=72, y=72, font="Helvetica-Bold", size=18),
                    TextRun(text="Second page notes and figures.", x=72, y=110, size=11),
                )
            ),
        ],
    )

    return data_dir, out_dir


class TestTabularTools:
    def test_inspect_sample_and_query_csv(self, sample_workspace: tuple[Path, Path]) -> None:
        data_dir, _ = sample_workspace
        cfg = MCPServerConfig(roots=(data_dir,), max_rows=50)
        sb = PathSandbox(cfg)

        info = tools.inspect_file(cfg, sb, "sales.csv")
        assert info["format"] == "csv"
        assert info["delimiter"] == ";"
        assert info["columns"] == ["Order ID", "Customer Name", "Amount"]
        assert info["columns_normalized"] == ["order_id", "customer_name", "amount"]
        assert info["row_count"] == 3
        assert info["sql_alias"] == "data"

        empty_info = tools.inspect_file(cfg, sb, "empty.csv")
        assert empty_info["is_empty"] is True
        assert empty_info["row_count"] == 0

        sample = tools.read_sample(cfg, sb, "sales.csv", n_rows=2, normalize_columns=True)
        assert sample["columns"] == ["order_id", "customer_name", "amount"]
        assert sample["row_count"] == 2
        assert sample["truncated"] is True

        paged = tools.read_sample(
            cfg,
            sb,
            "sales.csv",
            n_rows=5,
            offset=1,
            columns=["customer_name", "amount"],
            normalize_columns=True,
        )
        assert paged["offset"] == 1
        assert paged["row_count"] == 2
        assert paged["truncated"] is False
        assert paged["rows"][0]["customer_name"] == "Bob"

        empty_sample = tools.read_sample(cfg, sb, "empty.csv")
        assert empty_sample["rows"] == []

        queried = tools.query_file(
            cfg,
            sb,
            "sales.csv",
            "SELECT customer_name, CAST(amount AS DOUBLE) AS amt FROM data ORDER BY amt DESC",
            normalize_columns=True,
        )
        assert queried["row_count"] == 3
        assert queried["rows"][0]["customer_name"] == "Bob"

        with pytest.raises(ValueError, match="not found"):
            tools.read_sample(cfg, sb, "sales.csv", columns=["missing_col"])

    def test_inspect_sample_and_query_excel(self, sample_workspace: tuple[Path, Path]) -> None:
        data_dir, _ = sample_workspace
        cfg = MCPServerConfig(roots=(data_dir,))
        sb = PathSandbox(cfg)

        info = tools.inspect_file(cfg, sb, "book.xlsx", sheet="Details")
        assert info["format"] == "excel"
        assert info["sheets"] == ["Summary", "Details"]
        assert info["selected_sheet"] == "Details"
        assert info["columns"] == ["Item Code", "Qty"]
        assert info["columns_normalized"] == ["item_code", "qty"]
        assert info["row_count"] == 1

        sample = tools.read_sample(cfg, sb, "book.xlsx", sheet="Summary", normalize_columns=True)
        assert sample["row_count"] == 2
        assert sample["rows"][0]["region"] == "North"

        queried = tools.query_file(
            cfg,
            sb,
            "book.xlsx",
            "SELECT SUM(total_sales) AS total FROM data",
            sheet="Summary",
            normalize_columns=True,
        )
        assert queried["rows"] == [{"total": 2050}]

    def test_inspect_sample_and_query_parquet(self, sample_workspace: tuple[Path, Path]) -> None:
        data_dir, _ = sample_workspace
        cfg = MCPServerConfig(roots=(data_dir,))
        sb = PathSandbox(cfg)

        info = tools.inspect_file(cfg, sb, "metrics.parquet")
        assert info["format"] == "parquet"
        assert info["columns"] == ["User ID", "Score"]
        assert info["columns_normalized"] == ["user_id", "score"]
        assert info["row_count"] == 3
        assert info["num_row_groups"] >= 1

        sample = tools.read_sample(cfg, sb, "metrics.parquet", n_rows=2, offset=1, normalize_columns=True)
        assert sample["row_count"] == 2
        assert sample["rows"][0]["user_id"] == 20

        queried = tools.query_file(
            cfg,
            sb,
            "metrics.parquet",
            "SELECT user_id FROM data WHERE score > 90 ORDER BY user_id",
            normalize_columns=True,
        )
        assert queried["rows"] == [{"user_id": 10}, {"user_id": 30}]

    def test_convert_file_gated_and_exports_all_formats(self, sample_workspace: tuple[Path, Path]) -> None:
        data_dir, out_dir = sample_workspace

        ro_cfg = MCPServerConfig(roots=(data_dir,))
        with pytest.raises(WriteDisabledError):
            tools.convert_file(ro_cfg, PathSandbox(ro_cfg), "sales.csv", "out.parquet", "parquet")

        rw_cfg = MCPServerConfig(roots=(data_dir,), allow_writes=True, output_dir=out_dir)
        sb = PathSandbox(rw_cfg)

        for fmt, ext in [
            ("csv", "csv"),
            ("excel", "xlsx"),
            ("json", "json"),
            ("jsonl", "jsonl"),
            ("parquet", "parquet"),
        ]:
            res = tools.convert_file(rw_cfg, sb, "sales.csv", f"from_csv.{ext}", fmt, normalize_columns=True)
            assert res["output_format"] == fmt
            assert (out_dir / f"from_csv.{ext}").is_file()

        res_xl = tools.convert_file(rw_cfg, sb, "book.xlsx", "from_xl.parquet", "parquet", sheet="Summary")
        assert res_xl["source_format"] == "excel"
        assert (out_dir / "from_xl.parquet").is_file()
        for fmt, ext in [("csv", "csv"), ("excel", "xlsx"), ("json", "json"), ("jsonl", "jsonl")]:
            tools.convert_file(rw_cfg, sb, "book.xlsx", f"from_xl.{ext}", fmt, sheet="Summary")
            assert (out_dir / f"from_xl.{ext}").is_file()

        res_pq = tools.convert_file(rw_cfg, sb, "metrics.parquet", "from_pq.json", "json")
        assert res_pq["source_format"] == "parquet"
        assert (out_dir / "from_pq.json").is_file()

        # Empty Excel and Parquet files handled cleanly.
        (data_dir / "empty.xlsx").write_bytes(b"")
        (data_dir / "empty.parquet").write_bytes(b"")
        assert tools.inspect_file(rw_cfg, sb, "empty.xlsx")["is_empty"] is True
        assert tools.read_sample(rw_cfg, sb, "empty.xlsx")["rows"] == []
        assert tools.inspect_file(rw_cfg, sb, "empty.parquet")["is_empty"] is True
        assert tools.read_sample(rw_cfg, sb, "empty.parquet")["rows"] == []

        # Unsupported extension raises DatagruntMCPError.
        (data_dir / "notes.txt").write_text("hello", encoding="utf-8")
        with pytest.raises(DatagruntMCPError, match="Unsupported file format"):
            tools.inspect_file(rw_cfg, sb, "notes.txt")
        with pytest.raises(DatagruntMCPError, match="Unsupported file format"):
            tools.query_file(rw_cfg, sb, "notes.txt", "SELECT 1")

        with pytest.raises(ValueError, match="output_format"):
            tools.convert_file(rw_cfg, sb, "sales.csv", "x.xml", "xml")
        with pytest.raises(DatagruntMCPError, match="must end with"):
            tools.convert_file(rw_cfg, sb, "sales.csv", "conftest.py", "csv")
        with pytest.raises(DatagruntMCPError, match="already exists"):
            tools.convert_file(rw_cfg, sb, "sales.csv", "from_csv.csv", "csv", overwrite=False)
        # Replacing an existing file succeeds with explicit overwrite=True.
        tools.convert_file(rw_cfg, sb, "sales.csv", "from_csv.csv", "csv", overwrite=True)

        # In-place source overwrite refused even when overwrite=True.
        same_root_cfg = MCPServerConfig(roots=(data_dir,), allow_writes=True)
        with pytest.raises(DatagruntMCPError, match="source input file"):
            tools.convert_file(
                same_root_cfg, PathSandbox(same_root_cfg), "sales.csv", "sales.csv", "csv", overwrite=True
            )

        # all_sheets=True validates every per-sheet target (blocking pre-planted symlinks & collisions).
        outside_file = out_dir.parent / "outside_target.csv"
        outside_file.write_text("original\n")
        (out_dir / "multi_Summary.csv").symlink_to(outside_file)
        with pytest.raises(DatagruntMCPError, match="symlink"):
            tools.convert_file(rw_cfg, sb, "book.xlsx", "multi.csv", "csv", all_sheets=True)
        assert outside_file.read_text() == "original\n"

        res_all = tools.convert_file(rw_cfg, sb, "book.xlsx", "all_sheets_out.csv", "csv", all_sheets=True)
        assert sorted(res_all["output_paths"]) == ["all_sheets_out_Details.csv", "all_sheets_out_Summary.csv"]

        # Duplicate sanitized Excel sheet names fail closed.
        dup_wb = xlsxwriter.Workbook(str(data_dir / "dup_sheets.xlsx"))
        dup_wb.add_worksheet("a b").write_row(0, 0, ["x"])
        dup_wb.add_worksheet("a_b").write_row(0, 0, ["y"])
        dup_wb.close()
        with pytest.raises(DatagruntMCPError, match="same output filename"):
            tools.convert_file(rw_cfg, sb, "dup_sheets.xlsx", "dup.csv", "csv", all_sheets=True)

        with pytest.raises(DatagruntMCPError, match="supports CSV, Excel, and Parquet"):
            tools.convert_file(rw_cfg, sb, "report.pdf", "x.csv", "csv")

        # Uncompressed decompression-bomb check blocks oversized Parquet & XLSX payloads.
        tiny_budget_cfg = MCPServerConfig(roots=(data_dir,), max_file_bytes=1024)
        pl.DataFrame({"c": ["x" * 100] * 200}).write_parquet(data_dir / "compressed_big.parquet")
        assert (data_dir / "compressed_big.parquet").stat().st_size <= 2048
        # Ensure compressed file passes stat check if needed or directly invoke budget check.
        with pytest.raises(DatagruntMCPError, match="Uncompressed Parquet size"):
            tools._check_uncompressed_budget(data_dir / "compressed_big.parquet", "parquet", tiny_budget_cfg)
        with pytest.raises(DatagruntMCPError, match="Uncompressed Excel archive size"):
            tools._check_uncompressed_budget(data_dir / "book.xlsx", "excel", tiny_budget_cfg)


class TestPDFTools:
    def test_pdf_inspect_markdown_elements_query_export_and_corpus(self, sample_workspace: tuple[Path, Path]) -> None:
        data_dir, out_dir = sample_workspace
        cfg = MCPServerConfig(roots=(data_dir,), allow_writes=True, output_dir=out_dir, pdf_sandbox=False)
        sb = PathSandbox(cfg)

        info = tools.inspect_file(cfg, sb, "report.pdf", pdf_ocr="never")
        assert info["format"] == "pdf"
        assert info["page_count"] == 2
        assert info["element_counts"]["total"] >= 3
        assert info["hidden_element_count"] >= 1
        assert info["sql_alias"] == "data"

        md_all = tools.pdf_to_markdown(cfg, sb, "report.pdf", ocr="never")
        assert md_all["total_pages"] == 2
        assert "Quarterly Report" in md_all["markdown"]
        assert "Appendix" in md_all["markdown"]
        assert "secret white text" not in md_all["markdown"]

        md_hidden = tools.pdf_to_markdown(cfg, sb, "report.pdf", include_hidden=True, ocr="never")
        assert "secret white text" in md_hidden["markdown"]

        md_p2 = tools.pdf_to_markdown(cfg, sb, "report.pdf", page_start=2, page_end=2, ocr="never", max_chars=25)
        assert md_p2["page_start"] == 2
        assert md_p2["page_end"] == 2
        assert md_p2["truncated"] is True
        assert md_p2["char_count"] == 25

        elements = tools.pdf_extract_elements(cfg, sb, "report.pdf", page_start=1, page_end=1, ocr="never")
        assert elements["count"] >= 1
        assert all(el["page_number"] == 1 for el in elements["elements"])

        headings = tools.pdf_extract_elements(cfg, sb, "report.pdf", kind="heading", ocr="never")
        assert all(el["kind"] == "heading" for el in headings["elements"])

        queried = tools.query_file(
            cfg,
            sb,
            "report.pdf",
            "SELECT page_number, kind, text FROM data WHERE page_number = 2",
            pdf_ocr="never",
        )
        assert queried["format"] == "pdf"
        assert queried["row_count"] >= 1

        # Export all supported PDF formats including a verified v5 bundle.
        for fmt, target in [
            ("json", "out.json"),
            ("jsonl", "out.jsonl"),
            ("markdown", "out.md"),
            ("parquet", "out.parquet"),
            ("csv", "out.csv"),
            ("bundle", "report_bundle"),
        ]:
            exported = tools.pdf_export(cfg, sb, "report.pdf", target, fmt, ocr="never")
            assert exported["output_format"] == fmt
            assert (out_dir / target).exists()

        # Inspect the exported verified bundle cleanly via the same tools, and export from bundle.
        cfg_bundle = MCPServerConfig(roots=(out_dir,), allow_writes=True, output_dir=out_dir, pdf_sandbox=False)
        sb_bundle = PathSandbox(cfg_bundle)
        bundle_info = tools.inspect_file(cfg_bundle, sb_bundle, "report_bundle")
        assert bundle_info["format"] == "pdf_bundle"
        assert bundle_info["page_count"] == 2
        from_bundle = tools.pdf_export(cfg_bundle, sb_bundle, "report_bundle", "from_bundle.md", "markdown")
        assert from_bundle["output_format"] == "markdown"
        assert (out_dir / "from_bundle.md").is_file()
        with pytest.raises(DatagruntMCPError, match="directory|PDF file"):
            tools.pdf_export(cfg_bundle, sb_bundle, "report_bundle", "nested_bundle", "bundle")
        with pytest.raises(DatagruntMCPError, match="bundle export requires a PDF file"):
            tools.pdf_export(cfg_bundle, sb_bundle, "out.csv", "nested_bundle", "bundle")

        # Exercise element serialization for Table, BulletList, and Figure directly.
        from datagrunt.pdf.elements import BBox, BulletList, Figure, KeyValue, Table

        box = BBox(x0=0.0, y0=0.0, x1=100.0, y1=50.0)
        tbl_el = Table(
            element_id="p0001_e001",
            page_number=1,
            reading_order=1,
            bbox=box,
            headers=("ColA", "ColB"),
            rows=(("1", "2"),),
            extraction_method="lattice",
        )
        list_el = BulletList(
            element_id="p0001_e002",
            page_number=1,
            reading_order=2,
            bbox=box,
            items=("first", "second"),
            ordered=False,
        )
        fig_el = Figure(
            element_id="p0001_e003",
            page_number=1,
            reading_order=3,
            bbox=box,
            sha256="a" * 64,
            width_px=100,
            height_px=50,
            caption="Chart",
        )
        kv_el = KeyValue(
            element_id="p0001_e004",
            page_number=1,
            reading_order=4,
            bbox=box,
            key="Status",
            value="Final",
        )
        assert tools._element_kind_name(tbl_el) == "table"
        assert tools._element_kind_name(list_el) == "list"
        assert tools._element_kind_name(fig_el) == "figure"
        assert tools._element_kind_name(kv_el) == "key_value"
        assert tools._serialize_pdf_element(tbl_el, route="digital")["headers"] == ["ColA", "ColB"]
        assert tools._serialize_pdf_element(list_el, route="digital")["items"] == ["first", "second"]
        assert tools._serialize_pdf_element(fig_el, route="digital")["caption"] == "Chart"
        assert tools._serialize_pdf_element(kv_el, route="digital")["key"] == "Status"

        # Corpus inspection (via extract_corpus).
        corpus_out = out_dir / "corpus"
        extract_corpus([data_dir / "report.pdf"], corpus_out, ocr="never", sandbox=False)
        corpus_summary = tools.pdf_inspect_corpus(cfg_bundle, sb_bundle, "corpus")
        assert corpus_summary["entry_count"] == 1
        assert corpus_summary["failure_count"] == 0
        assert corpus_summary["entries"][0]["page_count"] == 2
        with pytest.raises(DatagruntMCPError, match="corpus_dir must be a directory"):
            tools.pdf_inspect_corpus(cfg_bundle, sb_bundle, "out.json")

    def test_pdf_error_and_disabled_guards(self, sample_workspace: tuple[Path, Path]) -> None:
        data_dir, out_dir = sample_workspace
        disabled_cfg = MCPServerConfig(roots=(data_dir,), enable_pdf=False)
        sb_disabled = PathSandbox(disabled_cfg)

        with pytest.raises(DatagruntMCPError, match="disabled"):
            tools.inspect_file(disabled_cfg, sb_disabled, "report.pdf")
        with pytest.raises(DatagruntMCPError, match="disabled"):
            tools.pdf_to_markdown(disabled_cfg, sb_disabled, "report.pdf")

        cfg = MCPServerConfig(roots=(data_dir,), allow_writes=True, output_dir=out_dir, pdf_sandbox=False)
        sb = PathSandbox(cfg)
        with pytest.raises(DatagruntMCPError, match="read_sample supports CSV, Excel, and Parquet"):
            tools.read_sample(cfg, sb, "report.pdf")
        with pytest.raises(ValueError, match="ocr must be one of"):
            tools.pdf_to_markdown(cfg, sb, "report.pdf", ocr="invalid")
        with pytest.raises(ValueError, match="kind must be one of"):
            tools.pdf_extract_elements(cfg, sb, "report.pdf", kind="bogus")
        with pytest.raises(ValueError, match="page_start"):
            tools.pdf_to_markdown(cfg, sb, "report.pdf", page_start=3, page_end=1, ocr="never")
        with pytest.raises(DatagruntMCPError, match="requires a PDF"):
            tools.pdf_to_markdown(cfg, sb, "sales.csv")
        with pytest.raises(ValueError, match="output_format"):
            tools.pdf_export(cfg, sb, "report.pdf", "x.doc", "docx")
