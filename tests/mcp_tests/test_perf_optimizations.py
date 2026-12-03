"""Tests for Issue #532 MCP & CLI performance optimizations (dtypes, caching, lazy imports)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from datagrunt.mcp import _cache, tools
from datagrunt.mcp.config import MCPServerConfig
from datagrunt.mcp.sandbox import PathSandbox


class _FakeArrow:
    """Minimal object exposing ``nbytes`` for bounded Arrow cache unit tests."""

    def __init__(self, nbytes: int, tag: str = "") -> None:
        self.nbytes = nbytes
        self.tag = tag


def test_inspect_csv_includes_varchar_dtypes_and_sql_note(tmp_path: Path) -> None:
    csv_path = tmp_path / "orders.csv"
    csv_path.write_text("# comment\norder_id;amount;region\n1;12.50;East\n2;30.00;West\n", encoding="utf-8")
    empty_path = tmp_path / "empty.csv"
    empty_path.write_text("", encoding="utf-8")

    cfg = MCPServerConfig(roots=(tmp_path,))
    sb = PathSandbox(cfg)

    info = tools.inspect_file(cfg, sb, "orders.csv")
    assert info["format"] == "csv"
    assert info["delimiter"] == ";"
    assert info["columns"] == ["order_id", "amount", "region"]
    assert info["dtypes"] == {"order_id": "VARCHAR", "amount": "VARCHAR", "region": "VARCHAR"}
    assert "VARCHAR" in info["sql_note"]
    assert "TRY_CAST" in info["sql_note"]

    empty_info = tools.inspect_file(cfg, sb, "empty.csv")
    assert empty_info["is_empty"] is True
    assert empty_info["dtypes"] == {}
    assert "TRY_CAST" in empty_info["sql_note"]


def test_mcp_server_instructions_and_query_description_note_csv_varchar() -> None:
    from datagrunt.mcp import server as mcp_server

    assert "VARCHAR" in mcp_server._SERVER_INSTRUCTIONS
    assert "TRY_CAST" in mcp_server._SERVER_INSTRUCTIONS

    srv = mcp_server.create_server(MCPServerConfig())
    query_tool = srv._tool_manager.get_tool("query_file")
    assert query_tool is not None
    assert "VARCHAR" in (query_tool.description or "")
    assert "TRY_CAST" in (query_tool.description or "")


def test_bounded_arrow_and_pdf_cache_eviction_and_caps(tmp_path: Path) -> None:
    _cache.clear_caches()
    try:
        assert _cache.sheet_cache_key(None) == "none"
        assert _cache.sheet_cache_key(0) == "int:0"
        assert _cache.sheet_cache_key("0") == "str:0"
        assert _cache.sheet_cache_key(True) == "bool:True"
        assert _cache.file_fingerprint(tmp_path / "does_not_exist.csv") is None

        fp = (("", 1, 10, 1, False),)

        # Single table exceeding MAX_ARROW_ENTRY_BYTES bypasses cache
        huge_key = ("/huge.csv", fp, "csv", "none", False, False, "", False)
        assert _cache.put_arrow_table(huge_key, "tbl_huge", _FakeArrow(_cache.MAX_ARROW_ENTRY_BYTES + 1)) is False
        assert _cache.get_arrow_table(huge_key) is None
        assert _cache.cache_stats()["arrow_entries"] == 0

        # Byte-cap eviction keeps total bytes <= MAX_ARROW_TOTAL_BYTES
        chunk = 25 * 1024 * 1024  # 25 MiB -> max 2 fit inside 64 MiB
        for i in range(4):
            k = (f"/f{i}.csv", fp, "csv", "none", False, False, "", False)
            assert _cache.put_arrow_table(k, f"tbl_{i}", _FakeArrow(chunk, f"t{i}")) is True
        stats = _cache.cache_stats()
        assert stats["arrow_entries"] == 2
        assert stats["arrow_bytes"] == 2 * chunk
        assert _cache.get_arrow_table(("/f0.csv", fp, "csv", "none", False, False, "", False)) is None
        assert _cache.get_arrow_table(("/f2.csv", fp, "csv", "none", False, False, "", False)) is not None
        assert _cache.get_arrow_table(("/f3.csv", fp, "csv", "none", False, False, "", False)) is not None

        # Replacing an existing key updates byte total accurately
        k3 = ("/f3.csv", fp, "csv", "none", False, False, "", False)
        assert _cache.put_arrow_table(k3, "tbl_3", _FakeArrow(1024, "small")) is True
        assert _cache.cache_stats()["arrow_bytes"] == chunk + 1024

        # Entry-count eviction respects MAX_ARROW_ENTRIES
        _cache.clear_caches()
        for i in range(_cache.MAX_ARROW_ENTRIES + 5):
            k = (f"/small{i}.csv", fp, "csv", "none", False, False, "", False)
            assert _cache.put_arrow_table(k, f"tbl_{i}", _FakeArrow(64)) is True
        assert _cache.cache_stats()["arrow_entries"] == _cache.MAX_ARROW_ENTRIES

        # PDF LRU cache enforces entry count AND byte caps
        class _SizedDoc:
            def __init__(self, size: int) -> None:
                self._estimated_cache_bytes = size

        assert (
            _cache.put_pdf_document(("/huge.pdf", fp, "auto", True), _SizedDoc(_cache.MAX_PDF_ENTRY_BYTES + 1), "t")
            is False
        )
        assert _cache.cache_stats()["pdf_entries"] == 0

        big_pdf = 12 * 1024 * 1024  # 12 MiB -> max 2 fit inside 32 MiB
        for i in range(4):
            assert _cache.put_pdf_document((f"/big{i}.pdf", fp, "auto", True), _SizedDoc(big_pdf), f"tb_{i}") is True
        assert _cache.cache_stats()["pdf_entries"] == 2
        assert _cache.cache_stats()["pdf_bytes"] == 2 * big_pdf

        _cache.clear_caches()
        for i in range(_cache.MAX_PDF_ENTRIES + 2):
            pk = (f"/doc{i}.pdf", fp, "auto", True)
            assert _cache.put_pdf_document(pk, {"doc": i}, f"tbl_{i}") is True
        assert _cache.cache_stats()["pdf_entries"] == _cache.MAX_PDF_ENTRIES
        assert _cache.get_pdf_document(("/doc0.pdf", fp, "auto", True)) is None
        assert _cache.get_pdf_document((f"/doc{_cache.MAX_PDF_ENTRIES + 1}.pdf", fp, "auto", True)) is not None
        # Updating existing PDF key replaces in place without growing
        pk_last = (f"/doc{_cache.MAX_PDF_ENTRIES + 1}.pdf", fp, "auto", True)
        _cache.put_pdf_document(pk_last, {"doc": "updated"}, "tbl_updated")
        assert _cache.cache_stats()["pdf_entries"] == _cache.MAX_PDF_ENTRIES
        assert _cache.get_pdf_document(pk_last) == ({"doc": "updated"}, "tbl_updated")
    finally:
        _cache.clear_caches()


def test_query_file_caches_arrow_and_invalidates_on_file_edit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _cache.clear_caches()
    try:
        csv_path = tmp_path / "sales.csv"
        csv_path.write_text("region,amount\nEast,10\nWest,20\n", encoding="utf-8")

        cfg = MCPServerConfig(roots=(tmp_path,))
        sb = PathSandbox(cfg)

        from datagrunt import CSVReader

        orig_to_arrow = CSVReader.to_arrow_table
        calls = 0

        def counting_to_arrow(self: CSVReader):
            nonlocal calls
            calls += 1
            return orig_to_arrow(self)

        monkeypatch.setattr(CSVReader, "to_arrow_table", counting_to_arrow)

        r1 = tools.query_file(cfg, sb, "sales.csv", "SELECT SUM(TRY_CAST(amount AS DOUBLE)) AS total FROM data")
        r2 = tools.query_file(cfg, sb, "sales.csv", "SELECT COUNT(*) AS n FROM data")
        assert r1["rows"][0]["total"] == 30.0
        assert r2["rows"][0]["n"] == 2
        assert calls == 1  # second SQL query reused cached Arrow table

        # Modify file (different size & mtime_ns) -> cache must miss and return updated total
        csv_path.write_text("region,amount\nEast,10\nWest,20\nNorth,70\n", encoding="utf-8")
        r3 = tools.query_file(cfg, sb, "sales.csv", "SELECT SUM(TRY_CAST(amount AS DOUBLE)) AS total FROM data")
        assert r3["rows"][0]["total"] == 100.0
        assert calls == 2
    finally:
        _cache.clear_caches()


def test_pdf_cache_reuses_document_across_tools_and_isolates_sandbox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("pypdfium2")
    _cache.clear_caches()
    try:
        from pdf_tests.builders import PageSpec, TextRun, build_pdf

        pdf_path = tmp_path / "brief.pdf"
        build_pdf(
            pdf_path,
            pages=[
                PageSpec(
                    items=(
                        TextRun(text="Quarterly Report", x=72, y=72, font="Helvetica-Bold", size=18),
                        TextRun(text="Revenue grew steadily.", x=72, y=120, size=11),
                    )
                ),
                PageSpec(items=(TextRun(text="Appendix", x=72, y=72, font="Helvetica-Bold", size=16),)),
            ],
        )

        import datagrunt.pdf.reader as pdf_reader_mod

        orig_read = pdf_reader_mod._read
        extract_calls = 0

        def counting_read(source, options):
            nonlocal extract_calls
            extract_calls += 1
            return orig_read(source, options)

        monkeypatch.setattr(pdf_reader_mod, "_read", counting_read)

        cfg_inproc = MCPServerConfig(roots=(tmp_path,), pdf_sandbox=False)
        sb = PathSandbox(cfg_inproc)

        info = tools.inspect_file(cfg_inproc, sb, "brief.pdf", pdf_ocr="never")
        md = tools.pdf_to_markdown(cfg_inproc, sb, "brief.pdf", ocr="never")
        els = tools.pdf_extract_elements(cfg_inproc, sb, "brief.pdf", ocr="never")
        sql = tools.query_file(cfg_inproc, sb, "brief.pdf", "SELECT COUNT(*) AS n FROM data", pdf_ocr="never")

        assert info["page_count"] == 2
        assert "Quarterly Report" in md["markdown"]
        assert els["count"] >= 1
        assert sql["rows"][0]["n"] >= 1
        assert extract_calls == 1  # single extraction served all 4 PDF tools

        # Different pdf_sandbox policy must NOT reuse the unsandboxed cache entry
        cfg_sandbox = MCPServerConfig(roots=(tmp_path,), pdf_sandbox=True)
        fp = _cache.file_fingerprint(pdf_path)
        assert fp is not None
        assert _cache.get_pdf_document((str(pdf_path.resolve()), fp, "never", False)) is not None
        assert _cache.get_pdf_document((str(pdf_path.resolve()), fp, "never", True)) is None
        assert cfg_sandbox.pdf_sandbox is True

        # Real PDF bundle: editing nested json/document.json MUST invalidate cache and fail closed!
        from datagrunt import PDFWriter
        from datagrunt.pdf.exceptions import BundleCorruptError

        bundle_dir = tmp_path / "verified_bundle"
        PDFWriter(pdf_path, ocr="never", sandbox=False).write_bundle(bundle_dir)
        md_b1 = tools.pdf_to_markdown(cfg_inproc, sb, "verified_bundle", ocr="never")
        assert "Quarterly Report" in md_b1["markdown"]

        nested_doc = bundle_dir / "json" / "document.json"
        raw_bytes = nested_doc.read_bytes()
        nested_doc.write_bytes(raw_bytes.replace(b"Quarterly Report", b"Tampered  Report"))

        with pytest.raises((BundleCorruptError, ValueError)):
            tools.pdf_to_markdown(cfg_inproc, sb, "verified_bundle", ocr="never")

        # Symlink inside directory causes fingerprint to return None (fail-closed cache bypass)
        sym_dir = tmp_path / "sym_bundle"
        sym_dir.mkdir()
        (sym_dir / "link.txt").symlink_to(pdf_path)
        assert _cache.file_fingerprint(sym_dir) is None
    finally:
        _cache.clear_caches()


def test_lazy_imports_skip_duckdb_and_pyarrow_on_csv_inspect(tmp_path: Path) -> None:
    """Fresh Python process running ``datagrunt inspect <csv>`` imports zero duckdb or pyarrow."""
    csv_path = tmp_path / "sample.csv"
    csv_path.write_text("a;b\n1;2\n3;4\n", encoding="utf-8")

    probe = (
        "import io, json, sys; "
        "from datagrunt.cli import main; "
        "out = io.StringIO(); "
        f"rc = main(['inspect', {str(csv_path)!r}, '--json'], stdout=out, stderr=io.StringIO()); "
        "data = json.loads(out.getvalue()); "
        "print(json.dumps({"
        "'rc': rc, "
        "'dtypes': data['dtypes'], "
        "'duckdb_loaded': 'duckdb' in sys.modules, "
        "'pyarrow_loaded': 'pyarrow' in sys.modules"
        "}))"
    )
    proc = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=True)
    payload = json.loads(proc.stdout.strip())
    assert payload["rc"] == 0
    assert payload["dtypes"] == {"a": "VARCHAR", "b": "VARCHAR"}
    assert payload["duckdb_loaded"] is False
    assert payload["pyarrow_loaded"] is False

    # Importing datagrunt.mcp.tools and datagrunt.core.csv_io.csvcomponents alone stays lightweight too
    probe_mod = (
        "import json, sys; "
        "import datagrunt.mcp.tools; "
        "import datagrunt.core.csv_io.csvcomponents; "
        "print(json.dumps({"
        "'duckdb': 'duckdb' in sys.modules, "
        "'pyarrow': 'pyarrow' in sys.modules, "
        "'polars': 'polars' in sys.modules"
        "}))"
    )
    proc2 = subprocess.run([sys.executable, "-c", probe_mod], capture_output=True, text=True, check=True)
    loaded = json.loads(proc2.stdout.strip())
    assert loaded == {"duckdb": False, "pyarrow": False, "polars": False}
