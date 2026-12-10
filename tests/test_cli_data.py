"""Tests for the unified ``datagrunt`` CLI core data subcommands (#529)."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from pydantic import BaseModel

from datagrunt import _cli_data as cli_data
from datagrunt._llm import _vertex_auth as vertex_auth
from datagrunt.cli import main


def _make_csv(tmp_path: Path) -> Path:
    p = tmp_path / "sales.csv"
    p.write_text("# comment\nRegion;Units;Price\nnorth;10;12.5\nsouth;20;5.0\neast;5;10.0\n", encoding="utf-8")
    return p


def _make_excel(tmp_path: Path) -> Path:
    p = tmp_path / "book.xlsx"
    import xlsxwriter

    wb = xlsxwriter.Workbook(str(p))
    ws1 = wb.add_worksheet("First")
    ws1.write_row(0, 0, ["id", "val"])
    ws1.write_row(1, 0, [1, "a"])
    ws2 = wb.add_worksheet("Second")
    ws2.write_row(0, 0, ["k", "n"])
    ws2.write_row(1, 0, ["x", 42])
    wb.close()
    return p


def _make_parquet(tmp_path: Path) -> Path:
    p = tmp_path / "items.parquet"
    pl.DataFrame({"sku": ["A1", "B2"], "qty": [3, 7]}).write_parquet(p)
    return p


def _make_pdf(tmp_path: Path) -> Path:
    from reportlab.lib.pagesizes import letter
    from reportlab.pdfgen import canvas

    p = tmp_path / "memo.pdf"
    c = canvas.Canvas(str(p), pagesize=letter)
    c.setFont("Helvetica-Bold", 16)
    c.drawString(72, 720, "Quarterly Summary")
    c.setFont("Helvetica", 11)
    c.drawString(72, 690, "Total revenue reached 987.5 in Q4.")
    c.showPage()
    c.save()
    return p


# ---------------------------------------------------------------------------
# inspect / sample / query / convert
# ---------------------------------------------------------------------------


def test_cli_inspect_csv_excel_parquet_and_errors(tmp_path: Path) -> None:
    csv_p = _make_csv(tmp_path)
    xlsx_p = _make_excel(tmp_path)
    pq_p = _make_parquet(tmp_path)

    out, err = io.StringIO(), io.StringIO()
    assert main(["inspect", str(csv_p)], stdout=out, stderr=err) == 0, err.getvalue()
    assert "Delimiter: ';'" in out.getvalue()
    assert "Rows:      3" in out.getvalue()

    out_json = io.StringIO()
    assert main(["inspect", str(csv_p), "--json"], stdout=out_json, stderr=err) == 0
    info = json.loads(out_json.getvalue())
    assert info["format"] == "csv"
    assert info["delimiter"] == ";"
    assert info["row_count"] == 3

    out_xl = io.StringIO()
    assert main(["inspect", str(xlsx_p), "--sheet", "1"], stdout=out_xl, stderr=err) == 0
    assert "Selected:  Second" in out_xl.getvalue()

    out_pq = io.StringIO()
    assert main(["inspect", str(pq_p), "--json"], stdout=out_pq, stderr=err) == 0
    assert json.loads(out_pq.getvalue())["row_count"] == 2

    err_miss = io.StringIO()
    assert main(["inspect", str(tmp_path / "missing.csv")], stdout=io.StringIO(), stderr=err_miss) == 1
    assert "Error:" in err_miss.getvalue()


def test_cli_sample_formats_columns_and_pagination(tmp_path: Path) -> None:
    csv_p = _make_csv(tmp_path)

    out_tbl = io.StringIO()
    assert main(["sample", str(csv_p), "-n", "2", "--normalize-columns"], stdout=out_tbl, stderr=io.StringIO()) == 0
    assert "region" in out_tbl.getvalue() and "north" in out_tbl.getvalue()

    out_jsonl = io.StringIO()
    assert (
        main(
            ["sample", str(csv_p), "-n", "1", "--offset", "1", "--columns", "Region,Units", "--format", "jsonl"],
            stdout=out_jsonl,
            stderr=io.StringIO(),
        )
        == 0
    )
    row = json.loads(out_jsonl.getvalue().strip())
    assert row["Region"] == "south"
    assert set(row.keys()) == {"Region", "Units"}

    out_csv = io.StringIO()
    assert main(["sample", str(csv_p), "-n", "2", "--format", "csv"], stdout=out_csv, stderr=io.StringIO()) == 0
    assert "Region,Units,Price" in out_csv.getvalue()

    out_json = io.StringIO()
    assert main(["sample", str(csv_p), "-n", "1", "--format", "json"], stdout=out_json, stderr=io.StringIO()) == 0
    assert len(json.loads(out_json.getvalue())["rows"]) == 1

    # Empty CSV renders cleanly
    empty_p = tmp_path / "empty.csv"
    empty_p.write_text("", encoding="utf-8")
    out_empty = io.StringIO()
    assert main(["sample", str(empty_p)], stdout=out_empty, stderr=io.StringIO()) == 0
    assert "(empty)" in out_empty.getvalue()


def test_cli_query_stdin_output_symlink_and_readonly_guard(tmp_path: Path) -> None:
    pq_p = _make_parquet(tmp_path)

    # Normal SQL + JSON format
    out = io.StringIO()
    assert (
        main(
            ["query", str(pq_p), "SELECT SUM(qty) AS total FROM data", "--format", "json"],
            stdout=out,
            stderr=io.StringIO(),
        )
        == 0
    )
    assert json.loads(out.getvalue())["rows"] == [{"total": 10}]

    # Stdin SQL ('-') + file output (-o)
    out_file = tmp_path / "result.jsonl"
    assert (
        main(
            ["query", str(pq_p), "-", "--format", "jsonl", "-o", str(out_file)],
            stdin=io.StringIO("SELECT sku FROM data ORDER BY sku"),
            stdout=io.StringIO(),
            stderr=io.StringIO(),
        )
        == 0
    )
    lines = [json.loads(line) for line in out_file.read_text(encoding="utf-8").splitlines()]
    assert lines == [{"sku": "A1"}, {"sku": "B2"}]

    # Symlink refusal on -o
    victim = tmp_path / "victim.txt"
    victim.write_text("keep", encoding="utf-8")
    link = tmp_path / "out_link.txt"
    link.symlink_to(victim)
    err_sym = io.StringIO()
    assert (
        main(
            ["query", str(pq_p), "SELECT 1", "-o", str(link)],
            stdout=io.StringIO(),
            stderr=err_sym,
        )
        == 1
    )
    assert "symlink" in err_sym.getvalue().lower()
    assert victim.read_text(encoding="utf-8") == "keep"

    # Empty SQL returns exit code 2
    err_empty = io.StringIO()
    assert main(["query", str(pq_p), "-"], stdin=io.StringIO("   "), stdout=io.StringIO(), stderr=err_empty) == 2

    # Forbidden write SQL rejected by read-only SQL guard
    err_ddl = io.StringIO()
    assert main(["query", str(pq_p), "DROP TABLE data"], stdout=io.StringIO(), stderr=err_ddl) == 1
    assert "Error:" in err_ddl.getvalue()


def test_cli_convert_formats_all_sheets_and_errors(tmp_path: Path) -> None:
    csv_p = _make_csv(tmp_path)
    out_pq = tmp_path / "out.parquet"

    out = io.StringIO()
    assert main(["convert", str(csv_p), str(out_pq), "--normalize-columns"], stdout=out, stderr=io.StringIO()) == 0
    assert out_pq.exists()
    assert "csv -> parquet" in out.getvalue()

    # Overwrite without --overwrite fails; with --overwrite + --json succeeds
    assert main(["convert", str(csv_p), str(out_pq)], stdout=io.StringIO(), stderr=io.StringIO()) == 1
    out_j = io.StringIO()
    assert main(["convert", str(csv_p), str(out_pq), "--overwrite", "--json"], stdout=out_j, stderr=io.StringIO()) == 0
    assert json.loads(out_j.getvalue())["output_format"] == "parquet"

    # convert --overwrite refuses symlink destination (never overwrites symlink target)
    victim = tmp_path / "victim.csv"
    victim.write_text("precious\n1\n", encoding="utf-8")
    sym_out = tmp_path / "link.csv"
    sym_out.symlink_to(victim)
    err_sym = io.StringIO()
    assert main(["convert", str(csv_p), str(sym_out), "--overwrite"], stdout=io.StringIO(), stderr=err_sym) == 1
    assert "symlink" in err_sym.getvalue().lower()
    assert victim.read_text(encoding="utf-8") == "precious\n1\n"

    # .tsv refuses silent comma-output inference (exit 2)
    err_tsv = io.StringIO()
    assert main(["convert", str(csv_p), str(tmp_path / "out.tsv")], stdout=io.StringIO(), stderr=err_tsv) == 2

    # Excel --all-sheets
    xl_p = _make_excel(tmp_path)
    out_multi = tmp_path / "sheets.csv"
    assert main(["convert", str(xl_p), str(out_multi), "--all-sheets"], stdout=io.StringIO(), stderr=io.StringIO()) == 0
    assert (tmp_path / "sheets_First.csv").exists()
    assert (tmp_path / "sheets_Second.csv").exists()

    # Unknown extension without --format returns exit 2
    err_ext = io.StringIO()
    assert main(["convert", str(csv_p), str(tmp_path / "out.weird")], stdout=io.StringIO(), stderr=err_ext) == 2
    assert "infer output format" in err_ext.getvalue()


# ---------------------------------------------------------------------------
# pdf subcommands
# ---------------------------------------------------------------------------


def test_cli_pdf_markdown_elements_export_and_corpus(tmp_path: Path) -> None:
    pdf_p = _make_pdf(tmp_path)

    # inspect PDF
    out_ins = io.StringIO()
    assert main(["inspect", str(pdf_p)], stdout=out_ins, stderr=io.StringIO()) == 0
    assert "Pages:     1" in out_ins.getvalue()

    # pdf markdown
    out_md = io.StringIO()
    assert main(["pdf", "markdown", str(pdf_p)], stdout=out_md, stderr=io.StringIO()) == 0
    assert "Quarterly Summary" in out_md.getvalue()

    # pdf markdown --json -o
    md_json_out = tmp_path / "md.json"
    assert (
        main(
            ["pdf", "markdown", str(pdf_p), "--json", "-o", str(md_json_out)],
            stdout=io.StringIO(),
            stderr=io.StringIO(),
        )
        == 0
    )
    assert "Quarterly Summary" in json.loads(md_json_out.read_text(encoding="utf-8"))["markdown"]

    # pdf elements (json, jsonl, table)
    for fmt in ("json", "jsonl", "table"):
        out_el = io.StringIO()
        assert main(["pdf", "elements", str(pdf_p), "--format", fmt], stdout=out_el, stderr=io.StringIO()) == 0
        assert "Quarterly Summary" in out_el.getvalue()

    # pdf export json & bundle
    exp_json = tmp_path / "memo.json"
    assert main(["pdf", "export", str(pdf_p), str(exp_json), "--json"], stdout=io.StringIO(), stderr=io.StringIO()) == 0
    assert exp_json.exists()

    bundle_dir = tmp_path / "memo_bundle"
    out_b = io.StringIO()
    assert main(["pdf", "export", str(pdf_p), str(bundle_dir)], stdout=out_b, stderr=io.StringIO()) == 0
    assert (bundle_dir / "manifest.json").exists()

    # pdf corpus + inspect-corpus
    corpus_dir = tmp_path / "my_corpus"
    out_c = io.StringIO()
    assert (
        main(
            ["pdf", "corpus", str(pdf_p), "-o", str(corpus_dir), "--render-pages", "none", "--json"],
            stdout=out_c,
            stderr=io.StringIO(),
        )
        == 0
    )
    assert json.loads(out_c.getvalue())["document_count"] == 1

    out_ic = io.StringIO()
    assert main(["pdf", "inspect-corpus", str(corpus_dir)], stdout=out_ic, stderr=io.StringIO()) == 0
    assert "documents=1" in out_ic.getvalue()

    out_ic_j = io.StringIO()
    assert main(["pdf", "inspect-corpus", str(corpus_dir), "--json"], stdout=out_ic_j, stderr=io.StringIO()) == 0
    assert json.loads(out_ic_j.getvalue())["entry_count"] == 1


# ---------------------------------------------------------------------------
# rationalize subcommand + schema loading + Vertex auth helpers
# ---------------------------------------------------------------------------


def test_cli_rationalize_and_schema_loader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    schema_py = tmp_path / "my_schema.py"
    schema_py.write_text(
        "from pydantic import BaseModel\nclass InvoiceItem(BaseModel):\n    name: str\n    amount: float\n",
        encoding="utf-8",
    )
    loaded_cls = cli_data._load_schema_class(f"{schema_py}:InvoiceItem")
    assert issubclass(loaded_cls, BaseModel)

    with pytest.raises(ValueError, match="module.path:ClassName"):
        cli_data._load_schema_class("no_colon")
    with pytest.raises(FileNotFoundError):
        cli_data._load_schema_class(f"{tmp_path / 'nope.py'}:Foo")
    with pytest.raises(ValueError, match="pydantic.BaseModel"):
        cli_data._load_schema_class("pathlib:Path")

    # End-to-end rationalize CLI with mocked datagrunt.rationalize
    class _FakeTelemetry:
        def to_dict(self) -> dict[str, Any]:
            return {"units": 1}

    class _FakeResult:
        def __init__(self, rec: Any) -> None:
            self.records = [rec]
            self.needs_review: list[Any] = []
            self.telemetry = _FakeTelemetry()

        def to_jsonl(self, path: str | Path) -> Path:
            p = Path(path)
            p.write_text('{"name":"Widget","amount":9.5}\n', encoding="utf-8")
            return p

    captured: dict[str, Any] = {}

    def _fake_rationalize(target: Any, *, schema: Any, prompt: str, models: Any, **kwargs: Any) -> _FakeResult:
        captured["target"] = target
        captured["schema"] = schema
        captured["prompt"] = prompt
        captured["models"] = models
        return _FakeResult(schema(name="Widget", amount=9.5))

    import datagrunt

    monkeypatch.setattr(datagrunt, "rationalize", _fake_rationalize)

    pdf_p = _make_pdf(tmp_path)
    out_jsonl = tmp_path / "extracted.jsonl"
    out = io.StringIO()
    rc = main(
        [
            "rationalize",
            str(pdf_p),
            "--schema",
            f"{schema_py}:InvoiceItem",
            "--prompt",
            "Extract items",
            "--model",
            "openai:gpt-4o",
            "-o",
            str(out_jsonl),
        ],
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 0
    assert out_jsonl.exists()
    assert "Rationalized 1 record(s)" in out.getvalue()
    # CRITICAL audit regression: single --model MUST be passed as a tuple sequence, never bare str
    assert captured["models"] == ("openai:gpt-4o",)

    # Forward-ref schema file with `from __future__ import annotations` resolves cleanly
    fwd_py = tmp_path / "fwd_schema.py"
    fwd_py.write_text(
        "from __future__ import annotations\n"
        "from pydantic import BaseModel\n"
        "class Parent(BaseModel):\n"
        "    children: list[Child]\n"
        "class Child(BaseModel):\n"
        "    name: str\n",
        encoding="utf-8",
    )
    fwd_cls = cli_data._load_schema_class(f"{fwd_py}:Parent")
    assert "properties" in fwd_cls.model_json_schema()

    # --json mode without -o
    out_j = io.StringIO()
    rc2 = main(
        [
            "rationalize",
            str(pdf_p),
            "--schema",
            f"{schema_py}:InvoiceItem",
            "--prompt",
            "Extract items",
            "--model",
            "openai:gpt-4o",
            "--json",
        ],
        stdout=out_j,
        stderr=io.StringIO(),
    )
    assert rc2 == 0
    assert json.loads(out_j.getvalue())["record_count"] == 1

    # Vertex model resolution inside _resolve_rationalize_models
    from datagrunt._llm import GoogleCloudAuth

    monkeypatch.setattr(vertex_auth, "build_vertex_auth", lambda *, express: GoogleCloudAuth(token=lambda: "tok"))
    vertex_models = cli_data._resolve_rationalize_models(
        ["gemini:gemini-4-hydrogen", "anthropic:claude-sonnet-4-6"],
        vertex_project="my-gcp-proj",
        vertex_location="global",
        vertex_express=False,
    )
    assert len(vertex_models) == 2

    with pytest.raises(ValueError, match="only applies to"):
        cli_data._resolve_rationalize_models(
            ["openai:gpt-4o"],
            vertex_project="my-gcp-proj",
            vertex_location="global",
            vertex_express=False,
        )

    monkeypatch.setattr(vertex_auth, "build_vertex_auth", lambda *, express: GoogleCloudAuth(api_key="fake-key"))
    express_models = cli_data._resolve_rationalize_models(
        ["gemini:gemini-4-hydrogen"],
        vertex_project=None,
        vertex_location="global",
        vertex_express=True,
    )
    assert len(express_models) == 1
    with pytest.raises(ValueError, match="only supported for gemini"):
        cli_data._resolve_rationalize_models(
            ["anthropic:claude-sonnet-4-6"],
            vertex_project=None,
            vertex_location="global",
            vertex_express=True,
        )


def test_vertex_auth_helpers(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    assert (
        vertex_auth.build_vertex_target(project="my-gcp-proj", location="us-central1", express=False).project
        == "my-gcp-proj"
    )
    assert vertex_auth.build_vertex_target(project=None, location=None, express=True).is_express is True
    with pytest.raises(ValueError, match="not both"):
        vertex_auth.build_vertex_target(project="my-gcp-proj", location="global", express=True)
    with pytest.raises(ValueError, match="--vertex-project"):
        vertex_auth.build_vertex_target(project=None, location="global", express=False)

    # Express auth reads env key
    monkeypatch.setenv("GOOGLE_CLOUD_API_KEY", "fake-express-key")
    auth_exp = vertex_auth.build_vertex_auth(express=True)
    assert "x-goog-api-key" in auth_exp.headers()
    monkeypatch.delenv("GOOGLE_CLOUD_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    with pytest.raises(ValueError, match="Vertex Express"):
        vertex_auth.build_vertex_auth(express=True)

    # find_trusted_gcloud ignores relative paths in PATH and raises cleanly when absent
    monkeypatch.setenv("PATH", f".{os.pathsep}relative_dir")
    assert vertex_auth.find_trusted_gcloud() is None
    monkeypatch.setattr(vertex_auth, "_build_google_auth_token_source", lambda: None)
    with pytest.raises(ValueError, match="gcloud"):
        vertex_auth.build_vertex_auth(express=False)

    # Fake executable gcloud in absolute tmp_path
    fake_gcloud = tmp_path / "gcloud"
    fake_gcloud.write_text("#!/bin/sh\necho fake-cli-token\n", encoding="utf-8")
    fake_gcloud.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    if os.name == "posix":
        assert vertex_auth.find_trusted_gcloud() == str(fake_gcloud)
        auth_cli = vertex_auth.build_vertex_auth(express=False)
        headers1 = auth_cli.headers()
        headers2 = auth_cli.headers()  # cached
        auth_key = next(k for k in headers1 if k.lower() == "authorization")
        assert headers1[auth_key].reveal() == "Bearer fake-cli-token"
        assert headers2[auth_key].reveal() == "Bearer fake-cli-token"

        # Failing gcloud raises secret-redacted PermanentProviderError via GoogleCloudAuth
        from datagrunt._llm import PermanentProviderError

        bad_gcloud = tmp_path / "gcloud"
        bad_gcloud.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        auth_bad = vertex_auth.build_vertex_auth(express=False)
        with pytest.raises(PermanentProviderError, match="RuntimeError"):
            auth_bad.headers()


def test_cli_audit_regressions_corrupt_pdf_limits_truncation_overwrite_and_missing_extra(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stat
    import sys

    # 1. Corrupt PDF returns exit 1 cleanly (no uncaught PDFCorruptError traceback)
    bad_pdf = tmp_path / "bad.pdf"
    bad_pdf.write_bytes(b"%PDF-1.4\n")
    err_pdf = io.StringIO()
    assert main(["inspect", str(bad_pdf)], stdout=io.StringIO(), stderr=err_pdf) == 1
    assert "Error:" in err_pdf.getvalue()
    assert main(["pdf", "markdown", str(bad_pdf)], stdout=io.StringIO(), stderr=io.StringIO()) == 1

    # 2. Unknown PDF export suffix exits 2 (never creates a directory named out.txt)
    good_pdf = _make_pdf(tmp_path)
    out_txt = tmp_path / "out.txt"
    err_sfx = io.StringIO()
    assert main(["pdf", "export", str(good_pdf), str(out_txt)], stdout=io.StringIO(), stderr=err_sfx) == 2
    assert not out_txt.exists()

    # 3. --limit > MAX_ALLOWED_ROWS exits 2; truncated query emits stderr warning
    pq_p = _make_parquet(tmp_path)
    err_lim = io.StringIO()
    assert (
        main(["query", str(pq_p), "SELECT * FROM data", "--limit", "50000"], stdout=io.StringIO(), stderr=err_lim) == 2
    )
    assert "between 1 and" in err_lim.getvalue()

    err_trunc = io.StringIO()
    assert main(["query", str(pq_p), "SELECT * FROM data", "--limit", "1"], stdout=io.StringIO(), stderr=err_trunc) == 0
    assert "Warning: output truncated" in err_trunc.getvalue()

    # 4. query -o refuses overwrite without --overwrite and preserves 0600 mode with --overwrite
    existing = tmp_path / "secret_out.csv"
    existing.write_text("old\n", encoding="utf-8")
    if os.name == "posix":
        existing.chmod(0o600)
    assert main(["query", str(pq_p), "SELECT 1", "-o", str(existing)], stdout=io.StringIO(), stderr=io.StringIO()) == 1
    assert (
        main(
            ["query", str(pq_p), "SELECT 1", "-o", str(existing), "--overwrite"],
            stdout=io.StringIO(),
            stderr=io.StringIO(),
        )
        == 0
    )
    if os.name == "posix":
        assert stat.S_IMODE(existing.stat().st_mode) == 0o600

    # 5. Missing pydantic in rationalize exits 2 with install hint
    monkeypatch.setitem(sys.modules, "pydantic", None)
    err_miss = io.StringIO()
    rc_miss = main(
        ["rationalize", str(good_pdf), "--schema", "x.py:Y", "--prompt", "p", "--model", "gemini:x"],
        stdout=io.StringIO(),
        stderr=err_miss,
    )
    assert rc_miss == 2
    assert 'uv pip install "datagrunt[pdf,rationalize]"' in err_miss.getvalue()

    # 6. SystemExit from subcommand argparse returns int exit code cleanly
    assert main(["query"], stdout=io.StringIO(), stderr=io.StringIO()) == 2


def test_vertex_auth_google_auth_success_and_default_creds_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys
    import types

    # 1. google.auth installed and working -> refreshes and returns token
    fake_auth_mod = types.ModuleType("google.auth")
    fake_req_mod = types.ModuleType("google.auth.transport.requests")

    class _FakeCreds:
        valid = False
        token: str | None = None

        def refresh(self, _req: Any) -> None:
            self.valid = True
            self.token = "fake-google-auth-token"

    fake_req_mod.Request = lambda: object()  # type: ignore[attr-defined]
    fake_auth_mod.default = lambda scopes=None: (_FakeCreds(), "proj")  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", types.ModuleType("google"))
    monkeypatch.setitem(sys.modules, "google.auth", fake_auth_mod)
    monkeypatch.setitem(sys.modules, "google.auth.transport", types.ModuleType("google.auth.transport"))
    monkeypatch.setitem(sys.modules, "google.auth.transport.requests", fake_req_mod)

    tok_fn = vertex_auth._build_google_auth_token_source()
    assert tok_fn is not None
    assert tok_fn() == "fake-google-auth-token"

    # 2. google.auth installed but default() raises DefaultCredentialsError -> returns None (falls back to gcloud)
    def _no_adc(scopes: Any = None) -> Any:
        del scopes
        raise RuntimeError("DefaultCredentialsError")

    fake_auth_mod.default = _no_adc  # type: ignore[attr-defined]
    assert vertex_auth._build_google_auth_token_source() is None


# ---------------------------------------------------------------------------
# PR 2 CLI security hardening (CLI-M1)
# ---------------------------------------------------------------------------


def test_cli_human_renderers_strip_ansi_osc_and_control_chars(tmp_path: Path) -> None:
    ansi_col = "Name\x1b[31mRED\x1b[0m"
    osc_val = "ok\x1b]0;pwned\x07\rFAKE\x9b31m\u202ebidi\x00"
    rendered_table = cli_data._render_table([ansi_col], [{ansi_col: osc_val}])
    assert "\x1b" not in rendered_table
    assert "\x07" not in rendered_table
    assert "\r" not in rendered_table
    assert "\x9b" not in rendered_table
    assert "\u202e" not in rendered_table
    assert "\x00" not in rendered_table
    assert "NameRED" in rendered_table

    info = {
        "path": "/tmp/evil\x1b[2J.csv",
        "format": "csv",
        "delimiter": ",",
        "sheets": ["Sheet\x1b]0;title\x07"],
        "selected_sheet": "Sheet\rFake",
        "columns": ["Col\x1b[31m1\x1b[0m"],
        "db_table": "tbl_a",
    }
    human = cli_data._format_inspect_human(info)
    assert "\x1b" not in human
    assert "\x07" not in human
    assert "\r" not in human


def test_cli_schema_loader_requires_py_suffix_for_files(tmp_path: Path) -> None:
    txt_file = tmp_path / "not_python.txt"
    marker = tmp_path / "executed.marker"
    txt_file.write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).write_text('pwn')\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match=r"\.py"):
        cli_data._load_schema_class(f"{txt_file}:Model")
    assert not marker.exists(), "Non-.py file must never be executed by _load_schema_class"


def test_cli_resolve_output_path_rejects_empty_dot_dotdot_and_uri() -> None:
    for bad in ("", "   ", ".", "..", "sub/..", "sub/.", "out\x00.txt", "s3://bucket/out.csv"):
        with pytest.raises(ValueError):
            cli_data._resolve_output_path(bad)


def test_cli_write_output_overwrite_false_is_race_free(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "out.txt"
    real_link = os.link

    def _race_link(src: Any, dst: Any) -> None:
        # Simulate another process creating target right before atomic publish
        Path(dst).write_text("CONCURRENT", encoding="utf-8")
        real_link(src, dst)

    if hasattr(os, "link"):
        monkeypatch.setattr(os, "link", _race_link)
        with pytest.raises(ValueError, match="already exists"):
            cli_data._write_output("NEW", out_path=str(target), out_stream=io.StringIO(), overwrite=False)
        assert target.read_text(encoding="utf-8") == "CONCURRENT"


def test_cli_query_bounds_stdin_sql_size(tmp_path: Path) -> None:
    pq_p = _make_parquet(tmp_path)
    huge_sql = "SELECT 1 -- " + ("x" * (1024 * 1024 + 100))
    err = io.StringIO()
    rc = main(["query", str(pq_p), "-"], stdin=io.StringIO(huge_sql), stdout=io.StringIO(), stderr=err)
    assert rc == 2
    assert "maximum" in err.getvalue().lower() or "size" in err.getvalue().lower()


def test_cli_rationalize_enforces_overwrite_and_cache_dir_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema_py = tmp_path / "s.py"
    schema_py.write_text(
        "from pydantic import BaseModel\nclass Item(BaseModel):\n    name: str\n",
        encoding="utf-8",
    )
    pdf_p = _make_pdf(tmp_path)

    class _FakeTelemetry:
        def to_dict(self) -> dict[str, Any]:
            return {"units": 1}

    class _FakeResult:
        def __init__(self, rec: Any) -> None:
            self.records = [rec]
            self.needs_review: list[Any] = []
            self.telemetry = _FakeTelemetry()

        def to_jsonl(self, path: str | Path) -> Path:
            p = Path(path)
            p.write_text('{"name":"New"}\n', encoding="utf-8")
            return p

    import datagrunt

    called = {"n": 0}

    def _fake_rat(_target: Any, *, schema: Any, **_kwargs: Any) -> _FakeResult:
        called["n"] += 1
        return _FakeResult(schema(name="New"))

    monkeypatch.setattr(datagrunt, "rationalize", _fake_rat)

    # 1. Existing output refused without --overwrite (and must fail BEFORE calling rationalize)
    existing = tmp_path / "existing.jsonl"
    existing.write_text('{"name":"Old"}\n', encoding="utf-8")
    err1 = io.StringIO()
    rc1 = main(
        [
            "rationalize",
            str(pdf_p),
            "--schema",
            f"{schema_py}:Item",
            "--prompt",
            "Extract",
            "--model",
            "openai:gpt-4o",
            "-o",
            str(existing),
        ],
        stdout=io.StringIO(),
        stderr=err1,
    )
    assert rc1 == 1
    assert "overwrite" in err1.getvalue().lower()
    assert existing.read_text(encoding="utf-8") == '{"name":"Old"}\n'
    assert called["n"] == 0

    # 2. --overwrite succeeds and replaces existing file
    rc2 = main(
        [
            "rationalize",
            str(pdf_p),
            "--schema",
            f"{schema_py}:Item",
            "--prompt",
            "Extract",
            "--model",
            "openai:gpt-4o",
            "-o",
            str(existing),
            "--overwrite",
        ],
        stdout=io.StringIO(),
        stderr=io.StringIO(),
    )
    assert rc2 == 0
    assert existing.read_text(encoding="utf-8") == '{"name":"New"}\n'
    assert called["n"] == 1

    # 3. Symlink --cache-dir refused before calling rationalize
    if os.name == "posix":
        real_dir = tmp_path / "real_cache"
        real_dir.mkdir()
        link_cache = tmp_path / "link_cache"
        link_cache.symlink_to(real_dir)
        err3 = io.StringIO()
        rc3 = main(
            [
                "rationalize",
                str(pdf_p),
                "--schema",
                f"{schema_py}:Item",
                "--prompt",
                "Extract",
                "--model",
                "openai:gpt-4o",
                "--cache-dir",
                str(link_cache),
            ],
            stdout=io.StringIO(),
            stderr=err3,
        )
        assert rc3 == 1
        assert "symlink" in err3.getvalue().lower()
        assert called["n"] == 1
