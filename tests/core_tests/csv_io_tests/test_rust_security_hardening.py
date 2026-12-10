"""Security, performance, GIL-release, and functional-parity tests for Rust CSV compute (PR 3 / #540)."""

from __future__ import annotations

import os
import re
import sys
import threading
import time
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from datagrunt import _native as rs
from datagrunt.core.csv_io import _compute_python as py

ROOT = Path(__file__).resolve().parents[3]


def _brute_force_make_unique(names: list[str]) -> list[str]:
    """Simple quadratic reference oracle for `_make_unique` collision semantics."""
    normalized = [py._normalize_single(c) for c in names]
    emitted: set[str] = set()
    out: list[str] = []
    for base in normalized:
        candidate = base
        suffix = 0
        while candidate in emitted:
            suffix += 1
            candidate = f"{base}_{suffix}"
        emitted.add(candidate)
        out.append(candidate)
    return out


class TestNormalizeColumnsLinearityAndParity:
    """RUST-H1: linear per-base suffixing matches the reference oracle in both backends."""

    @given(
        names=st.lists(
            st.sampled_from(
                [
                    "a",
                    "A",
                    "a_1",
                    "a_2",
                    "a_3",
                    "a_1_1",
                    "b",
                    "b_1",
                    "%",
                    "()",
                    "column",
                    "column_1",
                    "123",
                    "_123",
                    "__a__",
                    "a-b",
                    "a_b",
                ]
            ),
            min_size=0,
            max_size=60,
        )
    )
    def test_collision_property_matches_brute_force_reference(self, names: list[str]) -> None:
        expected = _brute_force_make_unique(names)
        assert py.normalize_columns(names) == expected
        assert rs.normalize_columns(names) == expected

    def test_fifty_thousand_duplicate_headers_complete_linearly(self) -> None:
        names = ["dup"] * 50_000
        expected = ["dup", *(f"dup_{i}" for i in range(1, 50_000))]

        t0 = time.perf_counter()
        py_out = py.normalize_columns(names)
        py_dt = time.perf_counter() - t0

        t1 = time.perf_counter()
        rs_out = rs.normalize_columns(names)
        rs_dt = time.perf_counter() - t1

        assert py_out == expected
        assert rs_out == expected
        assert py_dt < 2.0, f"Python normalize_columns took {py_dt:.2f}s"
        assert rs_dt < 2.0, f"Rust normalize_columns took {rs_dt:.2f}s"


class TestDelimiterAndDialectLinearityAndParity:
    """RUST-H1: delimiter inference and dialect sniffing scale linearly with exact Python parity."""

    @pytest.mark.parametrize(
        "name,content",
        [
            ("tie_first_seen_punct", "a:b.c:d.e\n1:2.3:4.5\n6:7.8:9.0\n"),
            ("safe_count_one_beats_punct_count_five", "a.b.c.d.e.f,g\n1.2.3.4.5.6,7\n"),
            ("unicode_consistent_delim", "a§b§c\n1§2§3\n4§5§6\n"),
            ("unicode_tie_first_seen", "a§b¤c§d¤e\n1§2¤3§4¤5\n"),
            ("count_one_punct_falls_back_to_space", "a:b c d\n1:2 3 4\n5:6 7 8\n"),
            ("row_three_mismatch_disqualifies_earlier_tie", "a§b¤c§d¤e\n1§2¤3§4¤5\n6¤7¤8\n"),
            ("non_ascii_quoted_delim_sniff", 'a§"x"§b\n1§"y"§2\n'),
            ("ascii_127_del_ignored_in_freq", "a\x7fb\x7fc;d\n1\x7f2\x7f3;4\n5\x7f6\x7f7;8\n"),
        ],
    )
    def test_delimiter_and_dialect_edge_parity(self, tmp_path: Path, name: str, content: str) -> None:
        path = tmp_path / f"{name}.csv"
        path.write_text(content, encoding="utf-8")
        assert rs.infer_delimiter(str(path)) == py.infer_delimiter(str(path)), name
        assert rs.sniff_dialect(str(path)) == py.sniff_dialect(str(path)), name

    def test_many_distinct_unicode_delimiter_candidates_scale_linearly(self, tmp_path: Path) -> None:
        # 50,000 distinct CJK characters (100,000 chars per row, appearing twice
        # in rows 1 & 2, plus a consistent '§' across all 3 rows).
        chars = "".join(chr(cp) * 2 for cp in range(0x4E00, 0x4E00 + 25_000))
        row1 = chars + "a§b§c\n"
        row2 = chars + "d§e§f\n"
        row3 = "g§h§i\n"
        path = tmp_path / "unicode_candidates.csv"
        path.write_text(row1 + row2 + row3, encoding="utf-8")

        t0 = time.perf_counter()
        rs_delim = rs.infer_delimiter(str(path))
        rs_dt = time.perf_counter() - t0

        assert rs_delim == "§"
        assert rs_dt < 2.0, f"Rust infer_delimiter took {rs_dt:.2f}s"

    def test_many_distinct_unicode_quote_delimiters_in_dialect_sniff(self, tmp_path: Path) -> None:
        # 5,000 distinct Unicode non-word delimiters surrounding quoted fields.
        parts = [f'{chr(cp)}"x"{chr(cp)}' for cp in range(0x2200, 0x2200 + 5_000)]
        sample = "".join(parts) + '§"a"§§"b"§\n'
        path = tmp_path / "unicode_quote_delims.csv"
        path.write_text(sample, encoding="utf-8")

        t0 = time.perf_counter()
        rs_dialect = rs.sniff_dialect(str(path))
        rs_dt = time.perf_counter() - t0
        py_dialect = py.sniff_dialect(str(path))

        assert rs_dialect == py_dialect
        assert rs_dialect is not None
        assert rs_dialect["delimiter"] == "§"
        assert rs_dt < 2.0, f"Rust sniff_dialect took {rs_dt:.2f}s"


class TestSpecialFileRejectionAndGilSafety:
    """IO-M3 (Rust): reject FIFOs, devices, and directories without blocking; all entry points thread-safe."""

    @staticmethod
    def _run_with_deadline(fn, deadline_s: float = 2.0):
        outcome: list[tuple[str, object]] = []

        def _target() -> None:
            try:
                outcome.append(("ok", fn()))
            except BaseException as exc:  # noqa: BLE001
                outcome.append(("err", exc))

        t = threading.Thread(target=_target, daemon=True)
        t.start()
        t.join(timeout=deadline_s)
        assert not t.is_alive(), f"call blocked past {deadline_s}s deadline (possible FIFO/device hang)"
        return outcome[0]

    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX FIFO and /dev/* devices only")
    def test_fifo_and_dev_zero_rejected_without_blocking(self, tmp_path: Path) -> None:
        fifo = tmp_path / "pipe.csv"
        os.mkfifo(fifo)
        special_paths = [str(fifo), str(tmp_path)]
        for dev in ("/dev/zero", "/dev/null"):
            if Path(dev).exists():
                special_paths.append(dev)

        raising_calls = [
            lambda p: rs.probe_csv_header(p),
            lambda p: rs.infer_delimiter(p),
            lambda p: rs.sniff_dialect(p),
            lambda p: rs.leading_rows(p, 5),
            lambda p: rs.first_row(p),
            lambda p: rs.count_leading_comments(p),
            lambda p: rs.count_leading_physical_lines_before_header(p),
            lambda p: rs.row_count_with_header(p, ","),
        ]
        for special in special_paths:
            for call in raising_calls:
                kind, val = self._run_with_deadline(lambda c=call, s=special: c(s))
                assert kind == "err" and isinstance(val, OSError), (special, kind, val)

            # Best-effort helpers must return False immediately without blocking.
            assert self._run_with_deadline(lambda s=special: rs.is_legacy_mac_newlines(s)) == ("ok", False)
            assert self._run_with_deadline(lambda s=special: rs.check_ragged(s, ",")) == ("ok", False)

    def test_all_eleven_native_functions_safe_under_concurrency(self, tmp_path: Path) -> None:
        path = tmp_path / "concurrent.csv"
        path.write_text("# comment\nname,age,city\nAlice,30,NYC\nBob,25,LA\n", encoding="utf-8")
        p = str(path)
        cols = ["First Name", "First Name", "LAST-NAME", "col_1"]

        def snapshot() -> tuple[object, ...]:
            return (
                rs.is_legacy_mac_newlines(p),
                rs.leading_rows(p, 3),
                rs.first_row(p),
                rs.count_leading_comments(p),
                rs.count_leading_physical_lines_before_header(p),
                rs.normalize_columns(cols),
                rs.infer_delimiter(p),
                rs.row_count_with_header(p, ","),
                rs.check_ragged(p, ","),
                rs.sniff_dialect(p),
                rs.probe_csv_header(p),
            )

        baseline = snapshot()
        results: list[tuple[object, ...]] = []
        lock = threading.Lock()

        def worker() -> None:
            res = snapshot()
            with lock:
                results.append(res)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15.0)
            assert not t.is_alive()

        assert results == [baseline] * 8


class TestRecordMemoryAndRawByteBounds:
    """RUST-M1: comma floods and invalid-UTF-8 floods trip per-record bounds cleanly."""

    def test_comma_flood_rejected_without_amplification(self, tmp_path: Path) -> None:
        # 16 MiB line of commas -> 16.7M empty fields (`as_slice().len() == 0`),
        # previously allocating 128-256 MiB in csv::StringRecord's bounds Vec.
        path = tmp_path / "comma_flood.csv"
        path.write_bytes(b"," * (16 * 1024 * 1024) + b"\n")

        with pytest.raises(OSError, match="maximum size"):
            rs.row_count_with_header(str(path), ",")
        assert rs.check_ragged(str(path), ",") is False

    def test_invalid_utf8_flood_rejected_by_raw_budget(self, tmp_path: Path) -> None:
        # > 16 MiB of invalid UTF-8 (`0xFF`) decodes to 0 bytes, previously
        # bypassing RecordBudgetReader completely.
        path = tmp_path / "invalid_utf8_flood.csv"
        with path.open("wb") as fh:
            fh.write(b"a,b\n")
            chunk = b"\xff" * (1024 * 1024)
            for _ in range(17):
                fh.write(chunk)
            fh.write(b"1,2\n")

        with pytest.raises(OSError, match="maximum size"):
            rs.row_count_with_header(str(path), ",")
        assert rs.check_ragged(str(path), ",") is False

    def test_quoted_delimiters_within_budget_match_python_parity(self, tmp_path: Path) -> None:
        # A legitimate quoted field containing many commas is 1 field and must
        # match Python parity exactly.
        path = tmp_path / "quoted_commas.csv"
        path.write_bytes(b'a,b\n"' + b"," * 50_000 + b'",ok\n1,2\n')

        assert rs.row_count_with_header(str(path), ",") == py.row_count_with_header(str(path), ",") == 3
        assert rs.check_ragged(str(path), ",") == py.check_ragged(str(path), ",") is False


class TestUniversalLinesParityAndDefenseInDepth:
    """RUST-L1 & RUST-L2: chunk-boundary/EOF parity, zero unsafe in core, no fancy-regex."""

    @pytest.mark.parametrize(
        "name,content",
        [
            ("crlf_at_64k_boundary", b"a" * 65_535 + b"\r\nb,c\n"),
            ("cr_at_64k_boundary", b"a" * 65_535 + b"\rb,c\n"),
            ("multibyte_at_64k_boundary", b"a" * 65_535 + "€".encode("utf-8") + b",b\n1,2\n"),
            ("bom_and_invalid_tail", b"\xef\xbb\xbf# c\n\xff\xfe"),
        ],
    )
    def test_universal_lines_boundary_parity(self, tmp_path: Path, name: str, content: bytes) -> None:
        path = tmp_path / f"{name}.csv"
        path.write_bytes(content)
        p = str(path)
        assert rs.leading_rows(p, 10) == py.leading_rows(p, 10), name
        assert rs.first_row(p) == py.first_row(p), name
        assert rs.count_leading_comments(p) == py.count_leading_comments(p), name
        assert rs.count_leading_physical_lines_before_header(p) == py.count_leading_physical_lines_before_header(p), (
            name
        )
        assert rs.probe_csv_header(p) == py.probe_csv_header(p), name

    def test_eight_mib_all_invalid_utf8_eof_parity(self, tmp_path: Path) -> None:
        # >= 8 MiB of invalid UTF-8 with NO newline must yield 0 lines in both
        # backends (matching Python's decoded iteration).
        no_nl = tmp_path / "all_invalid_8m_no_nl.csv"
        no_nl.write_bytes(b"\xff" * (8 * 1024 * 1024 + 1024))
        assert rs.count_leading_physical_lines_before_header(str(no_nl)) == 0
        assert py.count_leading_physical_lines_before_header(str(no_nl)) == 0
        assert rs.leading_rows(str(no_nl), 5) == py.leading_rows(str(no_nl), 5) == []

        # Explicitly terminated with '\n' yields 1 empty line in both backends.
        with_nl = tmp_path / "all_invalid_8m_with_nl.csv"
        with_nl.write_bytes(b"\xff" * (8 * 1024 * 1024 + 1024) + b"\n")
        assert rs.count_leading_physical_lines_before_header(str(with_nl)) == 1
        assert py.count_leading_physical_lines_before_header(str(with_nl)) == 1

    def test_core_crate_forbids_unsafe_and_drops_fancy_regex(self) -> None:
        core_lib = (ROOT / "rust" / "datagrunt-core" / "src" / "lib.rs").read_text(encoding="utf-8")
        assert "#![forbid(unsafe_code)]" in core_lib

        core_toml = (ROOT / "rust" / "datagrunt-core" / "Cargo.toml").read_text(encoding="utf-8")
        assert "fancy-regex" not in core_toml
        assert 'regex = "1"' in core_toml

        for rs_file in (ROOT / "rust" / "datagrunt-core" / "src").glob("*.rs"):
            src = rs_file.read_text(encoding="utf-8")
            assert "unsafe {" not in src, f"unexpected unsafe block in {rs_file.name}"

        py_lib = (ROOT / "rust" / "datagrunt-python" / "src" / "lib.rs").read_text(encoding="utf-8")
        pyfn_count = py_lib.count("#[pyfunction]")
        detach_count = len(re.findall(r"\bpy\s*\.\s*detach\(", py_lib))
        assert pyfn_count == 11
        assert detach_count >= pyfn_count, (
            f"expected every #[pyfunction] to call py.detach(): {detach_count}/{pyfn_count}"
        )
