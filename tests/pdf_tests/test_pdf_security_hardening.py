"""Security hardening regression tests for PDF selective escalation, OCR, corpus, pool, bundle, and workers."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
import zlib
from pathlib import Path

import pypdfium2.raw as pdfium_c
import pytest

from datagrunt.pdf import _memory_cap, _process, _render_worker, ocr, render
from datagrunt.pdf.pdfium_engine import loaded_page, open_document
from datagrunt.pdf.render import RenderedPage, render_page, render_pages
from pdf_tests.builders import PageSpec, Rect, TextRun, build_pdf, hand_written_pdf
from pdf_tests.test_jbig2_images import entries as jbig2_entries
from pdf_tests.test_jbig2_images import jbig2, pattern
from pdf_tests.test_pdfium_images import xobject_page


def _annotated_pdf(tmp_path: Path, name: str = "annotated.pdf") -> Path:
    """A 400 x 300 pt page with a black square annotation at (100, 100)-(200, 200)."""
    appearance = b"0 g 0 0 100 100 re f"
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 400 300] /Contents 4 0 R /Annots [5 0 R] >>",
        b"<< /Length 0 >>\nstream\n\nendstream",
        b"<< /Type /Annot /Subtype /Square /Rect [100 100 200 200] /F 4 /AP << /N 6 0 R >> >>",
        b"<< /Type /XObject /Subtype /Form /BBox [0 0 100 100] /Length %d >>\nstream\n%s\nendstream"
        % (len(appearance), appearance),
    ]
    return hand_written_pdf(tmp_path / name, objects)


def _overlong_image_pdf(tmp_path: Path, name: str = "overlong.pdf") -> Path:
    """A page with a 2x2 declared FlateDecode image whose stream inflates past stream_limit(2, 2)."""
    # stream_limit(2, 2) = 2 * ((2*64+7)//8 + 1) = 34 bytes; inflate 256 bytes so it is flagged overlong.
    payload = zlib.compress(b"\x00" * 256)
    img_entries = b"/Width 2 /Height 2 /ColorSpace /DeviceGray /BitsPerComponent 8 /Filter /FlateDecode"
    sub = tmp_path / f"sub_{name}"
    sub.mkdir(exist_ok=True)
    return xobject_page(sub, payload, img_entries)


def _jbig2_page_pdf(tmp_path: Path, name: str = "jbig2.pdf") -> Path:
    """A page with a valid 64x48 JBIG2 image."""
    img = pattern(64, 48)
    sub = tmp_path / f"sub_{name}"
    sub.mkdir(exist_ok=True)
    return xobject_page(sub, jbig2(img), jbig2_entries(64, 48))


def _clean_pdf(tmp_path: Path, name: str = "clean.pdf") -> Path:
    """A clean page with no annotations, no JBIG2, and no overlong streams."""
    items = (Rect(72.0, 72.0, 200.0, 100.0, fill_rgb=(0.0, 0.0, 0.0)), TextRun("Clean page", x=72.0, y=300.0))
    return build_pdf(tmp_path / name, [PageSpec(width=612.0, height=792.0, items=items)])


class TestSelectiveRenderEscalation:
    """PDF-H1: Clean pages render in-process (0 subprocesses); hazardous pages escalate to capped worker."""

    def test_clean_page_stays_in_process_without_subprocess(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        pdf = _clean_pdf(tmp_path)
        spawns: list[object] = []

        def forbid_popen(*args: object, **kwargs: object) -> object:
            spawns.append((args, kwargs))
            raise AssertionError("clean page should stay in-process without spawning a worker")

        monkeypatch.setattr(subprocess, "Popen", forbid_popen)
        drawn = _render_worker.draw_page_in_process(pdf, 0, dpi=72, annotations=True)
        assert isinstance(drawn, RenderedPage)
        assert drawn.px_width == 612 and drawn.px_height == 792
        assert spawns == []

    def test_annotated_page_escalates_and_draws_annotations(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        pdf = _annotated_pdf(tmp_path)
        escalated: list[dict[str, object]] = []
        real_render = render.render_page

        def spy_render(*args: object, **kwargs: object) -> RenderedPage:
            escalated.append({"args": args, "kwargs": kwargs})
            return real_render(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(_render_worker, "render_page", spy_render)
        drawn = _render_worker.draw_page_in_process(pdf, 0, dpi=72, annotations=True)
        assert len(escalated) == 1
        assert escalated[0]["kwargs"].get("annotations") is True
        # Annotation square at (100, 100)-(200, 200) is drawn black (pixel 0).
        assert drawn.pixels[150 * 400 + 150] == 0

    def test_annotated_page_with_annotations_false_stays_in_process(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        pdf = _annotated_pdf(tmp_path)
        monkeypatch.setattr(
            subprocess,
            "Popen",
            lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should stay in-process when annotations=False")),
        )
        drawn = _render_worker.draw_page_in_process(pdf, 0, dpi=72, annotations=False)
        assert set(drawn.pixels) == {255}

    def test_annot_count_failure_fails_closed_by_escalating(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        pdf = _clean_pdf(tmp_path)
        escalated: list[object] = []
        real_render = render.render_page

        def spy_render(*args: object, **kwargs: object) -> RenderedPage:
            escalated.append(kwargs)
            return real_render(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(pdfium_c, "FPDFPage_GetAnnotCount", lambda _page: -1)
        monkeypatch.setattr(_render_worker, "render_page", spy_render)
        drawn = _render_worker.draw_page_in_process(pdf, 0, dpi=72, annotations=True)
        assert isinstance(drawn, RenderedPage)
        assert len(escalated) == 1

    def test_jbig2_page_escalates_in_all_in_process_entrypoints(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        pdf = _jbig2_page_pdf(tmp_path)
        escalated: list[object] = []
        real_render = render.render_page

        def spy_render(*args: object, **kwargs: object) -> RenderedPage:
            escalated.append(kwargs)
            return real_render(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(_render_worker, "render_page", spy_render)

        # 1. draw_page_in_process
        drawn1 = _render_worker.draw_page_in_process(pdf, 0, dpi=72, annotations=False)
        assert isinstance(drawn1, RenderedPage)
        assert 0 in set(drawn1.pixels)  # JBIG2 pattern actually rendered

        # 2. draw_loaded_in_process
        with open_document(pdf) as handle:
            drawn2 = _render_worker.draw_loaded_in_process(handle, pdf, 0, dpi=72, annotations=False)
        assert drawn2 == drawn1

        # 3. draw_open_page_in_process
        with open_document(pdf) as handle, loaded_page(handle, 0) as (page, geom):
            from datagrunt.pdf import pdfium_engine as eng

            info = eng._read_stages_with_guard(page, geom.page_number)
            assert not isinstance(info, eng.PageFailure)
            drawn3 = _render_worker.draw_open_page_in_process(
                page,
                geom,
                info.objects,
                info.image_items,
                info.first_render_refusal,
                pdf,
                dpi=72,
                annotations=False,
            )
        assert drawn3 == drawn1
        assert len(escalated) == 3

    def test_overlong_image_page_escalates_to_worker(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        pdf = _overlong_image_pdf(tmp_path)
        escalated: list[object] = []
        real_render = render.render_page

        def spy_render(*args: object, **kwargs: object) -> RenderedPage:
            escalated.append(kwargs)
            return real_render(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(_render_worker, "render_page", spy_render)
        drawn = _render_worker.draw_page_in_process(pdf, 0, dpi=72, annotations=False)
        assert isinstance(drawn, RenderedPage)
        assert len(escalated) == 1

    def test_render_page_and_render_pages_support_strict_bool_annotations(self, tmp_path: Path):
        pdf = _annotated_pdf(tmp_path)
        without = render_page(pdf, 0, dpi=72, memory_cap_bytes=1 << 30, timeout_s=60.0, annotations=False)
        with_annot = render_page(pdf, 0, dpi=72, memory_cap_bytes=1 << 30, timeout_s=60.0, annotations=True)
        assert set(without.pixels) == {255}
        assert with_annot.pixels[150 * 400 + 150] == 0

        (batch_with,) = render_pages(pdf, ((0, 72),), memory_cap_bytes=1 << 30, timeout_s=60.0, annotations=True)
        assert isinstance(batch_with, RenderedPage)
        assert batch_with.pixels[150 * 400 + 150] == 0

        with pytest.raises(TypeError, match="annotations must be a bool"):
            render_page(pdf, 0, dpi=72, memory_cap_bytes=1 << 30, timeout_s=60.0, annotations=1)  # type: ignore[arg-type]


class TestOcrOrphanElimination:
    """PDF-H2: tesseract stays in worker PGID and dies when worker dies; Windows Job Object kills on close."""

    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX process group test")
    def test_killing_worker_group_also_kills_tesseract_child(self, tmp_path: Path):
        # Fake tesseract that writes its PID and sleeps forever.
        pid_file = tmp_path / "tess.pid"
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        fake = bin_dir / "tesseract"
        fake.write_text(f'#!/bin/sh\necho $$ > "{pid_file}"\nexec sleep 60\n', encoding="utf-8")
        fake.chmod(0o755)

        clean_path = _process.sanitized_sys_path()
        worker_script = (
            "import os, sys\n"
            f"sys.path[:] = {clean_path!r}\n"
            f"os.environ['PATH'] = {str(bin_dir)!r} + os.pathsep + os.environ.get('PATH', '')\n"
            "from datagrunt.pdf import ocr\n"
            f"ocr._call([{str(fake)!r}], (), 60.0)\n"
        )
        child, stderr = _process.start_worker([sys.executable, "-I", "-c", worker_script], own_group=True)
        try:
            deadline = time.monotonic() + 15.0
            while not pid_file.exists() or not pid_file.read_text().strip():
                assert time.monotonic() < deadline, f"tesseract never started; stderr={stderr.finish(0.5)!r}"
                time.sleep(0.02)
            tess_pid = int(pid_file.read_text().strip())
            # Kill the worker process group (simulating timeout/cancellation).
            _process.kill_group(child)
            _process.reaped(child, 5.0)
            # tesseract must die immediately (no orphan left alive).
            kill_deadline = time.monotonic() + 5.0
            alive = True
            while time.monotonic() < kill_deadline:
                try:
                    os.kill(tess_pid, 0)
                except ProcessLookupError:
                    alive = False
                    break
                time.sleep(0.02)
            if alive:
                os.kill(tess_pid, signal.SIGKILL)
            assert not alive, f"orphaned tesseract pid {tess_pid} survived kill_group(worker)"
        finally:
            _process.kill_group(child)
            _process.close_pipes(child)
            _process.reaped(child, 5.0)
            stderr.finish(5.0)

    def test_windows_job_object_includes_kill_on_job_close_flag(self):
        assert hasattr(_memory_cap, "_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE")
        assert _memory_cap._JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE == 0x2000


class TestCorpusAndPoolHardening:
    """PDF-H3 & PDF-M2 & PDF-M4: Corpus reuse verification, corpus cap, PageWorkerPool cap keying, JSON caps."""

    def test_corpus_reused_entry_rejects_tampered_bundle_with_consistent_hashes(self, tmp_path: Path):
        import hashlib
        import json

        from datagrunt.pdf.corpus import extract_corpus

        pdf = _clean_pdf(tmp_path)
        out = tmp_path / "corpus"
        first = extract_corpus(pdf, out, dpi=72, vision_dpi=72)
        assert len(first.entries) == 1
        assert first.entries[0].reused is False

        # Tamper manifest integrity_verified to disagree with document.json while keeping artifact hashes valid!
        bundle_dir = out / first.entries[0].bundle_relpath
        manifest_path = bundle_dir / "manifest.json"
        doc_path = bundle_dir / "json" / "document.json"
        doc_data = json.loads(doc_path.read_text(encoding="ascii"))
        # Mutate page status to error in document.json so document.integrity_verified becomes False
        doc_data["pages"][0]["status"] = "error"
        doc_data["pages"][0]["error"] = "tampered"
        doc_data["pages"][0]["elements"] = []
        doc_data["sections"] = []
        doc_bytes = json.dumps(doc_data).encode("ascii")
        doc_path.write_bytes(doc_bytes)

        manifest_data = json.loads(manifest_path.read_text(encoding="ascii"))
        for art in manifest_data["artifacts"]:
            if art["path"] == "json/document.json":
                art["size"] = len(doc_bytes)
                art["sha256"] = hashlib.sha256(doc_bytes).hexdigest()
        # Falsely claim integrity_verified=True and degraded_pages=[] in manifest while document.json has error page
        manifest_data["integrity_verified"] = True
        manifest_data["degraded_pages"] = []
        manifest_path.write_text(json.dumps(manifest_data), encoding="ascii")

        # Second corpus run must NOT reuse the tampered bundle; it must re-extract!
        second = extract_corpus(pdf, out, dpi=72, vision_dpi=72, overwrite=False)
        assert len(second.entries) == 1
        assert second.entries[0].reused is False

    def test_corpus_resolve_inputs_checks_pdf_magic_before_hashing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        from datagrunt.pdf import corpus

        not_pdf = tmp_path / "huge.pdf"
        not_pdf.write_bytes(b"NOT A PDF HEADER" * 100)
        hashed: list[Path] = []
        real_hash = corpus._file_sha256_and_identity

        def spy_hash(path: Path) -> object:
            hashed.append(path)
            return real_hash(path)

        monkeypatch.setattr(corpus, "_file_sha256_and_identity", spy_hash)
        with pytest.raises(ValueError, match="no %PDF header"):
            corpus._resolve_inputs(not_pdf)
        assert hashed == []

    def test_page_worker_pool_keys_by_memory_cap_and_retires_after_bound(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        from datagrunt.pdf import pipeline

        monkeypatch.setattr(pipeline, "_MAX_POOL_CHUNKS", 2)
        cmd = pipeline._pool_command()
        with pipeline.PageWorkerPool() as pool:
            w1 = pool.acquire(cmd, (0,), memory_cap_bytes=1 << 28)
            pid1 = w1.child.pid
            pool.release(w1)

            # Different memory cap must NOT reuse w1!
            w_other = pool.acquire(cmd, (0,), memory_cap_bytes=1 << 27)
            assert w_other.child.pid != pid1
            pool.release(w_other)

            # Same memory cap reuses w1 (uses becomes 1).
            w1_again = pool.acquire(cmd, (0,), memory_cap_bytes=1 << 28)
            assert w1_again.child.pid == pid1
            pool.release(w1_again)

            # After _MAX_POOL_CHUNKS=2 releases, w1 is retired and a fresh worker starts!
            w1_fresh = pool.acquire(cmd, (0,), memory_cap_bytes=1 << 28)
            assert w1_fresh.child.pid != pid1
            pool.release(w1_fresh)

    def test_lifetime_reset_can_shorten_idle_deadline(self):
        life = _memory_cap.Lifetime(3600.0)
        before = life.ends()
        life.reset(1.0)
        assert life.ends() < before - 3000.0

    def test_facts_of_rejects_duplicate_json_keys_and_nan(self):
        from datagrunt.pdf import DatagruntPDFError, pipeline

        with pytest.raises(DatagruntPDFError):
            pipeline._facts_of(b'F{"page_count": 1, "page_count": 2, "title": null, "author": null}')
        with pytest.raises(DatagruntPDFError):
            pipeline._facts_of(b'F{"page_count": 1, "title": NaN, "author": null}')

    def test_structured_json_caps_and_artifact_count_cap(self):
        from datagrunt.pdf import _bundle_load, codec, corpus

        assert codec._MAX_JSON_BYTES == 128 << 20
        assert _bundle_load._MAX_MANIFEST_BYTES == 32 << 20
        assert _bundle_load._MAX_DOCUMENT_JSON_BYTES == 128 << 20
        assert corpus._MAX_CORPUS_MANIFEST_BYTES == 32 << 20
        assert _bundle_load._MAX_ARTIFACTS == 100_000


class TestBundleAndSourceHardening:
    """PDF-M1 & PDF-L1: dir_fd O_NOFOLLOW walk, _publish re-verification, staging 0o700, _stream_sha256 EOF."""

    def test_publish_refuses_to_rmtree_concurrently_swapped_non_bundle(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        from datagrunt.pdf import bundle

        target = tmp_path / "target"
        target.mkdir()
        precious = target / "user_data.txt"
        precious.write_text("do not delete", encoding="utf-8")

        staging = tmp_path / ".staging_test"
        staging.mkdir(mode=0o700)
        (staging / "manifest.json").write_text("{}", encoding="utf-8")

        # Simulate TOCTOU: initial _refuse_unusable passes, then target is a non-bundle dir when renamed aside.
        monkeypatch.setattr(bundle, "_refuse_unusable", lambda _t: None)
        with pytest.raises(FileExistsError, match="non-bundle"):
            bundle._publish(staging, target, replace=True)
        # Original non-bundle directory and its data must be restored intact!
        assert precious.exists() and precious.read_text(encoding="utf-8") == "do not delete"

    @pytest.mark.skipif(os.name != "posix", reason="POSIX permissions check")
    def test_bundle_staging_dir_is_0700(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        import stat as stat_mod

        from datagrunt.pdf import bundle
        from datagrunt.pdf.pipeline import extract_document

        pdf = _clean_pdf(tmp_path)
        doc = extract_document(pdf, dpi=72, vision_dpi=72)
        seen_modes: list[int] = []
        real_staged = bundle._staged

        def spy_staged(document: object, staging: Path, *args: object, **kwargs: object) -> object:
            seen_modes.append(stat_mod.S_IMODE(staging.stat().st_mode))
            return real_staged(document, staging, *args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(bundle, "_staged", spy_staged)
        bundle.write_bundle(doc, tmp_path / "out_bundle", source=pdf, dpi=72, vision_dpi=72)
        assert seen_modes == [0o700]

    def test_stream_sha256_detects_concurrent_file_growth(self, tmp_path: Path):
        import io

        from datagrunt.pdf import PDFSourceChangedError, _source

        stream = io.BytesIO(b"1234567890")
        with pytest.raises(PDFSourceChangedError, match="grew past 5 bytes"):
            _source._stream_sha256(stream, 5, tmp_path / "grew.pdf")


class TestFilterLoaderAndEnvHardening:
    """PDF-M3, PDF-M5 & PDF-L1: Filter cap, 4300-digit regex, sandboxed dedup, env scrub, frozen sys_path, FIFO."""

    def test_stream_decode_rejects_over_16_filters_without_recursion_error(self):
        from datagrunt.pdf._stream_decode import Unchecked, decoded_length

        with pytest.raises(Unchecked, match="at most 16"):
            decoded_length(b"abc", ("ASCIIHexDecode",) * 17, limit=1024, charge=lambda _n: True)

    def test_read_filters_rejects_over_16_filters(self, monkeypatch: pytest.MonkeyPatch):
        from datagrunt.pdf._pdfium_common import PdfiumFailure
        from datagrunt.pdf._pdfium_images import read_filters

        monkeypatch.setattr(pdfium_c, "FPDFImageObj_GetImageFilterCount", lambda _img: 17)
        with pytest.raises(PdfiumFailure, match="17 filters; the bound is 16"):
            read_filters(object(), "object 0")

    def test_dedupable_streams_handles_5000_digit_length_without_value_error(self, tmp_path: Path):
        from datagrunt.pdf._loaders import _dedupable_streams

        giant_digits = b"9" * 5000
        pdf = tmp_path / "giant_len.pdf"
        pdf.write_bytes(
            b"%PDF-1.4\n1 0 obj\n<< /Type /XObject /Subtype /Image /Length "
            + giant_digits
            + b" >>\nstream\nabc\nendstream\nendobj\n"
            + giant_digits
            + b" 0 obj "
            + giant_digits
            + b" endobj\n"
        )
        # Must fail closed cleanly (frozenset()) instead of crashing with ValueError on int() conversion.
        assert _dedupable_streams(pdf, frozenset({"a" * 64})) == frozenset()

    def test_sandbox_resolved_picture_keys_runs_dedup_in_worker_and_preserves_dedup(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        from datagrunt.pdf import _loaders
        from datagrunt.pdf.pipeline import extract_document
        from pdf_tests.builders import RasterImage, solid_png

        png = solid_png(48, 32, (0.2, 0.5, 0.8))
        pdf = build_pdf(
            tmp_path / "repeated_logo.pdf",
            [
                PageSpec(items=(RasterImage(72.0, 200.0, 48.0, 32.0, png), TextRun("Page 1", x=72.0, y=100.0))),
                PageSpec(items=(RasterImage(72.0, 200.0, 48.0, 32.0, png), TextRun("Page 2", x=72.0, y=100.0))),
            ],
        )
        doc_unsandboxed = extract_document(pdf, dpi=72, vision_dpi=72, min_image_dimension=16, sandbox=False)
        doc_sandboxed = extract_document(pdf, dpi=72, vision_dpi=72, min_image_dimension=16, sandbox=True)

        reads_unsandboxed = [
            getattr(fig._loader, "__self__")
            for fig in doc_unsandboxed.figures
            if isinstance(getattr(fig._loader, "__self__", None), _loaders.FigureRead)
        ]
        reads_sandboxed = [
            getattr(fig._loader, "__self__")
            for fig in doc_sandboxed.figures
            if isinstance(getattr(fig._loader, "__self__", None), _loaders.FigureRead)
        ]
        assert len(reads_unsandboxed) == 2 and len(reads_sandboxed) == 2

        keys_unsandboxed = _loaders.resolved_picture_keys(reads_unsandboxed)
        assert keys_unsandboxed[0] == keys_unsandboxed[1]

        # For sandbox=True, caller-process _dedupable_streams MUST NOT be called!
        monkeypatch.setattr(
            _loaders,
            "_dedupable_streams",
            lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("caller must not scan raw PDF under sandbox=True")),
        )
        keys_sandboxed = _loaders.resolved_picture_keys(reads_sandboxed)
        # Worker-side dedup still proves both figures share the same key!
        assert keys_sandboxed[0] == keys_sandboxed[1]

    def test_worker_env_scrubs_secrets_and_preserves_validated_tessdata_and_locale(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        tess_dir = tmp_path / "tessdata"
        tess_dir.mkdir()
        monkeypatch.setenv("OPENAI_API_KEY", "sk-secret-value")
        monkeypatch.setenv("LD_PRELOAD", "/tmp/evil.so")
        monkeypatch.setenv("PYTHONPATH", "/tmp/evil_py")
        monkeypatch.setenv("LC_ALL", "C.UTF-8")
        monkeypatch.setenv("TESSDATA_PREFIX", str(tess_dir))

        w_env = _process.worker_env(own_group=True)
        assert "OPENAI_API_KEY" not in w_env
        assert "LD_PRELOAD" not in w_env
        assert "PYTHONPATH" not in w_env
        assert w_env.get("LC_ALL") == "C.UTF-8"
        assert w_env.get("TESSDATA_PREFIX") == str(tess_dir)
        assert w_env.get("_DATAGRUNT_PDF_WORKER_PGID") == "1"

        ocr_env = _process.worker_env(for_ocr=True)
        assert "OPENAI_API_KEY" not in ocr_env
        assert "LD_PRELOAD" not in ocr_env
        assert ocr_env.get("OMP_THREAD_LIMIT") == "1"
        assert ocr_env.get("TESSDATA_PREFIX") == str(tess_dir)
        assert "_DATAGRUNT_PDF_WORKER_PGID" not in ocr_env

        # Relative or non-existent TESSDATA_PREFIX must be stripped.
        monkeypatch.setenv("TESSDATA_PREFIX", "relative/tessdata")
        assert "TESSDATA_PREFIX" not in _process.worker_env(for_ocr=True)
        monkeypatch.setenv("TESSDATA_PREFIX", str(tmp_path / "missing_tessdata"))
        assert "TESSDATA_PREFIX" not in _process.worker_env(for_ocr=True)

    def test_sanitized_sys_path_strips_cwd_and_relative_entries(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setattr(sys, "path", ["", ".", "relative/dir", "/abs/one", "/abs/two"])
        assert _process.sanitized_sys_path() == ["/abs/one", "/abs/two"]
        import json

        payload = json.loads(_process.request_payload("pages", {}, 1 << 20))
        assert payload["sys_path"] == ["/abs/one", "/abs/two"]

    def test_frozen_mode_ignores_stdin_sys_path(self, monkeypatch: pytest.MonkeyPatch):
        original = ["/bundled/meipass", "/bundled/lib"]
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(sys, "path", list(original))
        _process._install_sys_path(["/attacker/injected"])
        assert sys.path == original

    @pytest.mark.skipif(os.name != "posix", reason="POSIX FIFO check")
    def test_elements_read_asset_and_band_files_refuse_fifo_without_blocking(self, tmp_path: Path):
        from datagrunt.pdf import DatagruntPDFError, elements

        fifo = tmp_path / "pipe.png"
        os.mkfifo(fifo)
        with pytest.raises(DatagruntPDFError, match="not a regular file"):
            elements._read_asset_file(fifo)
        with pytest.raises(DatagruntPDFError, match="not a regular file"):
            elements._read_band_files("page 1", (fifo,))

    def test_write_with_timeout_kills_stalled_stdin_reader(self):
        # Child never reads stdin; write > OS pipe buffer (2 MiB) must time out and kill child promptly.
        child, stderr = _process.start_worker([sys.executable, "-c", "import time; time.sleep(60)"])
        try:
            assert child.stdin is not None
            t0 = time.monotonic()
            ok = _process.write_with_timeout(child, child.stdin, b"x" * (2 << 20), 0.3, close=True)
            elapsed = time.monotonic() - t0
            assert ok is False
            assert elapsed < 10.0
        finally:
            child.kill()
            _process.close_pipes(child)
            _process.reaped(child, 5.0)
            stderr.finish(5.0)


def _annotated_text_pdf(tmp_path: Path, name: str = "annot_text.pdf") -> Path:
    """A 400 x 300 pt page with a stamp/free-text annotation drawing readable text in its appearance stream."""
    appearance = b"BT /F1 24 Tf 10 30 Td (STAMP APPROVED 9421) Tj ET"
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 400 300] /Contents 4 0 R /Annots [5 0 R] >>",
        b"<< /Length 0 >>\nstream\n\nendstream",
        b"<< /Type /Annot /Subtype /Stamp /Rect [40 120 360 200] /F 4 /AP << /N 6 0 R >> >>",
        b"<< /Type /XObject /Subtype /Form /BBox [0 0 320 80] "
        b"/Resources << /Font << /F1 << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> >> >> "
        b"/Length %d >>\nstream\n%s\nendstream" % (len(appearance), appearance),
    ]
    return hand_written_pdf(tmp_path / name, objects)


class TestFunctionalParity:
    """Mandatory functional parity between sandbox=False (fast in-process + selective escalation) and sandbox=True."""

    def test_digital_multipage_extraction_bundle_and_corpus_parity(self, tmp_path: Path):
        from datagrunt.pdf.bundle import load_bundle, write_bundle
        from datagrunt.pdf.corpus import extract_corpus, load_corpus
        from datagrunt.pdf.pipeline import extract_document
        from pdf_tests.builders import RasterImage, solid_png

        png = solid_png(48, 32, (0.1, 0.3, 0.6))
        pdf = build_pdf(
            tmp_path / "report.pdf",
            [
                PageSpec(
                    items=(
                        TextRun("Quarterly Financial Summary", x=72.0, y=720.0, size=18.0),
                        TextRun("Revenue increased by 14.2 percent across all regions.", x=72.0, y=680.0, size=11.0),
                        RasterImage(72.0, 400.0, 48.0, 32.0, png),
                    )
                ),
                PageSpec(
                    items=(
                        TextRun("Regional Breakdown", x=72.0, y=720.0, size=18.0),
                        TextRun("North America and Europe exceeded forecast targets.", x=72.0, y=680.0, size=11.0),
                        RasterImage(72.0, 400.0, 48.0, 32.0, png),
                    )
                ),
            ],
        )

        doc_fast = extract_document(pdf, dpi=72, vision_dpi=72, min_image_dimension=16, sandbox=False)
        doc_sand = extract_document(pdf, dpi=72, vision_dpi=72, min_image_dimension=16, sandbox=True)

        assert doc_fast.to_markdown() == doc_sand.to_markdown()
        assert [p.route for p in doc_fast.pages] == [p.route for p in doc_sand.pages]
        assert [p.status for p in doc_fast.pages] == [p.status for p in doc_sand.pages]
        assert [p.quality for p in doc_fast.pages] == [p.quality for p in doc_sand.pages]
        assert [len(p.elements) for p in doc_fast.pages] == [len(p.elements) for p in doc_sand.pages]
        assert [e.to_markdown() for e in doc_fast.elements] == [e.to_markdown() for e in doc_sand.elements]
        assert [f.sha256 for f in doc_fast.figures] == [f.sha256 for f in doc_sand.figures]
        assert [f.read_bytes() for f in doc_fast.figures] == [f.read_bytes() for f in doc_sand.figures]

        # Bundle round-trip parity
        b_fast = write_bundle(doc_fast, tmp_path / "b_fast", source=pdf, dpi=72, vision_dpi=72, sandbox=False)
        b_sand = write_bundle(doc_sand, tmp_path / "b_sand", source=pdf, dpi=72, vision_dpi=72, sandbox=True)
        loaded_fast = load_bundle(tmp_path / "b_fast")
        loaded_sand = load_bundle(tmp_path / "b_sand")
        assert (tmp_path / "b_fast" / "markdown" / "document.md").read_bytes() == (
            tmp_path / "b_sand" / "markdown" / "document.md"
        ).read_bytes()
        assert loaded_fast.to_markdown().replace(str(tmp_path / "b_fast"), "<B>") == loaded_sand.to_markdown().replace(
            str(tmp_path / "b_sand"), "<B>"
        )
        assert [f.sha256 for f in b_fast.figures] == [f.sha256 for f in b_sand.figures]
        assert [f.read_bytes() for f in loaded_fast.figures] == [f.read_bytes() for f in loaded_sand.figures]

        # Corpus round-trip parity
        c_fast = extract_corpus(pdf, tmp_path / "c_fast", dpi=72, vision_dpi=72, min_image_dimension=16, sandbox=False)
        c_sand = extract_corpus(pdf, tmp_path / "c_sand", dpi=72, vision_dpi=72, min_image_dimension=16, sandbox=True)
        assert load_corpus(tmp_path / "c_fast").entries[0].doc_id == load_corpus(tmp_path / "c_sand").entries[0].doc_id
        assert c_fast.entries[0].page_count == c_sand.entries[0].page_count
        assert c_fast.entries[0].degraded_pages == c_sand.entries[0].degraded_pages
        assert c_fast.entries[0].image_only_pages == c_sand.entries[0].image_only_pages

    def test_jbig2_and_annotation_render_and_ocr_parity_across_sandbox_modes(self, tmp_path: Path):
        from datagrunt.pdf import _loaders
        from datagrunt.pdf.pipeline import extract_document

        # 1. JBIG2 render parity (pixel-for-pixel identical between sandbox=False escalated and sandbox=True)
        jbig2_pdf = _jbig2_page_pdf(tmp_path)
        draw_jbig2_fast = _loaders.PageDraw(
            source=jbig2_pdf, page_index=0, dpi=72, width_pt=400.0, height_pt=300.0, sandbox=False
        ).png_bytes()
        draw_jbig2_sand = _loaders.PageDraw(
            source=jbig2_pdf, page_index=0, dpi=72, width_pt=400.0, height_pt=300.0, sandbox=True
        ).png_bytes()
        assert draw_jbig2_fast == draw_jbig2_sand

        # 2. Annotation render parity (pixel-for-pixel identical between sandbox=False escalated and sandbox=True)
        annot_pdf = _annotated_text_pdf(tmp_path)
        draw_annot_fast = _loaders.PageDraw(
            source=annot_pdf, page_index=0, dpi=150, width_pt=400.0, height_pt=300.0, sandbox=False
        ).png_bytes()
        draw_annot_sand = _loaders.PageDraw(
            source=annot_pdf, page_index=0, dpi=150, width_pt=400.0, height_pt=300.0, sandbox=True
        ).png_bytes()
        assert draw_annot_fast == draw_annot_sand

        # 3. Build a real JBIG2 text scan and verify render parity unconditionally (and OCR parity with tesseract)
        from PIL import Image

        from pdf_tests.test_ocr_scans import LINES
        from pdf_tests.test_ocr_scans import rendered as rendered_scan

        digital_scan = build_pdf(tmp_path / "digital_scan.pdf", [PageSpec(items=LINES)])
        scan_page = rendered_scan(digital_scan)
        scan_gray = Image.frombytes("L", (scan_page.px_width, scan_page.px_height), scan_page.pixels)
        scan_bilevel = scan_gray.point(lambda value: 255 if value > 160 else 0).convert("1")
        scan_content = b"q 612 0 0 792 0 0 cm /Im Do Q"
        jbig2_scan_data = jbig2(scan_bilevel)
        jbig2_text_pdf = hand_written_pdf(
            tmp_path / "jbig2_scan.pdf",
            [
                b"<< /Type /Catalog /Pages 2 0 R >>",
                b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
                b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R "
                b"/Resources << /XObject << /Im 5 0 R >> >> >>",
                b"<< /Length %d >>\nstream\n%s\nendstream" % (len(scan_content), scan_content),
                b"<< /Type /XObject /Subtype /Image %s /Length %d >>\nstream\n"
                % (jbig2_entries(*scan_bilevel.size), len(jbig2_scan_data))
                + jbig2_scan_data
                + b"\nendstream",
            ],
        )
        draw_jbig2_text_fast = _loaders.PageDraw(
            source=jbig2_text_pdf, page_index=0, dpi=150, width_pt=612.0, height_pt=792.0, sandbox=False
        ).png_bytes()
        draw_jbig2_text_sand = _loaders.PageDraw(
            source=jbig2_text_pdf, page_index=0, dpi=150, width_pt=612.0, height_pt=792.0, sandbox=True
        ).png_bytes()
        assert draw_jbig2_text_fast == draw_jbig2_text_sand

        # 4. Full vision OCR parity on annotated page and JBIG2 text scan when tesseract is installed
        if ocr.tesseract_available():
            annot_doc_fast = extract_document(annot_pdf, ocr="always", dpi=150, vision_dpi=150, sandbox=False)
            annot_doc_sand = extract_document(annot_pdf, ocr="always", dpi=150, vision_dpi=150, sandbox=True)
            assert annot_doc_fast.to_markdown() == annot_doc_sand.to_markdown()
            assert [p.route for p in annot_doc_fast.pages] == ["vision"]
            assert [p.route for p in annot_doc_sand.pages] == ["vision"]
            assert "9421" in annot_doc_fast.to_markdown()
            assert "9421" in annot_doc_sand.to_markdown()

            jbig2_doc_fast = extract_document(jbig2_text_pdf, ocr="always", dpi=150, vision_dpi=150, sandbox=False)
            jbig2_doc_sand = extract_document(jbig2_text_pdf, ocr="always", dpi=150, vision_dpi=150, sandbox=True)
            assert jbig2_doc_fast.to_markdown() == jbig2_doc_sand.to_markdown()
            assert len(jbig2_doc_fast.to_markdown().strip()) > 0


class TestAdditionalHardeningBoundaries:
    """Extra boundary tests for corpus worker cap, pool bootstrap validation, and bundle dir_fd/artifact caps."""

    def test_corpus_worker_main_applies_memory_cap_before_reading_stdin(self, monkeypatch: pytest.MonkeyPatch):
        import io

        from datagrunt.pdf import corpus

        capped: list[tuple[int, float]] = []

        def fake_cap(cap_bytes: int, timeout_s: float) -> _memory_cap.Lifetime:
            capped.append((cap_bytes, timeout_s))
            return _memory_cap.Lifetime(timeout_s)

        class FakeStdin:
            buffer = io.BytesIO(b"")

        monkeypatch.setattr(corpus, "apply_memory_cap", fake_cap)
        monkeypatch.setattr(sys, "stdin", FakeStdin())
        out = io.BytesIO()
        corpus._corpus_worker_main(out)
        assert len(capped) == 1
        assert capped[0][0] > 0

    def test_pool_bootstrap_rejects_relative_and_non_list_sys_path(self):
        from datagrunt.pdf import pipeline

        for bad_line in (b'[""]\n', b'["relative/dir"]\n', b'{"not": "list"}\n'):
            proc = subprocess.run(
                [sys.executable, "-I", "-c", pipeline._POOL_BOOTSTRAP],
                input=bad_line,
                capture_output=True,
                timeout=10,
                check=False,
            )
            assert proc.returncode != 0
            assert b"invalid pool sys_path" in proc.stderr

    @pytest.mark.skipif(os.name != "posix", reason="POSIX symlink check")
    def test_bundle_opened_rejects_symlinked_intermediate_directory_via_dir_fd(self, tmp_path: Path):
        from datagrunt.pdf import BundleCorruptError, _bundle_load

        bundle_root = tmp_path / "bundle"
        bundle_root.mkdir()
        inner_dir = bundle_root / "real_images"
        inner_dir.mkdir()
        (inner_dir / "pic.png").write_bytes(b"png")
        (bundle_root / "images").symlink_to(inner_dir)

        with pytest.raises(BundleCorruptError, match="is a symlink"):
            _bundle_load._opened(bundle_root, "images/pic.png")

    def test_bundle_listed_artifacts_enforces_artifact_count_limit(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        from datagrunt.pdf import _bundle_load, bundle

        monkeypatch.setattr(bundle, "_MAX_ARTIFACTS", 2)
        items = [
            {"path": "json/document.json", "size": 10, "sha256": "a" * 64},
            {"path": "json/elements.jsonl", "size": 10, "sha256": "b" * 64},
            {"path": "markdown/document.md", "size": 10, "sha256": "c" * 64},
        ]
        with pytest.raises(ValueError, match="over the 2-artifact limit"):
            _bundle_load._listed_artifacts(items, tmp_path)

    def test_bundle_load_artifact_total_and_document_json_caps(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        from datagrunt.pdf import _bundle_load, bundle

        monkeypatch.setattr(bundle, "_MAX_DOCUMENT_JSON_BYTES", 50)
        with pytest.raises(ValueError, match="document JSON limit"):
            _bundle_load._artifact_entry(
                "artifacts[0]",
                {"path": "json/document.json", "size": 51, "sha256": "a" * 64},
                tmp_path,
            )

        monkeypatch.setattr(bundle, "_MAX_DOCUMENT_JSON_BYTES", 1024)
        monkeypatch.setattr(bundle, "_MAX_TOTAL_ARTIFACT_BYTES", 100)
        items = [
            {"path": "json/document.json", "size": 60, "sha256": "a" * 64},
            {"path": "json/elements.jsonl", "size": 50, "sha256": "b" * 64},
            {"path": "markdown/document.md", "size": 10, "sha256": "c" * 64},
        ]
        with pytest.raises(ValueError, match="over the 100-byte limit"):
            _bundle_load._listed_artifacts(items, tmp_path)

    def test_bundle_load_reparse_and_non_dirfd_fallback_paths(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        from types import SimpleNamespace

        from datagrunt.pdf import BundleCorruptError, _bundle_load

        regular = tmp_path / "regular.txt"
        regular.write_bytes(b"ok")
        assert _bundle_load._is_reparse_or_symlink(os.lstat(regular)) is False
        fake_reparse = SimpleNamespace(
            st_mode=os.lstat(regular).st_mode, st_file_attributes=_bundle_load._REPARSE_POINT
        )
        assert _bundle_load._is_reparse_or_symlink(fake_reparse) is True  # type: ignore[arg-type]

        # Exercise POSIX walk error paths when root/intermediate/leaf fail.
        if os.name == "posix":
            with pytest.raises(BundleCorruptError, match="is missing"):
                _bundle_load._opened_posix_walk(tmp_path / "missing_root", "manifest.json")
            with pytest.raises(BundleCorruptError, match="cannot be opened"):
                _bundle_load._opened_posix_walk(regular, "manifest.json")
            bundle_dir = tmp_path / "bposix"
            bundle_dir.mkdir()
            (bundle_dir / "notadir").write_bytes(b"file")
            with pytest.raises(BundleCorruptError, match="is missing"):
                _bundle_load._opened_posix_walk(bundle_dir, "absent/doc.json")
            with pytest.raises(BundleCorruptError, match="cannot be opened"):
                _bundle_load._opened_posix_walk(bundle_dir, "notadir/doc.json")

        # Exercise the non-dir_fd fallback in _opened + _refuse_symlinked_directories.
        monkeypatch.setattr(os, "supports_dir_fd", set())
        root = tmp_path / "fallback_bundle"
        (root / "json").mkdir(parents=True)
        doc_path = root / "json" / "document.json"
        doc_path.write_bytes(b"{}")

        fd = _bundle_load._opened(root, "json/document.json")
        try:
            assert os.read(fd, 10) == b"{}"
        finally:
            os.close(fd)

        with pytest.raises(BundleCorruptError, match="is missing"):
            _bundle_load._opened(root, "json/missing.json")
        with pytest.raises(BundleCorruptError, match="is missing"):
            _bundle_load._opened(root, "no_such_dir/missing.json")

        if os.name == "posix":
            sym_leaf = root / "json" / "link.json"
            sym_leaf.symlink_to(doc_path)
            with pytest.raises(BundleCorruptError, match="is a symlink"):
                _bundle_load._opened(root, "json/link.json")
            sym_dir = root / "linked_dir"
            sym_dir.symlink_to(root / "json")
            with pytest.raises(BundleCorruptError, match="is a symlink"):
                _bundle_load._opened(root, "linked_dir/document.json")

        # Simulate dev/ino swap between lstat and fstat in fallback path.
        real_fstat = os.fstat

        def swapped_fstat(descriptor: int) -> object:
            st = real_fstat(descriptor)
            return SimpleNamespace(st_dev=st.st_dev, st_ino=st.st_ino + 1)

        with monkeypatch.context() as mp:
            mp.setattr(os, "fstat", swapped_fstat)
            with pytest.raises(BundleCorruptError, match="changed while being opened"):
                _bundle_load._opened(root, "json/document.json")

    def test_figure_worker_main_dedup_and_error_paths(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        import io
        import json

        from datagrunt.pdf import _figure_worker
        from pdf_tests.builders import RasterImage, solid_png

        monkeypatch.setattr(_figure_worker, "apply_memory_cap", lambda _cap, _timeout: None)

        # Build a PDF with an embedded image for real dedup + single-figure worker replies.
        png = solid_png(32, 32, (0.2, 0.5, 0.8))
        pdf = build_pdf(
            tmp_path / "figs.pdf",
            [PageSpec(items=(RasterImage(72.0, 400.0, 32.0, 32.0, png),))],
        )

        # 1. Valid dedup request
        out = io.BytesIO()
        _figure_worker._worker_main(
            {"source": str(pdf), "memory_cap_bytes": 1 << 28, "timeout_s": 10.0, "candidate_shas": ["a" * 64]},
            out,
        )
        out.seek(0)
        reply = _process.read_message(out, 1 << 20)
        assert reply is not None and reply[:1] == _figure_worker._DEDUP
        assert json.loads(reply[1:].decode("ascii")) == []

        # 2. Invalid dedup keys and non-list candidate_shas
        for bad_dedup in (
            {"candidate_shas": [], "source": str(pdf)},
            {"source": str(pdf), "memory_cap_bytes": 1 << 20, "timeout_s": 5.0, "candidate_shas": "not-a-list"},
        ):
            buf = io.BytesIO()
            _figure_worker._worker_main(bad_dedup, buf)
            buf.seek(0)
            err = _process.read_message(buf, 1 << 20)
            assert err is not None and err[:1] == _figure_worker._ERROR

        # 3. Malformed figure request shapes
        for bad_req in (
            "not-a-dict",
            {
                "source": str(pdf),
                "password": None,
                "kind": "png",
                "memory_cap_bytes": 1 << 20,
                "timeout_s": 5.0,
                "figures": [],
            },
            {
                "source": str(pdf),
                "password": None,
                "kind": "png",
                "memory_cap_bytes": 1 << 20,
                "timeout_s": 5.0,
                "figures": ["bad-pair"],
            },
        ):
            buf = io.BytesIO()
            _figure_worker._worker_main(bad_req, buf)
            buf.seek(0)
            err = _process.read_message(buf, 1 << 20)
            assert err is not None and err[:1] == _figure_worker._ERROR

        # 4. Open failure fans out one error per figure in the batch
        fig_dict = {
            "bbox": [72.0, 360.0, 104.0, 392.0],
            "px_width": 32,
            "px_height": 32,
            "declared_px": [32, 32],
            "object_index": 0,
            "raw_sha256": "0" * 64,
            "filters": ["FlateDecode"],
            "bits_per_pixel": 24,
            "colorspace": "DeviceRGB",
            "icc_sha256": None,
        }
        missing_req = {
            "source": str(tmp_path / "does_not_exist.pdf"),
            "password": None,
            "kind": "png",
            "memory_cap_bytes": 1 << 28,
            "timeout_s": 10.0,
            "figures": [[0, fig_dict], [0, fig_dict]],
        }
        buf = io.BytesIO()
        _figure_worker._worker_main(missing_req, buf)
        buf.seek(0)
        r1 = _process.read_message(buf, 1 << 20)
        r2 = _process.read_message(buf, 1 << 20)
        assert r1 is not None and r1[:1] == _figure_worker._ERROR
        assert r2 is not None and r2[:1] == _figure_worker._ERROR

        # 5. apply_memory_cap failure fans out errors without opening PDF
        monkeypatch.setattr(
            _figure_worker, "apply_memory_cap", lambda _cap, _timeout: (_ for _ in ()).throw(RuntimeError("cap failed"))
        )
        buf = io.BytesIO()
        _figure_worker._worker_main(missing_req, buf)
        buf.seek(0)
        r1 = _process.read_message(buf, 1 << 20)
        assert r1 is not None and r1[:1] == _figure_worker._ERROR
        assert b"cap failed" in r1

    def test_render_worker_defensive_branches(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        import io

        from datagrunt.pdf.render import RenderFailed, RenderRefused

        pdf = _clean_pdf(tmp_path)

        # _page_has_annotations fails closed on missing symbol or exception
        with open_document(pdf) as handle, loaded_page(handle, 0) as (page, geometry):
            monkeypatch.setattr(pdfium_c, "FPDFPage_GetAnnotCount", None)
            assert _render_worker._page_has_annotations(page.raw) is True
            monkeypatch.setattr(
                pdfium_c, "FPDFPage_GetAnnotCount", lambda _p: (_ for _ in ()).throw(RuntimeError("boom"))
            )
            assert _render_worker._page_has_annotations(page.raw) is True
            monkeypatch.undo()

            # _check_pixel_cap raises MemoryError over cap
            with pytest.raises(MemoryError, match="over 10-byte cap"):
                _render_worker._check_pixel_cap(geometry, 72, 1, 10)

            # draw_open_page_in_process: empty image_items with needs_sandbox=None stays in-process
            drawn = _render_worker.draw_open_page_in_process(
                page, geometry, [], [], None, pdf, dpi=72, needs_sandbox=None, annotations=False
            )
            assert drawn.px_width == 612

            # draw_open_page_in_process: over _MAX_GUARD_OBJECTS refuses
            monkeypatch.setattr(_render_worker, "_MAX_GUARD_OBJECTS", 0)
            with pytest.raises(RenderRefused, match="over the walk's 0-object bound"):
                _render_worker.draw_open_page_in_process(
                    page,
                    geometry,
                    [(object(), -1)],
                    [],
                    None,
                    pdf,
                    dpi=72,  # type: ignore[list-item]
                )
            monkeypatch.undo()

            # draw_open_page_in_process: generic error wrapped as RenderFailed
            monkeypatch.setattr(
                _render_worker, "_draw", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("draw boom"))
            )
            with pytest.raises(RenderFailed, match="draw boom"):
                _render_worker.draw_open_page_in_process(
                    page, geometry, [], [], None, pdf, dpi=72, needs_sandbox=False, annotations=False
                )
            monkeypatch.undo()

        # draw_loaded_in_process rejects non-DocumentHandle and propagates RenderRefused
        with pytest.raises(TypeError, match="DocumentHandle"):
            _render_worker.draw_loaded_in_process("not-a-handle", pdf, 0, dpi=72)  # type: ignore[arg-type]

        with open_document(pdf) as handle:
            monkeypatch.setattr(
                _render_worker,
                "image_render_check",
                lambda *a, **kw: ("refused by test", False),
            )
            with pytest.raises(RenderRefused, match="refused by test"):
                _render_worker.draw_loaded_in_process(handle, pdf, 0, dpi=72)
            monkeypatch.undo()

        # _worker_main in-process: clean render sends _PIXELS, refusal sends _REFUSED
        monkeypatch.setattr(_render_worker, "apply_memory_cap", lambda _cap, _timeout: None)
        req = {
            "source": str(pdf),
            "page_index": 0,
            "dpi": 72,
            "password": None,
            "memory_cap_bytes": 1 << 28,
            "timeout_s": 10.0,
            "annotations": False,
        }
        out = io.BytesIO()
        _render_worker._worker_main(req, out)
        out.seek(0)
        head = _process.read_message(out, 1 << 20)
        assert head is not None and head[:1] == render._PIXELS

        monkeypatch.setattr(
            _render_worker, "_render_guarded", lambda *a, **kw: (_ for _ in ()).throw(RenderRefused("refused"))
        )
        out2 = io.BytesIO()
        _render_worker._worker_main(req, out2)
        out2.seek(0)
        head2 = _process.read_message(out2, 1 << 20)
        assert head2 is not None and head2[:1] == render._REFUSED

    def test_process_error_payload_and_env_edge_cases(self, monkeypatch: pytest.MonkeyPatch):
        import json

        from datagrunt.pdf import DatagruntPDFError

        # _validated_tessdata_prefix handles OSError from os.path.isdir
        monkeypatch.setattr(os.path, "isdir", lambda _p: (_ for _ in ()).throw(OSError("bad stat")))
        assert _process._validated_tessdata_prefix("/tmp") is None
        monkeypatch.undo()

        # missing_extra_reply rejects non-extra ImportError
        with pytest.raises(ValueError, match="not a missing"):
            _process.missing_extra_reply(ImportError("no module", name="nonexistent_pkg"))

        # Strict JSON error decoding rejects duplicate keys, NaN, bad metadata, extra fields
        bad_payloads = [
            b'{"module":"builtins","module":"builtins","type":"ValueError","message":"x"}',
            b'{"module":"builtins","type":"ValueError","message":NaN}',
            json.dumps({"module": 1, "type": "ValueError", "message": "x"}).encode(),
            json.dumps(
                {"module": "datagrunt.pdf.exceptions", "type": "PDFCorruptError", "message": "x", "errno": 1}
            ).encode(),
            json.dumps({"module": "builtins", "type": "OSError", "message": "x", "name": "bad"}).encode(),
            json.dumps({"module": "builtins", "type": "OSError", "message": "x", "errno": "bad"}).encode(),
            json.dumps({"module": "builtins", "type": "OSError", "message": "x", "strerror": 1}).encode(),
            json.dumps({"module": "builtins", "type": "OSError", "message": "x", "filename": 1}).encode(),
            json.dumps({"module": "builtins", "type": "ImportError", "message": "x", "errno": 1}).encode(),
            json.dumps({"module": "builtins", "type": "ImportError", "message": "x", "name": 1}).encode(),
            json.dumps({"module": "builtins", "type": "ValueError", "message": "x", "name": "extra"}).encode(),
        ]
        for payload in bad_payloads:
            err = _process.read_error(payload, "worker")
            assert isinstance(err, DatagruntPDFError)

        # Message-only OSError reconstructs cleanly
        os_err = _process.read_error(
            json.dumps({"module": "builtins", "type": "OSError", "message": "plain os error"}).encode(), "worker"
        )
        assert isinstance(os_err, OSError) and str(os_err) == "plain os error"

    def test_ocr_pdeathsig_preexec_normal_and_reparent_guard(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setattr(ocr, "_PRCTL", None)
        assert ocr._pdeathsig_preexec(1234) is None

        prctl_calls: list[tuple[int, int]] = []
        kill_calls: list[tuple[int, int]] = []

        def fake_prctl(opt: int, arg2: int, _a3: int, _a4: int, _a5: int) -> int:
            prctl_calls.append((opt, arg2))
            return 0

        monkeypatch.setattr(ocr, "_PRCTL", fake_prctl)
        monkeypatch.setattr(os, "getppid", lambda: 999)
        monkeypatch.setattr(os, "kill", lambda pid, sig: kill_calls.append((pid, sig)))

        fn = ocr._pdeathsig_preexec(999)
        assert fn is not None
        fn()
        assert prctl_calls == [(ocr._PR_SET_PDEATHSIG, int(signal.SIGKILL))]
        assert kill_calls == []

        # If parent already changed before prctl, self-SIGKILL fires.
        fn_reparented = ocr._pdeathsig_preexec(888)
        assert fn_reparented is not None
        fn_reparented()
        assert kill_calls == [(os.getpid(), signal.SIGKILL)]

    def test_elements_asset_open_directory_and_growing_file_guards(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        from datagrunt.pdf import DatagruntPDFError, elements

        folder = tmp_path / "as_dir"
        folder.mkdir()
        with pytest.raises(DatagruntPDFError, match="not a regular file"):
            elements._open_regular_asset(folder, "owner: ")

        # Simulate Windows PermissionError when opening a directory
        monkeypatch.setattr(os, "open", lambda *_a, **_kw: (_ for _ in ()).throw(PermissionError("denied")))
        with pytest.raises(DatagruntPDFError, match="not a regular file"):
            elements._open_regular_asset(folder, "owner: ")
        monkeypatch.undo()

        # Simulate a file growing past _MAX_ASSET_BYTES between fstat and read
        small = tmp_path / "growing.bin"
        small.write_bytes(b"1234567890")
        monkeypatch.setattr(elements, "_MAX_ASSET_BYTES", 10)
        monkeypatch.setattr(elements, "_read_fd_capped", lambda fd, _cap: (os.close(fd), b"x" * 11)[1])
        with pytest.raises(DatagruntPDFError, match="grew past"):
            elements._read_asset_file(small)

    def test_pipeline_facts_and_progress_validation_and_loaders_error_paths(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        from datagrunt.pdf import DatagruntPDFError, _loaders, pipeline
        from datagrunt.pdf._image_facts import RawImage

        # pipeline._facts_of and _started_index validation branches
        with pytest.raises(DatagruntPDFError, match="before its facts"):
            pipeline._facts_of(b"X{}")
        with pytest.raises(DatagruntPDFError, match="without a page count"):
            pipeline._facts_of(pipeline._FACTS + b"[1,2]")
        with pytest.raises(DatagruntPDFError, match="without a page count"):
            pipeline._facts_of(pipeline._FACTS + b'{"page_count": 0}')
        with pytest.raises(DatagruntPDFError, match="not text"):
            pipeline._facts_of(pipeline._FACTS + b'{"page_count": 1, "title": 42}')
        with pytest.raises(DatagruntPDFError, match="progress message of"):
            pipeline._started_index(pipeline._STARTED + b"\x00", (0,), "worker")
        with pytest.raises(DatagruntPDFError, match="not one of its pages"):
            pipeline._started_index(pipeline._STARTED + pipeline._INDEX.pack(5), (0, 1), "worker")

        # _loaders defensive error branches
        raw_img = RawImage(
            bbox=(0.0, 0.0, 10.0, 10.0),
            px_width=10,
            px_height=10,
            declared_px=(10, 10),
            object_index=0,
            raw_sha256="a" * 64,
            filters=("FlateDecode",),
            bits_per_pixel=8,
            colorspace="DeviceGray",
        )
        missing_read = _loaders.FigureRead(source=tmp_path / "missing.pdf", page_index=0, image=raw_img, sandbox=False)
        outcomes = list(_loaders._in_process_figure_outcomes([missing_read], "png"))
        assert len(outcomes) == 1 and isinstance(outcomes[0], OSError)

        sand_read = _loaders.FigureRead(source=tmp_path / "missing.pdf", page_index=0, image=raw_img, sandbox=True)
        monkeypatch.setattr(_loaders, "worker_command", lambda: (_ for _ in ()).throw(_process.NoInterpreter("frozen")))
        outcomes_no_interp = list(_loaders._worker_outcomes([sand_read], "png"))
        assert len(outcomes_no_interp) == 1 and isinstance(outcomes_no_interp[0], DatagruntPDFError)
        monkeypatch.undo()

        monkeypatch.setattr(_loaders, "start_worker", lambda _cmd: (_ for _ in ()).throw(OSError("spawn fail")))
        outcomes_spawn = list(_loaders._worker_outcomes([sand_read], "png"))
        assert len(outcomes_spawn) == 1 and isinstance(outcomes_spawn[0], DatagruntPDFError)
        monkeypatch.undo()

        class DummyChild:
            killed = False
            stdin = None
            stdout = None

            def kill(self) -> None:
                self.killed = True

        dummy = DummyChild()
        with pytest.raises(ValueError, match="stdin must be a pipe"):
            _loaders._write_request(dummy, None, b"{}")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="stdout must be a pipe"):
            list(_loaders._answers(dummy, None, [sand_read], 0.0))  # type: ignore[arg-type]

        monkeypatch.setattr(_loaders, "next_reply", lambda *_a, **_kw: (b"?", False))
        lost = _loaders._answer(dummy, None, time.monotonic() + 5.0, 5.0)  # type: ignore[arg-type]
        assert isinstance(lost, _loaders._Lost) and "unknown kind" in lost.why and dummy.killed

        monkeypatch.setattr(
            _loaders, "next_reply", lambda *_a, **_kw: (_ for _ in ()).throw(_process.MessageTooLong("huge"))
        )
        lost2 = _loaders._answer(dummy, None, time.monotonic() + 5.0, 5.0)  # type: ignore[arg-type]
        assert isinstance(lost2, _loaders._Lost) and "huge" in lost2.why
