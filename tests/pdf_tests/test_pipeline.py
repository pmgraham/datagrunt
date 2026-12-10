"""Tests for the v5 document pipeline (#372, A8a): ``datagrunt.pdf.pipeline``.

Fixtures are built with the ReportLab toolkit (``pdf_tests.builders``): a
corrupt page with ``break_page``, an encrypted PDF with ``user_password``,
and a split table with A4b's own table fixtures. A stage that raises is a
``monkeypatch`` of the pipeline's module name for it.
"""

import dataclasses
import hashlib
import io
import json
import os
import pickle
import random
import re
import subprocess
import sys
import threading
import time
import types
from functools import partial
from pathlib import Path

import pypdfium2.raw as pdfium_c
import pytest
from PIL import Image

from datagrunt.pdf import (
    DatagruntPDFError,
    PDFCorruptError,
    PDFEncryptedError,
    _page_ipc,
    _page_worker,
    _process,
    _source,
    pdfium_engine,
    pipeline,
)
from datagrunt.pdf._memory_cap import Lifetime
from datagrunt.pdf._page_worker import extract_page_at
from datagrunt.pdf.assembly import _VISION_NOTE, assemble_page
from datagrunt.pdf.elements import DocumentMetadata, Figure, KeyValue, Page, Paragraph, PDFDocument
from datagrunt.pdf.exceptions import PDFSourceChangedError
from datagrunt.pdf.layout import find_lattice_tables
from datagrunt.pdf.pdfium_engine import (
    PageFailure,
    document_metadata,
    extract_page,
    open_document,
    recover_dropped_text,
)
from datagrunt.pdf.pipeline import PDFSource, PipelineOptions, SourceIdentity, extract_document
from datagrunt.pdf.quality import assess_page
from datagrunt.pdf.scope import apply_scope
from datagrunt.pdf.vision import VisionOptions, vision_page
from pdf_tests.builders import Line, PageSpec, RasterImage, TextRun, break_page, build_pdf, solid_png
from pdf_tests.test_layout_lattice import rules as lattice_rules
from pdf_tests.test_layout_lattice import written
from pdf_tests.test_layout_stream_tables import body_text, table_runs
from pdf_tests.test_ocr import fake_tesseract, needs_tesseract, posix_only, row, tsv
from pdf_tests.test_ocr_scans import LINES, TOKENS, png_of, rendered
from pdf_tests.test_pdfium_extract_page import failing
from pdf_tests.test_pdfium_spans import content_page
from pdf_tests.test_routing import BROKEN_LINE, MAPPED_LINE, garbled, garbled_page

LATTICE_XS = (50.0, 150.0, 250.0, 350.0)
PARTS = (("Part", "Qty", "Price"), ("Bolt", "4", "0.10"), ("Nut", "12", "0.05"))
# A 64 x 32 px image: a figure at min_image_dimension 32, none at 40 (the default).
PNG = solid_png(64, 32, (0.2, 0.4, 0.6))
DEFAULT_SIZE_NOTE = "; 612 x 792 pt is pdfium's default page size, not this page's"
BODY_TEXT = "The woodland is vast and its creatures many, each with its own purpose and its own ambitions."


def mixed_page(top: float = 60.0) -> PageSpec:
    """A heading, prose, an image, a ruled table and a borderless one, top to bottom."""
    ys = tuple(top + offset for offset in (280.0, 300.0, 320.0, 340.0))
    return PageSpec(
        items=(
            TextRun("Parts list", 72.0, top, size=18.0),
            *body_text(top + 30.0),
            RasterImage(72.0, top + 90.0, 128.0, 64.0, PNG),
            *lattice_rules(LATTICE_XS, ys),
            *written(PARTS, LATTICE_XS, ys),
            *table_runs(PARTS, top=top + 420.0),
        )
    )


def tiny_text_page() -> PageSpec:
    """Prose and one text object at 0.002 pt, which pdfium's textpage drops (recovery reads it back)."""
    return PageSpec(items=(*body_text(100.0), TextRun("HIDDEN", 72.0, 300.0, size=0.002)))


def chain_page(path, index: int = 0, *, ocr="auto", password=None, min_image_dimension=40) -> Page:
    """The per-stage chain, run as the stages' own tests run it: A2, recovery, A3, A4a, A4b."""
    with open_document(path, password=password) as handle:
        raw = extract_page(handle, index)
        recovered = recover_dropped_text(handle, index) if raw.text.stats.dropped_text_objects else None
        assessment = assess_page(raw, ocr=ocr, recovered=recovered)
        lattice = find_lattice_tables(raw.segments.segments, assessment.pieces)
        return assemble_page(
            raw, assessment, lattice, source=path, password=password, min_image_dimension=min_image_dimension
        )


def extracted_here(path, *, password=None, **options) -> PDFDocument:
    """extract_document's document, each page's steps run in this process by the page worker's own functions.

    A test's monkeypatch of a step reaches them here, as it cannot reach a worker process.
    """
    chosen = PipelineOptions(**options)
    source = PDFSource(path=path, password=password)
    with _page_worker._opened_checked(source, "when pdfium opened it") as handle:
        info, count = document_metadata(handle), handle.page_count
        pages = tuple(_page_worker._iter_pages(handle, source, range(count), chosen, _page_worker._quiet))
    facts = pipeline.Facts(count, info.title, info.author)
    return pipeline._document(source, facts, hashlib.sha256(Path(path).read_bytes()).hexdigest(), pages)


def page_at(path, index: int = 0, *, password=None, **options) -> Page:
    """extract_page_at of page ``index`` of ``path``."""
    return extract_page_at(PDFSource(path=path, password=password), index, PipelineOptions(**options))


def spy(monkeypatch, name: str) -> list:
    """Record each call of the page worker's ``name`` (its arguments) and let it run."""
    calls: list = []
    real = getattr(_page_worker, name)

    def recorded(*args, **kwargs):
        calls.append(args)
        return real(*args, **kwargs)

    monkeypatch.setattr(_page_worker, name, recorded)
    return calls


def vision_chain_page(path, index: int = 0, *, ocr="auto", password=None, min_image_dimension=40) -> Page:
    """A vision page by the per-stage chain: A2, recovery, A3, then A5b's vision_page."""
    with open_document(path, password=password) as handle:
        raw = extract_page(handle, index)
        recovered = recover_dropped_text(handle, index) if raw.text.stats.dropped_text_objects else None
    assessment = assess_page(raw, ocr=ocr, recovered=recovered)
    return vision_page(raw, assessment, source=path, password=password, min_image_dimension=min_image_dimension)


def keyword_spy(monkeypatch, name: str) -> list:
    """Record each call of the page worker's ``name`` (its positional and keyword arguments) and let it run."""
    calls: list = []
    real = getattr(_page_worker, name)

    def recorded(*args, **kwargs):
        calls.append((args, kwargs))
        return real(*args, **kwargs)

    monkeypatch.setattr(_page_worker, name, recorded)
    return calls


def no_tesseract(monkeypatch, tmp_path) -> None:
    """PATH holds no tesseract."""
    empty = tmp_path / "empty-path"
    empty.mkdir(exist_ok=True)
    monkeypatch.setenv("PATH", str(empty))


def element_texts(page: Page) -> list[str]:
    """The texts of the page's visible text elements."""
    return [element.text for element in page.elements if not element.is_hidden and hasattr(element, "text")]


def unloadable(message: str) -> str:
    """A5b's error for a page pdfium cannot load: its geometry cannot be read either, so it is not rendered."""
    return f"extraction failed at stage 'page': {message}; its geometry cannot be read either: {message}"


UNAVAILABLE = "tesseract is unavailable: no tesseract in an absolute PATH directory"
TEXT_FAILURE = "page 1: pdfium cannot count the text page's chars"


def raising(error: BaseException):
    """A stage stand-in that raises ``error``."""

    def stage(*args, **kwargs):
        raise error

    return stage


def error_page(page_number: int, error: str, *, size=(612.0, 792.0), warnings=()) -> Page:
    """The error page the pipeline makes: nothing read, so image-only (#470)."""
    return Page(
        page_number=page_number,
        width_pt=size[0],
        height_pt=size[1],
        status="error",
        route="vision",
        quality=None,
        error=error,
        warnings=warnings,
        image_only_reasons=("extraction_failed",),
    )


def split_table_pages() -> list[PageSpec]:
    """A ruled table ending page 1 and continuing at the top of page 2, its columns on the same rules."""
    tail_ys, head_ys = (600.0, 620.0, 640.0, 660.0), (60.0, 80.0, 100.0)
    tail = (*lattice_rules(LATTICE_XS, tail_ys), *written(PARTS, LATTICE_XS, tail_ys))
    rest = (("Washer", "100", "0.01"), ("Pin", "8", "0.02"))
    head = (*lattice_rules(LATTICE_XS, head_ys), *written(rest, LATTICE_XS, head_ys))
    return [
        PageSpec(items=(TextRun("Parts list", 72.0, 60.0, size=18.0), *body_text(100.0), *tail)),
        PageSpec(items=(*head, *body_text(300.0))),
    ]


def chain_document(path, *, password=None, title=None, author=None, **options) -> PDFDocument:
    """The per-stage chain's pages, A6's scope over them and the A1 document they make."""
    with open_document(path, password=password) as handle:
        count = handle.page_count
    scoped = apply_scope(tuple(chain_page(path, index, password=password, **options) for index in range(count)))
    digest = hashlib.sha256(Path(path).read_bytes()).hexdigest()
    name = Path(path).name
    metadata = DocumentMetadata(
        doc_id=DocumentMetadata.make_doc_id(name, digest),
        source_name=name,
        sha256=digest,
        page_count=count,
        title=title,
        author=author,
    )
    return PDFDocument(
        metadata=metadata, pages=scoped.pages, sections=scoped.sections, header_context=scoped.header_context
    )


def opened_handles(monkeypatch) -> list:
    """Record every handle the page worker opens."""
    handles: list = []
    real_open = _page_worker.open_document

    def recorded(*args, **kwargs):
        handles.append(real_open(*args, **kwargs))
        return handles[-1]

    monkeypatch.setattr(_page_worker, "open_document", recorded)
    return handles


# The environment variables v4 read as a distributed runner (Spark, Beam, Flink, Celery).
DISTRIBUTED_KEYS = ("SPARK_ENV_LOADED", "SPARK_HOME", "BEAM_WORKER_ID", "FLINK_CONF_DIR", "CELERY_BROKER_URL")


# Page workers for tests: module level, so a worker started by the bootstrap imports them from this module by name.
def pages_of(message) -> tuple[int, ...]:
    """The page indices the worker for ``message`` extracts: its ranges, or the first chunk (the first worker's)."""
    if message["pages"] is not None:
        return tuple(index for start, stop in message["pages"] for index in range(start, stop))
    with open_document(message["source"], password=message["password"]) as handle:
        return tuple(pipeline._chunks(handle.page_count, message["workers"])[0])


def holds_page_3(message) -> bool:
    return 2 in pages_of(message)


def stops_on_page_3(message, replies):
    """The worker holding page 3 ends at once (``os._exit``: no exception, no reply); the rest are the pipeline's."""
    if holds_page_3(message):
        os._exit(7)
    _page_worker._worker_main(message, replies)


def complains_and_stops_on_page_3(message, replies):
    """The worker holding page 3 writes to its stderr, then ends; the rest are the pipeline's."""
    if holds_page_3(message):
        sys.stderr.write("pdfium: a message\n")
        sys.stderr.flush()
        os._exit(3)
    _page_worker._worker_main(message, replies)


def hang_on_page_3(message, replies):
    """The worker holding page 3 never replies; the rest are the pipeline's."""
    if holds_page_3(message):
        time.sleep(60)
    _page_worker._worker_main(message, replies)


def with_a_3_object_walk_bound(message, replies):
    """The pipeline's worker, its page walk bounded at 3 objects (in this worker only)."""
    pdfium_engine.MAX_PAGE_OBJECTS = 3
    _page_worker._worker_main(message, replies)


def facts_then_pages(message, replies) -> tuple[Page, ...]:
    """Send the document's facts if the worker is its first; the pages the pipeline's worker would send."""
    request = pipeline._chunk_request(message)
    if request.pages is None:
        with open_document(request.source.path) as handle:
            info, count = document_metadata(handle), handle.page_count
        facts = {"page_count": count, "title": info.title, "author": info.author}
        _process.send_message(replies, b"F" + json.dumps(facts).encode("ascii"))
    pages = pages_of(message)
    with _page_worker._opened_checked(request.source, "when it opened") as handle:
        return tuple(_page_worker._iter_pages(handle, request.source, pages, request.options, _page_worker._quiet))


def send_pages_reversed(message, replies):
    """A worker that replies with its own pages, last first, then done."""
    for page in reversed(facts_then_pages(message, replies)):
        _process.send_message(replies, b"P" + _page_ipc.encode_page_reply(page))
    _process.send_message(replies, b"D")


def send_a_tuple_as_a_page(message, replies):
    """A worker whose page reply is not a page."""
    facts_then_pages(message, replies)
    _process.send_message(replies, b"P" + json.dumps(["page 1"]).encode("ascii"))


def send_more_pages(message, replies):
    """A worker that sends its pages and then one more instead of done."""
    pages = facts_then_pages(message, replies)
    for page in (*pages, pages[-1]):
        _process.send_message(replies, b"P" + _page_ipc.encode_page_reply(page))


def send_an_unknown_kind(message, replies):
    """A worker whose reply is of a kind the caller does not know."""
    facts_then_pages(message, replies)
    _process.send_message(replies, b"Z what")


def send_done_early(message, replies):
    """A worker that says done before it sends its pages."""
    facts_then_pages(message, replies)
    _process.send_message(replies, b"D")


def send_pages_then_stop(message, replies):
    """A worker that sends its pages, then ends before its last check of the file (no done)."""
    for page in facts_then_pages(message, replies):
        _process.send_message(replies, b"P" + _page_ipc.encode_page_reply(page))
    os._exit(5)


def send_a_str_as_an_error(message, replies):
    """A worker whose error reply holds no exception."""
    facts_then_pages(message, replies)
    _process.send_message(replies, b"E" + json.dumps("not an exception").encode("ascii"))


def swap_after_first_chunk(message, replies):
    """The first chunk's worker replaces the source with ``other.pdf`` beside it once its pages are extracted."""
    if message["pages"] is None:
        real, source = _page_worker._iter_pages, Path(message["source"])

        def then_swap(*args):
            yield from real(*args)
            os.replace(source.with_name("other.pdf"), source)

        _page_worker._iter_pages = then_swap  # this worker process only: it ends with the chunk
    _page_worker._worker_main(message, replies)


# The per-page pool deadline (#418, #426). Each timing pin keeps 6x headroom or more between what it waits for and
# the bound it is measured against: here a worker starts and sends a 4-page chunk in ~0.3 s, a CI runner ~3x slower.
SLOW_OCR_TIMEOUT_S = 3.0
SLOW_OCR_SLEEP_S = 0.3  # each slow tesseract call: a tenth of its timeout
SLOW_OCR_BUDGET_S = 3 * 2 * SLOW_OCR_TIMEOUT_S  # 3 x what a page's 2 calls (OSD, one band at 72 DPI) may take
HANG_BUDGET_S = 2.5
SLOW_PAGE_S = 0.5  # each of the slow chunk's pages: an eighth of its 4 s bound
HANG_S = 20.0  # past every bound the pins set


def budgeted(page_budget_s: float, options: PipelineOptions, *, ocr_timeout_s: float = 120.0) -> VisionOptions:
    """pipeline._vision's options, with a page budget of ``page_budget_s`` and tesseract's timeout ``ocr_timeout_s``."""
    return VisionOptions(
        vision_dpi=options.vision_dpi,
        max_render_pixels=options.max_render_pixels,
        ocr_timeout_s=ocr_timeout_s,
        page_budget_s=page_budget_s,
    )


SLOW_OCR_VISION = partial(budgeted, SLOW_OCR_BUDGET_S, ocr_timeout_s=SLOW_OCR_TIMEOUT_S)
HANG_VISION = partial(budgeted, HANG_BUDGET_S)


def with_slow_ocr_budget(message, replies):
    """The pipeline's worker, its vision options SLOW_OCR_VISION's (in this worker only)."""
    pipeline._vision = SLOW_OCR_VISION
    _page_worker._worker_main(message, replies)


def routed_after(seconds: float, *, page: int | None = None):
    """The page worker's _routed, after a sleep of ``seconds`` (on page ``page`` only, if given)."""
    real = _page_worker._routed

    def route(raw, *args, **kwargs):
        if page is None or raw.geometry.page_number == page:
            time.sleep(seconds)
        return real(raw, *args, **kwargs)

    return route


def hang_on_page_2(message, replies):
    """The worker holding page 2 hangs as it routes it, past every bound; vision options HANG_VISION's."""
    pipeline._vision = HANG_VISION
    _page_worker._routed = routed_after(HANG_S, page=2)
    _page_worker._worker_main(message, replies)


def slow_first_chunk(message, replies):
    """Every worker draws its pages one a window; the first chunk's routes each page SLOW_PAGE_S late."""
    pipeline._WINDOW_PAGES = 1
    if message["pages"] is None:
        _page_worker._routed = routed_after(SLOW_PAGE_S)
    _page_worker._worker_main(message, replies)


def allowances(monkeypatch, **values: float) -> None:
    """Set the pool's allowances (``_WORKER_START_S`` and so on) for this test."""
    for name, value in values.items():
        monkeypatch.setattr(pipeline, name, value)


SLOW_TESSERACT = (
    f"cat > /dev/null\nsleep {SLOW_OCR_SLEEP_S}\n"
    'if [ "$4" = "0" ]; then printf "Rotate: 0\\nOrientation confidence: 9.00\\n"; else cat "{d}/stdout"; fi'
)


def dense_page() -> PageSpec:
    """A page of 170 lines of 4 pt text: ~35 KB pickled, so 4 of them overrun a pipe's 64 KB buffer."""
    words = "lorem ipsum dolor sit amet consectetur " * 5
    return PageSpec(items=tuple(TextRun(f"Row {i} {words}", 20.0, 12.0 + i * 4.5, size=4.0) for i in range(170)))


def run_page_workers_as(monkeypatch, function: str) -> None:
    """Point the bootstrap's ``"pages"`` key at ``function`` of this module: its allowlist, edited for this test."""
    entry = repr(_process.WORKERS["pages"])
    assert _process.BOOTSTRAP.count(entry) == 1
    monkeypatch.setattr(_process, "BOOTSTRAP", _process.BOOTSTRAP.replace(entry, repr((__name__, function))))


NO_GUARD_SCRIPT = """
import sys

from datagrunt.pdf.pipeline import extract_document

with open(sys.argv[2], "a") as marker:
    marker.write("top level ran\\n")
document = extract_document(sys.argv[1], workers=2)
print(f"extracted {len(document.pages)} pages: {[page.status for page in document.pages]}")
"""


def noise_png(width: int, height: int) -> bytes:
    """An RGB PNG of random pixels (one seed): it compresses to about its raw size, ``width * height * 3`` bytes."""
    rng = random.Random(width * height)
    buffer = io.BytesIO()
    Image.frombytes("RGB", (width, height), rng.randbytes(width * height * 3)).save(buffer, "PNG")
    return buffer.getvalue()


def digest_that_then(change):
    """A stand-in for _source's ``hashlib``: its sha256 hashes as hashlib's does, and calls ``change()`` once, after
    the first chunk it is given (the reads stay the real reads of the real file)."""
    real = hashlib.sha256
    done: list[bool] = []

    class Digest:
        def __init__(self) -> None:
            self._digest = real()

        def update(self, block: bytes) -> None:
            self._digest.update(block)
            if not done:
                done.append(True)
                change()

        def hexdigest(self) -> str:
            return self._digest.hexdigest()

    return types.SimpleNamespace(sha256=Digest)


def identity_of(path) -> SourceIdentity:
    status = os.stat(path)
    return SourceIdentity(device=status.st_dev, inode=status.st_ino, size=status.st_size, mtime_ns=status.st_mtime_ns)


def sha256_of(path) -> str:
    """The SHA-256 of the bytes of the file at ``path`` now."""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def append_in_place(path) -> None:
    """Append bytes to ``path`` (the same inode) and move its mtime on a second, whatever the clock's grain."""
    before = os.stat(path)
    with open(path, "ab") as stream:
        stream.write(b"\n% appended\n")
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000))


def changed(path, when: str, before: SourceIdentity, after: SourceIdentity, *fields: str) -> str:
    """The PDFSourceChangedError message for ``fields`` (``inode``, ``size``, ``mtime``) changed ``when``."""
    words = {
        "inode": f"inode {before.device}:{before.inode} -> {after.device}:{after.inode}",
        "size": f"size {before.size} -> {after.size} bytes",
        "mtime": f"mtime {before.mtime_ns} -> {after.mtime_ns} ns",
    }
    found = ", ".join(words[name] for name in fields)
    return f"{path} changed {when}: {found}; its pages and its sha256 could disagree, so it is not extracted"


def after_hashing(monkeypatch, change) -> None:
    """Run ``change()`` once the source is hashed, before pdfium opens it."""
    real = pipeline._stream_sha256

    def hashed(*args):
        digest = real(*args)
        change()
        return digest

    monkeypatch.setattr(pipeline, "_stream_sha256", hashed)


def started_workers(monkeypatch) -> list:
    """Record each worker process the pool starts, by its pid."""
    started: list = []
    real = pipeline._started

    def recorded(*args, **kwargs):
        worker = real(*args, **kwargs)
        started.append(worker.child.pid)
        return worker

    monkeypatch.setattr(pipeline, "_started", recorded)
    return started


def assert_reaped(pids) -> None:
    """None of ``pids`` exists: each worker ended and was reaped, not left running or a zombie."""
    assert pids
    for pid in pids:
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)


GOOD = {
    "workers": 1,
    "ocr": "auto",
    "dpi": 200,
    "vision_dpi": 300,
    "max_render_pixels": 16_000_000,
    "min_image_dimension": 40,
    "strict": False,
    "sandbox": False,
    "orientation_fallback": False,
}


class TestPipelineOptions:
    """The spec's construction checks (invariant 2), each with its exact message."""

    def test_the_defaults_are_the_specs(self):
        assert PipelineOptions() == PipelineOptions(**GOOD)

    @pytest.mark.parametrize(
        "change,message",
        [
            pytest.param({"workers": 0}, "workers must be >= 1, got 0", id="workers"),
            pytest.param({"dpi": 35}, "dpi must be >= 36, got 35", id="dpi"),
            pytest.param({"vision_dpi": 199}, "vision_dpi must be >= dpi (200), got 199", id="vision-under-dpi"),
            pytest.param({"dpi": 36, "vision_dpi": 35}, "vision_dpi must be >= 36, got 35", id="vision-floor"),
            pytest.param(
                {"max_render_pixels": 262_143}, "max_render_pixels must be >= 262144, got 262143", id="pixels"
            ),
            pytest.param({"min_image_dimension": 0}, "min_image_dimension must be >= 1, got 0", id="min-image"),
            pytest.param({"ocr": "sometimes"}, "ocr must be 'auto' or 'always' or 'never', got 'sometimes'", id="ocr"),
        ],
    )
    def test_a_bad_value_raises_value_error(self, change, message):
        with pytest.raises(ValueError, match=re.escape(message)):
            PipelineOptions(**{**GOOD, **change})

    @pytest.mark.parametrize(
        "change,message",
        [
            pytest.param({"workers": 2.0}, "workers must be an int, got 2.0 (float)", id="workers"),
            pytest.param({"workers": True}, "workers must be an int, got True (bool)", id="workers-bool"),
            pytest.param({"dpi": "200"}, "dpi must be an int, got '200' (str)", id="dpi"),
            pytest.param({"vision_dpi": 300.0}, "vision_dpi must be an int, got 300.0 (float)", id="vision"),
            pytest.param(
                {"max_render_pixels": None}, "max_render_pixels must be an int, got None (NoneType)", id="pixels"
            ),
            pytest.param(
                {"min_image_dimension": 40.0}, "min_image_dimension must be an int, got 40.0 (float)", id="min-image"
            ),
            pytest.param({"ocr": None}, "ocr must be a str, got None (NoneType)", id="ocr"),
            pytest.param({"strict": 1}, "strict must be a bool, got 1 (int)", id="strict"),
            pytest.param({"sandbox": 1}, "sandbox must be a bool, got 1 (int)", id="sandbox"),
            pytest.param(
                {"orientation_fallback": 1},
                "orientation_fallback must be a bool, got 1 (int)",
                id="orientation_fallback",
            ),
        ],
    )
    def test_a_bad_type_raises_type_error(self, change, message):
        with pytest.raises(TypeError, match=re.escape(message)):
            PipelineOptions(**{**GOOD, **change})

    @pytest.mark.parametrize(
        "change",
        [
            pytest.param({"workers": 1, "dpi": 36, "vision_dpi": 36}, id="floors"),
            pytest.param({"max_render_pixels": 262_144, "min_image_dimension": 1}, id="pixel-floors"),
            pytest.param({"ocr": "always", "strict": True}, id="always-strict"),
            pytest.param({"ocr": "never"}, id="never"),
            pytest.param({"sandbox": True}, id="sandbox"),
            pytest.param({"orientation_fallback": True}, id="orientation_fallback"),
        ],
    )
    def test_values_at_the_bounds_are_accepted(self, change):
        options = PipelineOptions(**{**GOOD, **change})

        assert {name: getattr(options, name) for name in change} == change

    def test_options_are_frozen_and_picklable(self):
        options = PipelineOptions(workers=4, ocr="never", strict=True)

        assert pickle.loads(pickle.dumps(options)) == options
        with pytest.raises(AttributeError):
            options.workers = 2  # type: ignore[misc]


# A source identity that names no file: a PDFSource's fields checked at construction.
SOME_IDENTITY = SourceIdentity(device=1, inode=2, size=3, mtime_ns=4)


class TestPDFSource:
    """Where a worker opens the document: an absolute path, and the password (never shown)."""

    def test_a_relative_path_is_made_absolute(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)

        assert PDFSource(path="doc.pdf").path == tmp_path / "doc.pdf"
        assert PDFSource(path=Path("doc.pdf")).path.is_absolute()

    def test_the_password_is_kept_but_never_shown_or_compared(self, tmp_path):
        source = PDFSource(path=tmp_path / "doc.pdf", password="hunter2")

        assert source.password == "hunter2"
        assert "hunter2" not in repr(source)
        assert source == PDFSource(path=tmp_path / "doc.pdf", password="other")
        assert pickle.loads(pickle.dumps(source)).password == "hunter2"

    @pytest.mark.parametrize(
        "fields,error,message",
        [
            pytest.param({"path": b"doc.pdf"}, TypeError, "source must be a str or os.PathLike, got bytes", id="bytes"),
            pytest.param({"path": 3}, TypeError, "source must be a str or os.PathLike, got int", id="int"),
            pytest.param(
                {"path": "doc.pdf", "password": 1234}, TypeError, "password must be a str or None, got int", id="pw"
            ),
            pytest.param(
                {"path": "doc.pdf", "password": "a\x00b"},
                ValueError,
                "password must not contain NUL: pdfium would read only the part before it",
                id="pw-nul",
            ),
            pytest.param(
                {"path": "doc.pdf", "identity": SOME_IDENTITY, "sha256": "F" * 64},
                ValueError,
                f"sha256 must be 64 lowercase hex characters, got {'F' * 64!r}",
                id="sha256",
            ),
            pytest.param(
                {"path": "doc.pdf", "identity": SOME_IDENTITY},
                ValueError,
                "identity and sha256 must both be given or both be None, got only the identity",
                id="no-sha256",
            ),
            pytest.param(
                {"path": "doc.pdf", "sha256": "0" * 64},
                ValueError,
                "identity and sha256 must both be given or both be None, got only the sha256",
                id="no-identity",
            ),
        ],
    )
    def test_bad_fields_raise(self, fields, error, message):
        with pytest.raises(error, match=re.escape(message)):
            PDFSource(**fields)

    def test_a_password_error_never_shows_the_password(self):
        with pytest.raises(TypeError) as caught:
            PDFSource(path=os.devnull, password=b"s3cret")

        assert "s3cret" not in str(caught.value)

    def test_its_identity_and_sha256_reach_the_page_worker(self, tmp_path):
        source = PDFSource(path=tmp_path / "doc.pdf", identity=SOME_IDENTITY, sha256="0" * 64)

        payload = pipeline._chunk_payload(source, (0, 1), 1, PipelineOptions())
        request = pipeline._chunk_request(json.loads(json.dumps(payload)))

        assert (request.source.identity, request.source.sha256) == (SOME_IDENTITY, "0" * 64)
        assert request.source == source


class TestExtractPageAt:
    """Steps 1-4 for one page: A2, recovery when the page drops text, A3, then the route's assembly."""

    @pytest.mark.parametrize("rotate", [0, 90])
    def test_a_page_is_the_per_stage_chains_page(self, tmp_path, rotate):
        spec = mixed_page()
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(items=spec.items, rotate=rotate)])

        page = page_at(path, min_image_dimension=32)

        assert page == chain_page(path, min_image_dimension=32)
        # Not vacuous, and not only the chain's: the page's own facts, turned on /Rotate 90.
        assert (page.width_pt, page.height_pt) == ((792.0, 612.0) if rotate == 90 else (612.0, 792.0))
        assert page.quality.rotation_deg == rotate
        heading, paragraph, figure, lattice, stream = page.elements
        assert (heading.text, paragraph.text) == ("Parts list", BODY_TEXT)
        assert (figure.width_px, figure.height_px) == (64, 32)
        assert [(table.extraction_method, table.headers, table.rows) for table in (lattice, stream)] == [
            ("lattice", PARTS[0], PARTS[1:]),
            ("stream", PARTS[0], PARTS[1:]),
        ]
        assert page.status == "ok"
        assert page.integrity_verified

    def test_dropped_text_is_recovered_on_exactly_the_pages_that_drop_some(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(items=body_text(100.0)), tiny_text_page()])
        recoveries = spy(monkeypatch, "recover_dropped_text")

        pages = [page_at(path, index) for index in (0, 1)]

        assert [args[1] for args in recoveries] == [1]
        assert pages == [chain_page(path, 0), chain_page(path, 1)]
        (hidden,) = [element for element in pages[1].elements if element.is_hidden]
        assert isinstance(hidden, Paragraph)
        assert (hidden.text, hidden.hidden_reasons) == ("HIDDEN", ("tiny_font",))
        assert not [warning for warning in pages[1].warnings if "not recovered" in warning]

    @needs_tesseract
    def test_a_vision_page_is_read_by_ocr(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        visions = spy(monkeypatch, "vision_page")

        page = page_at(path, ocr="always")

        assert len(visions) == 1
        assert page == vision_chain_page(path, ocr="always")
        assert (page.route, page.status, page.integrity_verified) == ("vision", "ok", False)
        assert page.quality.ocr_mean_confidence is not None and page.page_image is not None
        assert {"Parts", "list"} <= set(" ".join(element_texts(page)).split())
        assert _VISION_NOTE not in page.warnings

    def test_a_vision_page_without_tesseract_is_ocr_unavailable(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        no_tesseract(monkeypatch, tmp_path)

        page = page_at(path, ocr="always")

        digital = chain_page(path, ocr="always")
        assert (page.route, page.status, page.integrity_verified) == ("vision", "ocr_unavailable", False)
        assert page.elements == digital.elements
        assert page.warnings == (*digital.warnings, f"OCR could not read the page: {UNAVAILABLE}")
        assert _VISION_NOTE in page.warnings and page.page_image is not None

    @pytest.mark.parametrize("ocr", ["auto", "never"])
    def test_a_digital_page_never_takes_the_vision_route(self, tmp_path, monkeypatch, ocr):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        visions = spy(monkeypatch, "vision_page")

        page = page_at(path, ocr=ocr)

        assert visions == []
        assert page.route in ("digital", "hybrid")

    def test_the_vision_route_takes_the_pipelines_options(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "enc.pdf", [mixed_page()], user_password="pw")
        calls = keyword_spy(monkeypatch, "vision_page")
        no_tesseract(monkeypatch, tmp_path)

        page_at(path, password="pw", ocr="always", vision_dpi=250, max_render_pixels=1_000_000, min_image_dimension=32)

        ((args, kwargs),) = calls
        assert [type(arg).__name__ for arg in args] == ["RawPage", "PageAssessment"]
        assert kwargs == {
            "source": path,
            "password": "pw",
            "identity": None,  # page_at's source has none: the worker passes its source's
            "sha256": None,
            "min_image_dimension": 32,
            "options": VisionOptions(vision_dpi=250, max_render_pixels=1_000_000),
        }

    @pytest.mark.parametrize("ocr", ["auto", "always", "never"])
    def test_the_fallback_route_takes_the_pipelines_options(self, tmp_path, monkeypatch, ocr):
        path = build_pdf(tmp_path / "enc.pdf", [PageSpec(items=body_text(100.0))], user_password="pw")
        monkeypatch.setattr(pdfium_c, "FPDFText_CountChars", failing(-1))
        calls = keyword_spy(monkeypatch, "fallback_page")
        no_tesseract(monkeypatch, tmp_path)

        page_at(path, password="pw", ocr=ocr, vision_dpi=250, max_render_pixels=1_000_000, min_image_dimension=32)

        ((args, kwargs),) = calls
        assert [type(arg).__name__ for arg in args] == ["DocumentHandle", "PageFailure"]
        assert kwargs == {
            "source": path,
            "password": "pw",
            "identity": None,  # page_at's source has none: the worker passes its source's
            "sha256": None,
            "ocr": ocr,
            "options": VisionOptions(vision_dpi=250, max_render_pixels=1_000_000),
        }

    @pytest.mark.parametrize("minimum,figures", [(32, 1), (33, 0)])
    def test_min_image_dimension_reaches_assembly(self, tmp_path, minimum, figures):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])

        page = page_at(path, min_image_dimension=minimum)

        assert len([element for element in page.elements if isinstance(element, Figure)]) == figures

    def test_an_encrypted_page_is_read_with_its_password(self, tmp_path):
        path = build_pdf(tmp_path / "enc.pdf", [mixed_page()], user_password="pw")

        page = page_at(path, password="pw", min_image_dimension=32)

        assert page == chain_page(path, password="pw", min_image_dimension=32)
        (figure,) = [element for element in page.elements if isinstance(element, Figure)]
        assert figure.read_raw_bytes()  # the loader reopens the file with the password

    @pytest.mark.parametrize("password,message", [(None, "pass its password"), ("nope", "password is incorrect")])
    def test_an_encrypted_page_without_its_password_raises(self, tmp_path, password, message):
        path = build_pdf(tmp_path / "enc.pdf", [mixed_page()], user_password="pw")

        with pytest.raises(PDFEncryptedError, match=message):
            page_at(path, password=password)

    def test_a_missing_file_raises(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            page_at(tmp_path / "missing.pdf")

    @pytest.mark.parametrize(
        "index,error,message",
        [
            pytest.param(1, IndexError, "index must be in 0..0, got 1", id="past"),
            pytest.param(-1, IndexError, "index must be in 0..0, got -1", id="negative"),
            pytest.param(True, TypeError, "index must be an int, got True (bool)", id="bool"),
        ],
    )
    def test_a_bad_index_raises_and_is_no_error_page(self, tmp_path, index, error, message):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])

        with pytest.raises(error, match=re.escape(message)):
            page_at(path, index)

    @pytest.mark.parametrize(
        "source,options,message",
        [
            pytest.param("doc.pdf", PipelineOptions(), "handle_source must be a PDFSource, got str", id="source"),
            pytest.param(None, {"strict": True}, "options must be a PipelineOptions, got dict", id="options"),
        ],
    )
    def test_the_arguments_are_checked(self, tmp_path, source, options, message):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])

        with pytest.raises(TypeError, match=re.escape(message)):
            extract_page_at(source or PDFSource(path=path), 0, options)

    @pytest.mark.parametrize("strict", [False, True])
    def test_the_document_is_closed_on_every_path(self, tmp_path, monkeypatch, strict):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page()]), 2)
        handles = []
        real_open = _page_worker.open_document
        monkeypatch.setattr(
            _page_worker, "open_document", lambda *a, **k: handles.append(real_open(*a, **k)) or handles[-1]
        )

        page_at(path, 0, strict=strict)
        if strict:
            with pytest.raises(PDFCorruptError):
                page_at(path, 1, strict=strict)
        else:
            page_at(path, 1, strict=strict)

        assert len(handles) == 2
        assert all(handle.closed for handle in handles)

    def test_a_page_and_its_figures_survive_a_pickle(self, tmp_path):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        page = page_at(path, min_image_dimension=32)

        # The test's own page: pickle is how pages cross the process pool.
        copy = pickle.loads(pickle.dumps(page))

        assert copy == page
        (figure,) = [element for element in copy.elements if isinstance(element, Figure)]
        (original,) = [element for element in page.elements if isinstance(element, Figure)]
        assert figure.read_raw_bytes() == original.read_raw_bytes()
        assert figure.read_bytes() == original.read_bytes()
        assert figure.read_bytes().startswith(b"\x89PNG")


class TestPageIsolation:
    """Step 5: a page that fails is an error page, never dropped; with ``strict`` it raises, naming the page."""

    def test_a_corrupt_page_is_an_error_page_and_its_neighbours_extract(self, tmp_path):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page(), mixed_page()]), 2)
        message = "page 2 is unreadable: Failed to load page."

        pages = [page_at(path, index) for index in (0, 1, 2)]

        size_note = f"the page's size could not be read (PDFCorruptError: {message}){DEFAULT_SIZE_NOTE}"
        assert pages[1] == error_page(2, unloadable(message), warnings=(size_note,))
        assert [pages[0], pages[2]] == [chain_page(path, 0), chain_page(path, 2)]

    def test_strict_raises_a_corrupt_page_naming_it(self, tmp_path):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page()]), 2)

        with pytest.raises(PDFCorruptError, match=re.escape("page 2 is unreadable: Failed to load page.")) as caught:
            page_at(path, 1, strict=True)

        assert caught.value.page_number == 2
        assert page_at(path, 0, strict=True) == chain_page(path, 0)

    @needs_tesseract
    def test_a_failed_text_stage_is_read_by_ocr_of_its_render(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(width=400.0, height=300.0, items=body_text(100.0))])
        monkeypatch.setattr(pdfium_c, "FPDFText_CountChars", failing(-1))
        fallbacks = spy(monkeypatch, "fallback_page")

        page = page_at(path)

        assert len(fallbacks) == 1
        assert (page.route, page.status, page.integrity_verified) == ("vision", "ocr_fallback", False)
        assert (page.width_pt, page.height_pt) == (400.0, 300.0)
        assert {"woodland", "creatures", "ambitions."} <= set(" ".join(element_texts(page)).split())
        assert page.warnings[0].startswith(
            f"extraction failed at stage 'text': {TEXT_FAILURE}; the page was read by OCR"
        )

    def test_a_failed_text_stages_page_image_holds_the_source_identity_and_sha256(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(width=400.0, height=300.0, items=body_text(100.0))])
        monkeypatch.setattr(pdfium_c, "FPDFText_CountChars", failing(-1))
        identity, digest = identity_of(path), sha256_of(path)

        page = extract_page_at(PDFSource(path=path, identity=identity, sha256=digest), 0, PipelineOptions())

        image = page.page_image
        assert page.route == "vision" and page.status in ("ocr_fallback", "error")  # "error" without tesseract
        owners = (image._loader.__self__, image._band_loader.__self__)
        found = [(type(owner).__name__, owner.identity, owner.sha256) for owner in owners]
        assert found == [("PageRender", identity, digest)] * 2

    def test_a_failed_text_stage_without_tesseract_is_an_error_page_of_the_pages_own_size(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(width=400.0, height=300.0, items=body_text(100.0))])
        monkeypatch.setattr(pdfium_c, "FPDFText_CountChars", failing(-1))
        no_tesseract(monkeypatch, tmp_path)

        page = page_at(path)

        why = f"extraction failed at stage 'text': {TEXT_FAILURE}; OCR could not read the page: {UNAVAILABLE}"
        assert dataclasses.replace(page, page_image=None) == error_page(1, why, size=(400.0, 300.0))
        assert page.page_image is not None  # its render was made: OCR could not read it

    def test_a_page_past_a_walk_bound_is_an_error_page_of_its_own_size_naming_the_bound(self, tmp_path, monkeypatch):
        path = content_page(tmp_path, b"10 10 m 20 20 l S 30 30 m 40 40 l S 50 50 m 60 60 l S 70 70 m 80 80 l S")
        monkeypatch.setattr(pdfium_engine, "MAX_PAGE_OBJECTS", 3)

        page = page_at(path, ocr="never")

        bound = "page 1: the page holds 4 objects, over the walk's 3-object bound; the page is not read"
        why = f"extraction failed at stage 'text': {bound}; ocr='never', so the page is not read by OCR"
        assert page == error_page(1, why, size=(400.0, 300.0))

    def test_a_failed_page_reads_nothing_by_ocr_under_ocr_never(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(width=400.0, height=300.0, items=body_text(100.0))])
        monkeypatch.setattr(pdfium_c, "FPDFText_CountChars", failing(-1))

        page = page_at(path, ocr="never")

        why = f"extraction failed at stage 'text': {TEXT_FAILURE}; ocr='never', so the page is not read by OCR"
        assert page == error_page(1, why, size=(400.0, 300.0))
        assert page.page_image is None

    def test_a_failed_pages_ocr_runs_in_its_own_step_4_after_the_pages_before_it_are_sent(self, tmp_path, monkeypatch):
        # Each reply carries at most one page's OCR budget (#418's bound): a page A2 cannot read is read by OCR as its
        # own step 4, never in steps 1-3 ahead of the window's earlier pages.
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        events: list[tuple[str, int]] = []
        real = _page_worker.extract_page

        def fails_on_pages_1_2_and_4(handle, index):
            if index == 2:
                return real(handle, index)
            return PageFailure(page_number=index + 1, stage="text", message=f"page {index + 1}: failed")

        def fallback(handle, failure, **kwargs):
            events.append(("fallback", failure.page_number))
            return pipeline.error_page(failure.page_number - 1, "read by the fallback")

        monkeypatch.setattr(_page_worker, "extract_page", fails_on_pages_1_2_and_4)
        monkeypatch.setattr(_page_worker, "fallback_page", fallback)

        with open_document(path) as handle:
            pages = _page_worker._window_pages(
                handle,
                PDFSource(path=path),
                (0, 1, 2, 3),
                PipelineOptions(),
                lambda index: events.append(("began", index + 1)),
            )
            for page in pages:
                events.append(("sent", page.page_number))

        steps_1_to_3 = [("began", 1), ("began", 2), ("began", 3), ("began", 4)]
        assert events == [
            *steps_1_to_3,
            *[("began", 1), ("fallback", 1), ("sent", 1)],
            *[("began", 2), ("fallback", 2), ("sent", 2)],
            *[("began", 3), ("sent", 3)],
            *[("began", 4), ("fallback", 4), ("sent", 4)],
        ]

    @pytest.mark.parametrize(
        "stage", ["extract_page", "recover_dropped_text", "assess_page", "find_lattice_tables", "assemble_page"]
    )
    def test_a_stage_that_raises_is_an_error_page_with_its_type_and_message(self, tmp_path, monkeypatch, stage):
        path = build_pdf(tmp_path / "doc.pdf", [tiny_text_page(), mixed_page()])
        monkeypatch.setattr(_page_worker, stage, raising(RuntimeError(f"{stage} exploded")))

        first, second = page_at(path, 0), page_at(path, 1)

        assert first == error_page(1, f"RuntimeError: {stage} exploded")
        if stage == "recover_dropped_text":  # page 2 drops no text: recovery never runs there
            assert second == chain_page(path, 1)
        else:
            assert second == error_page(2, f"RuntimeError: {stage} exploded")

    def test_strict_raises_a_stage_error_as_a_corrupt_page_naming_it(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        cause = RuntimeError("lattice exploded")
        monkeypatch.setattr(_page_worker, "find_lattice_tables", raising(cause))

        with pytest.raises(PDFCorruptError, match=re.escape("page 1: RuntimeError: lattice exploded")) as caught:
            page_at(path, strict=True)

        assert caught.value.page_number == 1
        assert caught.value.__cause__ is cause

    @pytest.mark.parametrize("route", ["vision_page", "fallback_page"])
    def test_an_ocr_route_that_raises_is_isolated_as_any_step(self, tmp_path, monkeypatch, route):
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(width=400.0, height=300.0, items=body_text(100.0))])
        if route == "fallback_page":
            monkeypatch.setattr(pdfium_c, "FPDFText_CountChars", failing(-1))
        cause = RuntimeError(f"{route} exploded")
        monkeypatch.setattr(_page_worker, route, raising(cause))

        page = page_at(path, ocr="always")

        assert page == error_page(1, f"RuntimeError: {route} exploded", size=(400.0, 300.0))
        if route == "vision_page":  # under strict a failed page raises before its fallback: see the corrupt-page tests
            with pytest.raises(PDFCorruptError, match=re.escape(f"page 1: RuntimeError: {route} exploded")) as caught:
                page_at(path, ocr="always", strict=True)
            assert caught.value.__cause__ is cause

    def test_strict_keeps_a_corrupt_error_that_already_names_the_page(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        error = PDFCorruptError("page 1: pdfium cannot read the lattice", page_number=1)
        monkeypatch.setattr(_page_worker, "find_lattice_tables", raising(error))

        with pytest.raises(PDFCorruptError) as caught:
            page_at(path, strict=True)

        assert caught.value is error

    @pytest.mark.parametrize("named", [None, 3])
    def test_strict_names_the_page_of_a_corrupt_error_that_does_not(self, tmp_path, monkeypatch, named):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        error = PDFCorruptError("pdfium cannot read the lattice", page_number=named)
        monkeypatch.setattr(_page_worker, "find_lattice_tables", raising(error))

        with pytest.raises(PDFCorruptError) as caught:
            page_at(path, strict=True)

        assert (str(caught.value), caught.value.page_number) == (
            "page 1: PDFCorruptError: pdfium cannot read the lattice",
            1,
        )
        assert caught.value.__cause__ is error

    def test_a_size_that_cannot_be_read_for_any_reason_still_makes_the_error_page(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        monkeypatch.setattr(_page_worker, "find_lattice_tables", raising(RuntimeError("lattice exploded")))
        monkeypatch.setattr(_page_worker, "page_geometry", raising(ValueError("geometry exploded")))

        page = page_at(path)

        note = f"the page's size could not be read (ValueError: geometry exploded){DEFAULT_SIZE_NOTE}"
        assert page == error_page(1, "RuntimeError: lattice exploded", warnings=(note,))

    @pytest.mark.parametrize("error", [KeyboardInterrupt(), SystemExit(3)])
    def test_an_interrupt_is_never_recorded_as_an_error_page(self, tmp_path, monkeypatch, error):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        monkeypatch.setattr(_page_worker, "find_lattice_tables", raising(error))

        with pytest.raises(type(error)):
            page_at(path)

    @pytest.mark.parametrize("size", [None, (400.0, 300.0)], ids=["default-size", "its-size"])
    def test_the_pipelines_error_page_is_image_only(self, size):
        # Nothing was read from it (#470): its content lives only in the page (and the source PDF).
        page = pipeline.error_page(0, "RuntimeError: boom", size=size, why="it could not be read")

        assert (page.status, page.route, page.image_only_reasons) == ("error", "vision", ("extraction_failed",))

    @pytest.mark.parametrize("ocr", ["auto", "never"])
    def test_a_stage_that_raises_makes_an_image_only_page(self, tmp_path, monkeypatch, ocr):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        monkeypatch.setattr(_page_worker, "assess_page", raising(RuntimeError("assess_page exploded")))

        page = page_at(path, ocr=ocr)

        assert (page.status, page.route, page.image_only_reasons) == ("error", "vision", ("extraction_failed",))


@pytest.fixture(scope="module")
def scan_png(tmp_path_factory) -> bytes:
    """A letter page of four sentences (A5a's scan fixture), rendered at 300 DPI, as PNG: a scan with no text layer."""
    digital = build_pdf(tmp_path_factory.mktemp("scan") / "digital.pdf", [PageSpec(items=LINES)])
    return png_of(rendered(digital))


def scan_page(png: bytes, *items) -> PageSpec:
    """A letter page of the scan, then ``items`` drawn on it."""
    return PageSpec(items=(RasterImage(0.0, 0.0, 612.0, 792.0, png), *items))


def failing_at(monkeypatch, index: int) -> None:
    """A2's extraction of the page at ``index`` fails at its text stage, as a corrupt textpage's does."""
    real = _page_worker.extract_page

    def extract(handle, at):
        if at == index:
            return PageFailure(page_number=at + 1, stage="text", message=f"page {at + 1}: {TEXT_FAILURE[8:]}")
        return real(handle, at)

    monkeypatch.setattr(_page_worker, "extract_page", extract)


def read_tokens(page: Page) -> set[str]:
    return set(" ".join(element_texts(page)).split())


class TestVisionEndToEnd:
    """extract_document reads a scanned page by OCR, a page whose extraction raises by OCR of its render."""

    @needs_tesseract
    def test_a_scan_and_a_failed_page_are_read_by_ocr_and_the_rest_extract(self, tmp_path, monkeypatch, scan_png):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page(), scan_page(scan_png), PageSpec(items=LINES)])
        failing_at(monkeypatch, 2)

        document = extracted_here(path, min_image_dimension=32)

        digital, scanned, failed = document.pages
        assert digital == apply_scope((chain_page(path, 0, min_image_dimension=32),)).pages[0]
        assert (scanned.status, scanned.route, scanned.integrity_verified) == ("ok", "vision", False)
        assert len(set(TOKENS) & read_tokens(scanned)) >= 0.9 * len(set(TOKENS))
        assert (failed.status, failed.route, failed.integrity_verified) == ("ocr_fallback", "vision", False)
        assert len(set(TOKENS) & read_tokens(failed)) >= 0.9 * len(set(TOKENS))
        assert document.degraded_pages == (3,)
        # A1 verifies a document over its pages that can be (a vision page never is), and none is an error page.
        assert document.integrity_verified

    @needs_tesseract
    def test_a_page_of_mostly_garbled_text_is_read_by_ocr_and_its_digital_text_superseded(self, tmp_path):
        # 20 valid chars, but 27 of its 47 visible chars valid: the ratio routes it vision (#417).
        document = extract_document(garbled_page(tmp_path))

        (page,) = document.pages
        assert (page.status, page.route, page.integrity_verified) == ("ok", "vision", False)
        assert page.quality.valid_char_ratio == pytest.approx(27 / 47)
        hidden = [element for element in page.elements if element.is_hidden]
        assert {element.hidden_reasons for element in hidden} == {("superseded",)}
        digital = f"{MAPPED_LINE} {garbled(BROKEN_LINE)}".split()
        assert " ".join(element.text for element in hidden).split() == digital
        # What OCR read, not the garbled text layer, is the page's visible text.
        assert read_tokens(page) == set(f"{MAPPED_LINE} {BROKEN_LINE}".split())

    def test_without_tesseract_a_scan_is_ocr_unavailable_and_a_failed_page_an_error(
        self, tmp_path, monkeypatch, scan_png
    ):
        caption = TextRun("Page 7", 500.0, 760.0, size=10.0)
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page(), scan_page(scan_png, caption), PageSpec(items=LINES)])
        failing_at(monkeypatch, 2)
        no_tesseract(monkeypatch, tmp_path)

        document = extracted_here(path, min_image_dimension=32)

        digital, scanned, failed = document.pages
        assert digital.status == "ok"
        assert (scanned.status, scanned.route) == ("ocr_unavailable", "vision")
        assert element_texts(scanned) == ["Page 7"]
        assert scanned.warnings[-1] == f"OCR could not read the page: {UNAVAILABLE}"
        assert (failed.status, failed.elements, failed.quality) == ("error", (), None)
        assert failed.error.endswith(f"; OCR could not read the page: {UNAVAILABLE}")
        assert document.degraded_pages == (2, 3)


class TestExtractDocument:
    """Every page's steps in page order, then A6's scope pass, then the A1 document (steps 6-7)."""

    def test_a_document_is_its_pages_scoped(self, tmp_path):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page(), *split_table_pages()], title="Parts", author="Ada")

        document = extract_document(path, min_image_dimension=32)

        assert document == chain_document(path, title="Parts", author="Ada", min_image_dimension=32)
        # Not vacuous, and not only the chain's: the scope pass's own facts. The table that ends page 2 goes on at the
        # top of page 3, and each page's "Parts list" opens a section.
        assert [page.page_number for page in document.pages] == [1, 2, 3]
        assert [(table.element_id, table.continued_from_id) for table in document.tables] == [
            ("p0001_e003", None),
            ("p0001_e004", None),
            ("p0002_e002", None),
            ("p0003_e000", "p0002_e002"),
        ]
        assert [(section.heading.element_id, section.page_span) for section in document.sections] == [
            ("p0001_e000", (1, 1)),
            ("p0002_e000", (2, 3)),
        ]
        assert {element.scope_path for page in document.pages for element in page.elements} == {("Parts list",)}
        assert document.integrity_verified

    def test_heading_levels_rank_across_the_document(self, tmp_path):
        # The audit's P1-A: page 1 has an 18 pt chapter and a 14 pt section; page 2's largest heading is a 14 pt
        # section. Ranked per page, page 2's was level 1 and popped the chapter from its scope_path.
        chapter, schedule, checklist = (
            "1. Turbomachinery Bearing Assembly",
            "1.2 Schedule of Line Items",
            "1.3 Inspection Checklist",
        )
        pages = [
            PageSpec(
                items=(
                    TextRun(chapter, 72.0, 90.0, size=18.0),
                    *body_text(120.0),
                    TextRun(schedule, 72.0, 260.0, size=14.0),
                    *body_text(290.0),
                )
            ),
            PageSpec(items=(TextRun(checklist, 72.0, 90.0, size=14.0), *body_text(120.0))),
        ]
        path = build_pdf(tmp_path / "manual.pdf", pages)

        document = extract_document(path)

        assert [(item.text, item.level, item.font_size_pt, item.is_bold) for item in document.headings] == [
            (chapter, 1, 18.0, False),
            (schedule, 2, 14.0, False),
            (checklist, 2, 14.0, False),
        ]
        assert {element.scope_path for element in document.pages[1].elements} == {(chapter, checklist)}
        assert document.sections[-1].scope_path == (chapter, checklist)
        assert f"## {checklist}" in document.pages[1].to_markdown().splitlines()
        assert document == chain_document(path, title="untitled", author="anonymous")

    def test_a_table_split_across_two_pages_is_linked(self, tmp_path):
        path = build_pdf(tmp_path / "split.pdf", split_table_pages())

        document = extract_document(path)

        tail, head = document.tables
        assert (tail.page_number, head.page_number) == (1, 2)
        assert head.continued_from_id == tail.element_id
        assert tail.headers == ("Part", "Qty", "Price")
        assert tail.rows == (("Bolt", "4", "0.10"), ("Nut", "12", "0.05"))
        # Page 2 does not repeat the header row: its first row is data, not headers (D5), and no row is lost.
        assert head.headers == ("Part", "Qty", "Price")
        assert head.rows == (("Washer", "100", "0.01"), ("Pin", "8", "0.02"))

    def test_a_borderless_continuation_without_a_header_row_keeps_its_first_row(self, tmp_path):
        # The audit's P0-A: a stream (borderless) order table ends page 1; page 2 opens on data row 004, no header
        # repeated. A4a takes a first row without blank cells for headers; linked, it is page 2's first row again.
        xs = (72.0, 140.0, 260.0, 330.0)
        first = (
            ("Line", "SKU", "Qty", "Amount"),
            ("001", "BOLT-12", "4", "10.00"),
            ("002", "NUT-08", "12", "6.00"),
            ("003", "WASH-05", "100", "5.00"),
        )
        rest = (("004", "SEAL-09", "1", "95.00"), ("005", "PIN-03", "8", "2.40"), ("006", "GSKT-11", "2", "18.50"))
        pages = [
            PageSpec(
                items=(
                    TextRun("Purchase order", 72.0, 60.0, size=18.0),
                    *body_text(100.0),
                    *table_runs(first, xs, top=660.0),
                )
            ),
            PageSpec(items=(*table_runs(rest, xs, top=72.0), *body_text(300.0))),
        ]

        tail, head = extract_document(build_pdf(tmp_path / "order.pdf", pages)).tables

        assert (tail.extraction_method, head.extraction_method) == ("stream", "stream")
        assert (tail.headers, tail.rows) == (first[0], first[1:])
        assert head.continued_from_id == tail.element_id
        assert head.headers == tail.headers
        assert head.rows == rest
        assert head.rows[0] == ("004", "SEAL-09", "1", "95.00")
        frame = head.to_dataframe()
        assert frame.columns == ["Line", "SKU", "Qty", "Amount"]
        assert frame.height == 3

    def test_the_header_context_is_page_ones_leading_key_values(self, tmp_path):
        ys = (200.0, 220.0, 240.0, 260.0)
        items = (
            TextRun("Invoice: 10442", 72.0, 60.0, size=10.0),
            *body_text(100.0),
            *lattice_rules(LATTICE_XS, ys),
            *written(PARTS, LATTICE_XS, ys),
        )
        path = build_pdf(tmp_path / "invoice.pdf", [PageSpec(items=items)])

        document = extract_document(path)

        (context,) = document.header_context
        assert isinstance(context, KeyValue)
        assert (context.key, context.value, context.page_number) == ("Invoice", "10442", 1)

    def test_the_metadata_names_the_source(self, tmp_path):
        path = build_pdf(tmp_path / "Q3 report.pdf", [mixed_page()], title="Quarterly", author="Ada")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()

        metadata = extract_document(path).metadata

        assert metadata == DocumentMetadata(
            doc_id=f"Q3_report__{digest[:16]}",
            source_name="Q3 report.pdf",
            sha256=digest,
            page_count=1,
            title="Quarterly",
            author="Ada",
        )

    @pytest.mark.parametrize("blank", ["", "   "])
    def test_a_blank_title_and_author_are_none(self, tmp_path, blank):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()], title=blank, author=blank)

        metadata = extract_document(path).metadata

        assert (metadata.title, metadata.author) == (None, None)

    def test_the_hash_is_streamed_in_bounded_chunks(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        reads: list[int] = []
        monkeypatch.setattr(_source, "_HASH_CHUNK_BYTES", 1000)
        real_read = _source._read_chunk
        monkeypatch.setattr(_source, "_read_chunk", lambda stream, size: reads.append(size) or real_read(stream, size))

        metadata = extract_document(path).metadata

        size = path.stat().st_size
        assert metadata.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
        # Exactly the size at open, in full chunks, one last partial one, and the trailing 1-byte EOF check.
        assert reads == [1000] * (size // 1000) + ([size % 1000] if size % 1000 else []) + [1]

    def test_a_file_that_shrinks_while_it_is_hashed_fails_loud(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        monkeypatch.setattr(_source, "_read_chunk", lambda stream, size: b"")

        message = f"{path} changed while it was hashed: 0 of its {path.stat().st_size} bytes could be read"
        with pytest.raises(PDFSourceChangedError, match=re.escape(message)):
            extract_document(path)

    def test_a_file_cut_short_on_disk_while_it_is_hashed_fails_loud(self, tmp_path, monkeypatch):
        # The real reads of the real file, over 1 MiB (one chunk, read past the stream's buffer): it is cut to nothing
        # once the hash has its first chunk, so its next read is short.
        noise = RasterImage(72.0, 400.0, 200.0, 150.0, noise_png(800, 600))
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(items=(*mixed_page().items, noise))])
        size = path.stat().st_size
        assert size > _source._HASH_CHUNK_BYTES == 1 << 20
        monkeypatch.setattr(_source, "hashlib", digest_that_then(lambda: os.truncate(path, 0)))

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_document(path)

        assert str(caught.value) == f"{path} changed while it was hashed: 1048576 of its {size} bytes could be read"

    def test_a_file_cut_short_once_its_bytes_are_hashed_is_said_to_have_changed(self, tmp_path, monkeypatch):
        # The hash read the whole small file at once (its stream's buffer); the file is cut to nothing before pdfium
        # opens it. Its open fails, but on a file that is not the one hashed: that is what is said.
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        size = path.stat().st_size
        monkeypatch.setattr(_source, "_HASH_CHUNK_BYTES", 256)
        monkeypatch.setattr(_source, "hashlib", digest_that_then(lambda: os.truncate(path, 0)))

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_document(path)

        assert str(caught.value).startswith(f"{path} changed when pdfium opened it: size {size} -> 0 bytes")

    def test_a_file_grown_on_disk_while_it_is_hashed_fails_loud(self, tmp_path, monkeypatch):
        # The hash reads the size the file had when it was opened; the growth is caught when pdfium opens it.
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        before = identity_of(path)
        monkeypatch.setattr(_source, "_HASH_CHUNK_BYTES", 256)
        monkeypatch.setattr(_source, "hashlib", digest_that_then(lambda: append_in_place(path)))

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_document(path)

        assert str(caught.value) == f"{path} grew past {before.size} bytes while it was hashed"

    def test_a_corrupt_page_is_an_error_page_and_the_rest_extract(self, tmp_path):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page(), mixed_page()]), 2)

        document = extract_document(path)

        assert [page.status for page in document.pages] == ["ok", "error", "ok"]
        assert document.pages[1].error == unloadable("page 2 is unreadable: Failed to load page.")
        assert document.degraded_pages == (2,)
        assert not document.integrity_verified
        expected = apply_scope((chain_page(path, 0), page_at(path, 1), chain_page(path, 2)))
        assert document.pages == expected.pages

    def test_strict_raises_on_a_corrupt_page_naming_it(self, tmp_path):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page(), mixed_page()]), 2)

        with pytest.raises(PDFCorruptError, match=re.escape("page 2 is unreadable: Failed to load page.")) as caught:
            extract_document(path, strict=True)

        assert caught.value.page_number == 2

    def test_a_page_whose_layout_raises_is_an_error_page_and_the_rest_extract(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page(), mixed_page()])
        real, calls = _page_worker.find_lattice_tables, []

        def lattice(segments, pieces):
            calls.append(segments)
            if len(calls) == 2:  # page 2's: pages are extracted in order
                raise ValueError("no grid fits")
            return real(segments, pieces)

        monkeypatch.setattr(_page_worker, "find_lattice_tables", lattice)

        document = extracted_here(path)

        assert [page.status for page in document.pages] == ["ok", "error", "ok"]
        assert document.pages[1].error == "ValueError: no grid fits"
        assert document.pages[1].warnings == ()  # its size was read
        assert document.degraded_pages == (2,)

    def test_an_encrypted_document_opens_with_its_password(self, tmp_path):
        path = build_pdf(tmp_path / "enc.pdf", [mixed_page()], user_password="pw", title="Secret", author="Ada")

        document = extract_document(path, password="pw", min_image_dimension=32)

        assert document == chain_document(path, password="pw", title="Secret", author="Ada", min_image_dimension=32)
        assert document.figures[0].read_raw_bytes()

    @pytest.mark.parametrize("password,message", [(None, "pass its password"), ("nope", "password is incorrect")])
    def test_an_encrypted_document_without_its_password_raises(self, tmp_path, password, message):
        path = build_pdf(tmp_path / "enc.pdf", [mixed_page()], user_password="pw")

        with pytest.raises(PDFEncryptedError, match=message):
            extract_document(path, password=password)

    def test_a_missing_file_raises(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            extract_document(tmp_path / "missing.pdf")

    def test_a_source_that_is_not_a_regular_file_raises(self, tmp_path):
        with pytest.raises(ValueError, match=f"^source is not a regular file: {re.escape(str(tmp_path))}$"):
            extract_document(tmp_path)

    def test_a_file_that_is_no_pdf_raises(self, tmp_path):
        path = tmp_path / "notes.pdf"
        path.write_text("not a PDF")

        with pytest.raises(PDFCorruptError, match="is not a readable PDF") as caught:
            extract_document(path)

        assert caught.value.page_number is None

    @pytest.mark.parametrize(
        "options,message",
        [
            pytest.param({"workers": 0}, "workers must be >= 1, got 0", id="workers"),
            pytest.param({"dpi": 35}, "dpi must be >= 36, got 35", id="dpi"),
            pytest.param({"vision_dpi": 100}, "vision_dpi must be >= dpi (200), got 100", id="vision"),
            pytest.param({"max_render_pixels": 1}, "max_render_pixels must be >= 262144, got 1", id="pixels"),
            pytest.param({"min_image_dimension": 0}, "min_image_dimension must be >= 1, got 0", id="min-image"),
            pytest.param({"ocr": "maybe"}, "ocr must be 'auto' or 'always' or 'never', got 'maybe'", id="ocr"),
        ],
    )
    def test_the_construction_checks_come_before_any_work(self, tmp_path, monkeypatch, options, message):
        started = started_workers(monkeypatch)

        with pytest.raises(ValueError, match=re.escape(message)):
            extract_document(tmp_path / "missing.pdf", **options)

        assert started == []

    def test_the_source_and_password_are_checked_before_any_work(self, tmp_path, monkeypatch):
        started = started_workers(monkeypatch)

        with pytest.raises(TypeError, match="source must be a str or os.PathLike, got bytes"):
            extract_document(b"doc.pdf")
        with pytest.raises(TypeError, match="password must be a str or None, got int"):
            extract_document(tmp_path / "missing.pdf", password=1234)

        assert started == []

    @pytest.mark.parametrize("strict", [False, True])
    def test_every_document_its_page_steps_open_is_closed(self, tmp_path, monkeypatch, strict):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page()]), 2)
        handles = opened_handles(monkeypatch)

        if strict:
            with pytest.raises(PDFCorruptError):
                extracted_here(path, strict=True)
        else:
            extracted_here(path)

        assert handles and all(handle.closed for handle in handles)


class TestWorkers:
    """``workers > 1``: contiguous chunks, one worker process each, pages back in page order; the pool always ends."""

    @pytest.fixture(autouse=True)
    def _no_distributed_runner(self, monkeypatch):
        for key in DISTRIBUTED_KEYS:
            monkeypatch.delenv(key, raising=False)

    @pytest.mark.parametrize(
        "count,workers,chunks",
        [
            pytest.param(10, 4, ((0, 3), (3, 6), (6, 8), (8, 10)), id="10-by-4"),
            pytest.param(4, 2, ((0, 2), (2, 4)), id="4-by-2"),
            pytest.param(3, 8, ((0, 1), (1, 2), (2, 3)), id="more-workers-than-pages"),
            pytest.param(7, 7, tuple((index, index + 1) for index in range(7)), id="one-page-each"),
        ],
    )
    def test_chunks_are_contiguous_and_near_equal(self, count, workers, chunks):
        assert pipeline._chunks(count, workers) == tuple(range(*bounds) for bounds in chunks)

    @pytest.mark.parametrize("workers", [2, 3, 4, 8])
    def test_pooled_pages_equal_sequential_pages_in_page_order(self, tmp_path, monkeypatch, workers):
        specs = [mixed_page(), *split_table_pages(), tiny_text_page(), mixed_page(120.0)]
        path = break_page(build_pdf(tmp_path / "doc.pdf", specs, title="Parts"), 4)
        sequential = extract_document(path, min_image_dimension=32)
        started = started_workers(monkeypatch)

        pooled = extract_document(path, workers=workers, min_image_dimension=32)

        assert len(started) == min(workers, 5)
        assert pooled == sequential
        assert [page.status for page in pooled.pages] == ["ok", "ok", "ok", "error", "ok"]
        (tail,), (head,) = ([table for table in pooled.tables if table.page_number == n] for n in (2, 3))
        assert head.continued_from_id == tail.element_id  # linked after the pool, whichever chunks held its parts
        assert pooled.figures[0].read_raw_bytes() == sequential.figures[0].read_raw_bytes()
        assert_reaped(started)

    @needs_tesseract
    def test_pooled_pages_equal_sequential_pages_with_a_vision_page(self, tmp_path, monkeypatch, scan_png):
        caption = TextRun("Page 7", 500.0, 760.0, size=10.0)
        specs = [mixed_page(), scan_page(scan_png), scan_page(scan_png, caption), mixed_page(120.0)]
        path = build_pdf(tmp_path / "doc.pdf", specs)
        sequential = extract_document(path, min_image_dimension=32)
        started = started_workers(monkeypatch)

        pooled = extract_document(path, workers=2, min_image_dimension=32)

        assert len(started) == 2
        assert pooled == sequential
        assert [(page.status, page.route) for page in pooled.pages][1:3] == [("ok", "vision"), ("ok", "vision")]
        assert pooled.pages[2].page_image.read_bytes() == sequential.pages[2].page_image.read_bytes()
        assert_reaped(started)

    def test_an_encrypted_document_is_pooled_with_its_password(self, tmp_path):
        path = build_pdf(tmp_path / "enc.pdf", [mixed_page(), mixed_page()], user_password="pw")

        pooled = extract_document(path, password="pw", workers=2, min_image_dimension=32)

        assert pooled == extract_document(path, password="pw", min_image_dimension=32)
        assert pooled.figures[1].read_raw_bytes()

    def test_strict_raises_from_a_worker_naming_the_page(self, tmp_path, monkeypatch):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4), 3)
        started = started_workers(monkeypatch)

        with pytest.raises(PDFCorruptError, match=re.escape("page 3 is unreadable: Failed to load page.")) as caught:
            extract_document(path, workers=2, strict=True)

        assert caught.value.page_number == 3
        assert_reaped(started)

    def test_a_page_that_ends_its_worker_is_an_error_page_and_the_rest_extract(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        sequential = extract_document(path)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "stops_on_page_3")

        pooled = extract_document(path, workers=2)

        reason = "the worker process extracting pages 3-4 exited with code 7 without a reply before it began page 3"
        note = f"the page's size could not be read (its worker process returned nothing){DEFAULT_SIZE_NOTE}"
        assert pooled.pages[2] == error_page(3, reason, warnings=(note,))
        assert pooled.pages[:2] == sequential.pages[:2]
        assert pooled.pages[3] == sequential.pages[3]  # read by a new worker: the page that ended one ends no other
        assert pooled.degraded_pages == (3,)
        assert len(started) == 3
        assert_reaped(started)

    def test_strict_raises_when_a_page_ends_its_worker_naming_it(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "stops_on_page_3")

        message = "the worker process extracting pages 3-4 exited with code 7 without a reply before it began page 3"
        with pytest.raises(DatagruntPDFError, match=re.escape(message)):
            extract_document(path, workers=2, strict=True)

        assert_reaped(started)

    @pytest.mark.no_cover  # coverage's tracer (settrace before 3.12) would be what is timed
    def test_a_page_past_a_walk_bound_in_a_worker_is_an_error_page_and_the_rest_extract(self, tmp_path, monkeypatch):
        rules = tuple(Line(20.0, 20.0 + 10.0 * index, 200.0, 20.0 + 10.0 * index) for index in range(4))
        pages = [
            PageSpec(items=(TextRun("One", 72.0, 72.0),)),
            PageSpec(items=rules),
            PageSpec(items=(TextRun("Three", 72.0, 72.0),)),
        ]
        path = build_pdf(tmp_path / "doc.pdf", pages)
        sequential = extract_document(path, ocr="never")
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "with_a_3_object_walk_bound")

        pooled = extract_document(path, workers=2, ocr="never")

        bound = "page 2: the page holds 4 objects, over the walk's 3-object bound; the page is not read"
        why = f"extraction failed at stage 'text': {bound}; ocr='never', so the page is not read by OCR"
        assert pooled.pages[1] == error_page(2, why)
        assert [pooled.pages[0], pooled.pages[2]] == [sequential.pages[0], sequential.pages[2]]
        assert_reaped(started)

    @pytest.mark.no_cover  # coverage's tracer (settrace before 3.12) would be what is timed
    def test_a_worker_past_its_time_is_killed_and_its_page_is_an_error_page(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "hang_on_page_3")
        allowances(
            monkeypatch,
            _WORKER_START_S=4.0,
            _WORKER_PAGE_S=2.0,
            _BACKGROUND_START_S=0.5,
            _BACKGROUND_PAGE_S=0.5,
            _CALL_REAP_S=0.5,
        )

        began = time.monotonic()
        pooled = extract_document(path, workers=2, ocr="never")
        elapsed = time.monotonic() - began

        reason = (
            "the worker process extracting pages 3-4 did not return page 3 within 10 s of its start: it was killed "
            "before it began page 3"
        )
        assert [page.error for page in pooled.pages] == [None, None, reason, None]
        # Page 3's bound from its worker's start: 4 s to start, its own 2 + 0.5 s (no OCR under ocr="never"), and
        # its window's lead: page 4's 2 + 0.5 s and the background render's 0.5 + 0.5 s. Pages 1-2 come in ~0.3 s
        # here, page 2 well within its 2.5 s of page 1; the hung worker sleeps 60 s.
        assert elapsed >= 10.0
        assert_reaped(started)

    @pytest.mark.no_cover  # coverage's tracer (settrace before 3.12) would be what is timed
    @pytest.mark.parametrize(
        "second",
        [
            pytest.param(PageSpec(items=LINES), id="letter"),
            pytest.param(PageSpec(width=10.0, height=1_000_000.0), id="giant"),
        ],
    )
    def test_a_hung_page_is_killed_within_its_bound_and_only_it_is_lost(self, tmp_path, monkeypatch, second):
        path = build_pdf(tmp_path / "doc.pdf", [PageSpec(items=LINES), second, *[PageSpec(items=LINES)] * 6])
        expected = [element_texts(page) for page in extract_document(path).pages]  # at the default bounds
        allowances(
            monkeypatch,
            _WORKER_START_S=2.0,
            _WORKER_PAGE_S=0.5,
            _BACKGROUND_START_S=0.5,
            _BACKGROUND_PAGE_S=0.5,
            _CALL_REAP_S=0.5,
        )
        monkeypatch.setattr(pipeline, "_vision", HANG_VISION)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "hang_on_page_2")

        pooled = extract_document(path, workers=2)

        # Page 2's bound from page 1's reply, however large the page: 0.5 s of work, 0.5 s of background render, its
        # 2.5 s OCR budget and its reap, 0.5 s: 4 s, where each page after a chunk's first comes in ~0.05 s here. Page
        # 1's (and page 5's) bound is 10 s from its worker's start (2 s to start, its 4 s, and its window's lead: 3
        # pages' 1 s and the background render's 1 s), where it comes in ~0.3 s. Page 2's worker hangs 20 s at its
        # step 4: page 1 is kept, page 2 is an error page, and pages 3-4 are read by a new worker.
        reason = (
            "the worker process extracting pages 1-4 did not return page 2 within 4 s of page 1: it was killed while "
            "it extracted page 2"
        )
        assert [page.error for page in pooled.pages] == [None, reason, None, None, None, None, None, None]
        kept = [0, 2, 3, 4, 5, 6, 7]
        assert [element_texts(pooled.pages[index]) for index in kept] == [expected[index] for index in kept]
        assert_reaped(started)

    @posix_only
    @pytest.mark.no_cover  # coverage's tracer (settrace before 3.12) would be what is timed
    def test_a_slow_but_bounded_ocr_is_never_cut_off(self, tmp_path, monkeypatch, scan_png):
        path = build_pdf(tmp_path / "doc.pdf", [*[scan_page(scan_png)] * 3, *[PageSpec(items=LINES)] * 3])
        fake_tesseract(tmp_path, monkeypatch, SLOW_TESSERACT, stdout=tsv(row(5, (10, 10, 50, 20), "95", "slow")))
        sequential = extract_document(path, dpi=72, vision_dpi=72)  # at the default bounds
        allowances(
            monkeypatch,
            _WORKER_START_S=6.0,
            _WORKER_PAGE_S=0.5,
            _BACKGROUND_START_S=0.5,
            _BACKGROUND_PAGE_S=0.5,
            _CALL_REAP_S=0.5,
        )
        monkeypatch.setattr(pipeline, "_vision", SLOW_OCR_VISION)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "with_slow_ocr_budget")

        began = time.monotonic()
        pooled = extract_document(path, workers=2, dpi=72, vision_dpi=72)
        elapsed = time.monotonic() - began

        assert pooled == sequential
        assert [(page.status, page.route) for page in pooled.pages] == [("ok", "vision")] * 3 + [("ok", "digital")] * 3
        assert [element_texts(page) for page in pooled.pages[:3]] == [["slow"]] * 3
        # Pages 1-3's worker made 6 slow tesseract calls (OSD and one band a page at 72 DPI), each 0.3 s of its 3 s
        # timeout, a page ~0.9 s of its 18 s budget: none was cut off.
        assert elapsed >= 6 * SLOW_OCR_SLEEP_S
        assert_reaped(started)

    @pytest.mark.no_cover  # coverage's tracer (settrace before 3.12) would be what is timed
    def test_a_fast_chunk_behind_a_slow_one_is_never_killed(self, tmp_path, monkeypatch):
        # #426: pages 25-48 (~150 KB pickled, past a pipe's 64 KB) are read as they come, not after pages 1-24's.
        path = build_pdf(tmp_path / "doc.pdf", [*[PageSpec(items=LINES)] * 44, *[dense_page()] * 4])
        sequential = extract_document(path, ocr="never")  # at the default bounds: one worker, windows of 8
        allowances(
            monkeypatch,
            _WINDOW_PAGES=1,
            _WORKER_START_S=6.0,
            _WORKER_PAGE_S=2.9,
            _BACKGROUND_START_S=0.3,
            _BACKGROUND_PAGE_S=0.5,
            _CALL_REAP_S=0.3,
        )
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "slow_first_chunk")

        began = time.monotonic()
        pooled = extract_document(path, workers=2, ocr="never")
        elapsed = time.monotonic() - began

        assert pooled == sequential
        assert [page.status for page in pooled.pages] == ["ok"] * 48
        # A page's bound (each page its own window): 2.9 + 0.5 s, and 0.3 + 0.3 s for its window's background render,
        # 4 s; a chunk's first page, 6 s more. Pages 1-24 take 0.5 s each, an eighth of their bound: 12 s in all, past
        # the 10 s pages 25-48's first page is given from its worker's start. Pages 25-48 take ~0.05 s each here.
        assert elapsed >= 24 * SLOW_PAGE_S
        assert_reaped(started)

    @pytest.mark.parametrize(
        "worker,message",
        [
            pytest.param(
                "send_a_tuple_as_a_page",
                "pages 1-1 sent a malformed page reply: page reply must be a JSON object, got list",
                id="not-a-page",
            ),
            pytest.param("send_more_pages", "pages 1-1 sent more than its 1 page(s)", id="more-pages"),
            pytest.param("send_an_unknown_kind", "pages 1-1 sent a reply of unknown kind b'Z'", id="unknown-kind"),
            pytest.param("send_a_str_as_an_error", "pages 1-1 sent a str as its error", id="error-not-exception"),
            pytest.param("send_done_early", "pages 1-1 said done after 0 of its 1 page(s)", id="done-early"),
        ],
    )
    def test_a_worker_whose_reply_is_not_its_pages_fails_loud(self, tmp_path, monkeypatch, worker, message):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 2)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, worker)

        with pytest.raises(DatagruntPDFError, match=re.escape(f"the worker process extracting {message}")):
            extract_document(path, workers=2)

        assert_reaped(started)

    def test_a_reply_over_its_bound_is_refused_unread_and_its_page_is_an_error_page(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 2)
        started = started_workers(monkeypatch)
        monkeypatch.setattr(pipeline, "_MAX_PAGE_MESSAGE_BYTES", 100)

        pooled = extract_document(path, workers=2)

        pattern = (
            r"the worker process extracting pages (\d)-\1 sent a \d+-byte message, over the 100-byte bound: it was "
            r"killed while it extracted page \1"
        )
        assert all(re.fullmatch(pattern, page.error) for page in pooled.pages), [page.error for page in pooled.pages]
        assert_reaped(started)

    def test_a_worker_that_ends_after_its_last_page_keeps_its_pages(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        sequential = extract_document(path)
        run_page_workers_as(monkeypatch, "send_pages_then_stop")

        assert extract_document(path, workers=2) == sequential

    def test_an_ended_workers_stderr_ends_its_pages_error(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        run_page_workers_as(monkeypatch, "complains_and_stops_on_page_3")

        pooled = extract_document(path, workers=2)

        ended = "the worker process extracting pages 3-4 exited with code 3 without a reply before it began page 3"
        assert [page.error for page in pooled.pages[2:]] == [f"{ended}; its stderr ends: pdfium: a message", None]

    def test_a_page_worker_is_python_isolated_and_reads_its_request_on_stdin(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 2, user_password="pw-6b0d")
        seen = []
        real = pipeline.start_worker
        monkeypatch.setattr(pipeline, "start_worker", lambda command, **kw: seen.append(command) or real(command, **kw))
        written = []
        real_send = pipeline._send_request
        monkeypatch.setattr(
            pipeline, "_send_request", lambda worker, payload: written.append(payload) or real_send(worker, payload)
        )

        extract_document(path, password="pw-6b0d", workers=2)

        assert seen == [[sys.executable, "-I", "-c", _process.BOOTSTRAP]] * 2
        requests = [json.loads(payload) for payload in written]
        assert [(request["worker"], request["request"]["pages"]) for request in requests] == [
            ("pages", None),  # the first worker: the document's facts, then the first chunk
            ("pages", [[1, 2]]),
        ]
        assert all(
            request["sys_path"] == sys.path and request["request"]["password"] == "pw-6b0d" for request in requests
        )
        assert not any("pw-6b0d" in part for part in seen[0])

    def test_page_workers_ignore_the_callers_cwd_and_python_environment(self, tmp_path, monkeypatch):
        poisoned = tmp_path / "poisoned"
        poisoned.mkdir()
        marker = tmp_path / "poison.txt"
        (poisoned / "json.py").write_text(
            f"open({str(marker)!r}, 'a').write('poisoned')\nraise ImportError('poisoned json')\n", encoding="utf-8"
        )
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 2)
        sequential = extract_document(path)
        monkeypatch.chdir(poisoned)
        monkeypatch.setenv("PYTHONPATH", str(poisoned))

        assert extract_document(path, workers=2) == sequential
        assert not marker.exists()

    def test_a_script_without_a_main_guard_extracts_and_runs_its_top_level_once(self, tmp_path):
        script = tmp_path / "no_guard.py"
        script.write_text(NO_GUARD_SCRIPT, encoding="utf-8")
        marker = tmp_path / "marker.txt"
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 3)

        done = subprocess.run(
            [sys.executable, str(script), str(path), str(marker)],
            capture_output=True,
            check=False,
            timeout=180,
            text=True,
        )

        assert (done.returncode, done.stdout) == (0, "extracted 3 pages: ['ok', 'ok', 'ok']\n"), done.stderr
        assert marker.read_text(encoding="utf-8").splitlines() == ["top level ran"]

    @pytest.mark.parametrize(
        "attribute,value,why",
        [
            pytest.param("frozen", True, "this application is frozen (sys.frozen)", id="frozen"),
            pytest.param("executable", "", "sys.executable is empty", id="empty"),
        ],
    )
    @pytest.mark.parametrize("workers", [1, 2])
    def test_no_interpreter_fails_before_any_worker_starts(self, tmp_path, monkeypatch, attribute, value, why, workers):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 2)
        started = started_workers(monkeypatch)
        monkeypatch.setattr(sys, attribute, value, raising=False)

        with pytest.raises(DatagruntPDFError) as caught:
            extract_document(path, workers=workers, sandbox=True)

        assert str(caught.value) == f"{why}: datagrunt reads PDFs in worker processes and cannot start one here"
        assert started == []
        if workers == 1:
            in_proc = extract_document(path, workers=1)
            assert [p.status for p in in_proc.pages] == ["ok", "ok"]
            assert started == []

    def test_a_worker_that_returns_its_pages_out_of_order_fails_loud(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "send_pages_reversed")

        message = "the worker process extracting pages 1-2 returned page 2 where page 1 was due"
        with pytest.raises(DatagruntPDFError, match=re.escape(message)):
            extract_document(path, workers=2)

        assert_reaped(started)

    @pytest.mark.no_cover  # coverage's tracer (settrace before 3.12) would be what is timed
    def test_a_strict_failure_kills_the_workers_still_running(self, tmp_path, monkeypatch):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4), 1)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "hang_on_page_3")

        began = time.monotonic()
        with pytest.raises(PDFCorruptError, match=re.escape("page 1 is unreadable")):
            extract_document(path, workers=2, strict=True)
        elapsed = time.monotonic() - began

        # Pages 3-4's worker sleeps 60 s: it was killed, not waited for (under 1 s here).
        assert elapsed < 30.0
        assert_reaped(started)

    def test_the_pool_is_shut_down_when_a_worker_fails_to_start(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 3)
        started = started_workers(monkeypatch)
        recorded = pipeline._started

        def second_fails(*args, **kwargs):
            if started:
                raise OSError("no more processes")
            return recorded(*args, **kwargs)

        monkeypatch.setattr(pipeline, "_started", second_fails)

        with pytest.raises(OSError, match="no more processes"):
            extract_document(path, workers=3)

        assert len(started) == 1
        assert_reaped(started)

    @pytest.mark.parametrize("key", DISTRIBUTED_KEYS)
    def test_a_distributed_runner_extracts_in_one_worker(self, tmp_path, monkeypatch, key):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 3)
        sequential = extract_document(path)
        monkeypatch.setenv(key, "1")
        started = started_workers(monkeypatch)

        assert extract_document(path, workers=4) == sequential
        assert started == []
        assert extract_document(path, workers=4, sandbox=True) == sequential
        assert len(started) == 1

    @pytest.mark.parametrize("pages,workers", [pytest.param(1, 4, id="one-page"), pytest.param(3, 1, id="one-worker")])
    def test_one_page_or_one_worker_extracts_in_one_worker(self, tmp_path, monkeypatch, pages, workers):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * pages)
        started = started_workers(monkeypatch)

        assert len(extract_document(path, workers=workers, sandbox=True).pages) == pages
        assert len(started) == 1


# A page's bound at the defaults: 60 s of work, 30 s of background render, and, unless ocr="never", its 600 s OCR
# budget and the reap of its last call, 15 s.
PAGE_BOUND_S = 60.0 + 30.0 + 600.0 + 15.0
NEVER_PAGE_BOUND_S = 60.0 + 30.0


class TestPageDeadline:
    """A worker is given each page's bound from its last reply (#418): its own work and budget, never its size."""

    def test_a_pages_bound_is_its_work_its_background_share_and_its_ocr_budget(self):
        assert pipeline._page_bound_s(PipelineOptions()) == PAGE_BOUND_S == 705.0  # about 12 minutes
        assert pipeline._page_bound_s(PipelineOptions(ocr="always")) == PAGE_BOUND_S

    def test_ocr_never_gives_a_smaller_page_bound(self):
        assert pipeline._page_bound_s(PipelineOptions(ocr="never")) == NEVER_PAGE_BOUND_S == 90.0
        assert NEVER_PAGE_BOUND_S < pipeline._page_bound_s(PipelineOptions())

    def test_the_budget_is_the_one_the_worker_reads_with(self, monkeypatch):
        monkeypatch.setattr(pipeline, "_vision", partial(budgeted, 30.0))

        assert pipeline._page_bound_s(PipelineOptions()) == 60.0 + 30.0 + 30.0 + 15.0

    @pytest.mark.parametrize(
        "chunk,received,bound",
        [
            # Page 1: the worker's start (60 s), its own bound, and its window's lead: the 3 other pages' work and
            # background shares (3 x 90 s), the background render's start (60 s) and reap (15 s).
            pytest.param(range(0, 4), 0, 60.0 + PAGE_BOUND_S + 3 * 90.0 + 75.0, id="first"),
            pytest.param(range(0, 4), 1, PAGE_BOUND_S, id="second"),
            pytest.param(range(0, 4), 3, PAGE_BOUND_S, id="last"),
            # Page 9 of 10 leads the second window of 8: its own bound, page 10's 90 s, the render's 75 s.
            pytest.param(range(0, 10), 8, PAGE_BOUND_S + 90.0 + 75.0, id="second-window"),
            pytest.param(range(20, 30), 8, PAGE_BOUND_S + 90.0 + 75.0, id="second-window-later-chunk"),
            # After its last page: its close and last check of the file, then done.
            pytest.param(range(0, 4), 4, 60.0, id="done"),
        ],
    )
    def test_each_replys_bound(self, chunk, received, bound):
        assert pipeline._reply_bound_s(len(chunk), received, PipelineOptions()) == bound

    def test_the_first_workers_facts_are_given_its_start_and_its_open(self):
        assert pipeline._facts_bound_s() == 60.0 + 60.0

    def test_a_workers_lifetime_is_its_facts_and_each_of_its_replies_bound_and_reap(self):
        replies = sum(pipeline._reply_bound_s(4, received, PipelineOptions()) + 5.0 for received in range(5))

        assert pipeline._lifetime_s(4, PipelineOptions()) == 120.0 + replies


def sleeping_worker(pages: tuple[int, ...]) -> pipeline._Worker:
    """A worker process that sends nothing for a minute."""
    command = [sys.executable, "-c", "import time; time.sleep(60)"]
    child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return pipeline._Worker(pages=pages, child=child, stderr=_process.drained(child), started=time.monotonic())


def ended_worker(pages: tuple[int, ...]) -> pipeline._Worker:
    """A worker process that wrote to its stderr and exited with code 7, reaped."""
    command = [sys.executable, "-c", "import sys; sys.stderr.write('a message'); sys.exit(7)"]
    child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    child.wait(30)
    return pipeline._Worker(pages=pages, child=child, stderr=_process.drained(child), started=time.monotonic())


def ended_up(worker: pipeline._Worker) -> None:
    """Kill, close and reap ``worker``, and end its stderr's drain."""
    worker.child.kill()
    _process.close_pipes(worker.child)
    _process.reaped(worker.child, 5.0)
    worker.stderr.finish(5.0)


# A worker that starts a descendant holding the worker's stdout and stderr (it inherits them) for a minute, writes
# that descendant's pid to argv[1], then sends nothing.
HOLDS_ITS_PIPES = """
import subprocess, sys, time
descendant = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
with open(sys.argv[1], "w") as out:
    out.write(str(descendant.pid))
time.sleep(60)
"""
process_groups = pytest.mark.skipif(sys.platform == "win32", reason="a page worker leads a process group on POSIX only")


def descendant_of(pidfile: Path) -> int:
    """The pid HOLDS_ITS_PIPES wrote, once it is written (within 30 s)."""
    deadline = time.monotonic() + 30.0
    while not pidfile.exists() or not pidfile.read_text():
        assert time.monotonic() < deadline, "the worker did not start its descendant"
        time.sleep(0.02)
    return int(pidfile.read_text())


def assert_ends(pid: int) -> None:
    """``pid`` ends (and its new parent reaps it) within 5 s."""
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    pytest.fail(f"process {pid} still runs")


def empty_stderr() -> _process.StderrTail:
    """The drain of a stderr pipe already at its end: nothing was written."""
    read_end, write_end = os.pipe()
    os.close(write_end)
    return _process.StderrTail(os.fdopen(read_end, "rb"))


def idle_chunk(pages: tuple[int, ...] | None) -> pipeline._Chunk:
    """A chunk of ``pages`` that never started (``pages`` None: the first, before its facts)."""
    return pipeline._Chunk(PDFSource(path="doc.pdf"), PipelineOptions(), ["unused"], pages, 1)


class TestReplies:
    """Each reply is read within its bound, its worker killed past it; why a worker's pages did not come, in words."""

    def test_a_reply_past_its_bound_kills_the_worker(self):
        worker = sleeping_worker((0, 1))
        try:
            message, expired = _process.next_reply(worker.child, worker.child.stdout, 0.2, 1 << 20)

            assert (message, expired) == (None, True)
            assert worker.child.wait(5.0) < 0  # killed by a signal
        finally:
            ended_up(worker)

    @pytest.mark.parametrize(
        "ending,received,current,detail,why",
        [
            pytest.param(
                "expired",
                0,
                None,
                "",
                "did not return page 3 within 9 s of its start: it was killed before it began page 3",
                id="start",
            ),
            pytest.param(
                "expired",
                1,
                3,
                "",
                "did not return page 4 within 9 s of page 3: it was killed while it extracted page 4",
                id="page",
            ),
            pytest.param(
                "too long",
                1,
                3,
                "a 9-byte message, over the 1-byte bound",
                "sent a 9-byte message, over the 1-byte bound: it was killed while it extracted page 4",
                id="too-long",
            ),
        ],
    )
    def test_why_a_workers_pages_did_not_come(self, ending, received, current, detail, why):
        worker = pipeline._Worker(pages=(2, 3, 4), child=None, stderr=empty_stderr(), started=0.0)
        replies = pipeline._Replies()
        replies.pages = [pipeline.error_page(index, "sent") for index in range(2, 2 + received)]
        replies.ending, replies.detail, replies.bound_s, replies.current = ending, detail, 9.0, current

        reason = pipeline._why_lost(worker, replies, idle_chunk((2, 3, 4)))

        assert reason == f"the worker process extracting pages 3-5 {why}"

    def test_an_ended_worker_says_its_exit_code_and_its_stderr(self):
        worker = ended_worker((2, 3, 4))
        replies = pipeline._Replies()
        replies.ending = "ended"
        try:
            reason = pipeline._why_lost(worker, replies, idle_chunk((2, 3, 4)))
        finally:
            ended_up(worker)

        assert reason == (
            "the worker process extracting pages 3-5 exited with code 7 without a reply before it began page 3; "
            "its stderr ends: a message"
        )

    def test_a_first_worker_that_ends_before_its_facts_says_so(self):
        worker = sleeping_worker(())
        worker = pipeline._Worker(pages=None, child=worker.child, stderr=worker.stderr, started=worker.started)
        replies = pipeline._Replies()
        replies.ending, replies.bound_s = "expired", 120.0
        try:
            reason = pipeline._why_lost(worker, replies, idle_chunk(None))
        finally:
            ended_up(worker)

        assert reason == "the page worker opening it did not return its facts within 120 s of its start: it was killed"

    @process_groups
    @pytest.mark.no_cover  # coverage's tracer (settrace before 3.12) would be what is timed
    def test_a_descendant_holding_a_workers_pipes_ends_with_it_at_its_bound(self, tmp_path, monkeypatch):
        # #418's bounds hold only if a killed worker's replies end: a descendant holding its pipes is ended with it.
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        pidfile = tmp_path / "descendant.pid"
        allowances(monkeypatch, _WORKER_START_S=0.5, _WORKER_PAGE_S=0.5)  # its facts' bound: 1 s from its start
        command = [sys.executable, "-c", HOLDS_ITS_PIPES, str(pidfile)]

        began = time.monotonic()
        with pytest.raises(PDFCorruptError) as caught:
            pipeline._pooled_pages(PDFSource(path=path), PipelineOptions(), command)
        elapsed = time.monotonic() - began

        why = "the page worker opening it did not return its facts within 1 s of its start: it was killed"
        assert str(caught.value) == f"{path}: {why}; the document is not read"
        assert elapsed < 6.0  # ~1.1 s here: the bound, a kill and a reap; the descendant would hold the pipes 60 s
        assert_ends(descendant_of(pidfile))

    @process_groups
    @pytest.mark.no_cover  # coverage's tracer (settrace before 3.12) would be what is timed
    def test_shutting_down_ends_a_reader_a_descendant_holds_open(self, tmp_path):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        pidfile = tmp_path / "descendant.pid"
        chunk = pipeline._Chunk(
            PDFSource(path=path), PipelineOptions(), [sys.executable, "-c", HOLDS_ITS_PIPES, str(pidfile)], None, 1
        )
        chunk.start()
        descendant = descendant_of(pidfile)

        began = time.monotonic()
        pipeline._shut_down([chunk])
        elapsed = time.monotonic() - began

        assert not chunk.thread.is_alive()
        assert elapsed < 3.0  # ~0.1 s here; a reader left blocked on the pipes waits out its 5 s join
        assert_ends(descendant)

    def test_a_reader_that_does_not_end_fails_loud(self, monkeypatch):
        monkeypatch.setattr(pipeline, "_lifetime_s", lambda count, options: 0.01)
        monkeypatch.setattr(pipeline, "REAP_TIMEOUT_S", 0.05)
        chunk = idle_chunk((0,))
        chunk.thread = threading.Thread(target=time.sleep, args=(2.0,), daemon=True)
        chunk.thread.start()

        with pytest.raises(DatagruntPDFError, match="the replies of the workers for pages 1-1 could not be read"):
            pipeline._joined(chunk, PipelineOptions())

    def test_a_chunks_pages_are_ranges_on_the_wire_and_back(self):
        assert pipeline._ranges((0, 1, 2, 5, 7, 8)) == [[0, 3], [5, 6], [7, 9]]
        assert pipeline._checked_ranges([[0, 3], [5, 6], [7, 9]]) == (0, 1, 2, 5, 7, 8)
        assert pipeline._span((0, 1, 2, 5, 7, 8)) == "1-3, 6-6, 8-9"


class TestSourceIdentity:
    """The hash is bound to the bytes extracted: the identity, taken once, is checked at every open and at the end.

    The identity is ``(st_dev, st_ino, st_size, st_mtime_ns)`` of the file the
    hash was read through. A change raises PDFSourceChangedError, strict or
    not: the whole document would be inconsistent, not one page.
    """

    @pytest.fixture(autouse=True)
    def _no_distributed_runner(self, monkeypatch):
        for key in DISTRIBUTED_KEYS:
            monkeypatch.delenv(key, raising=False)

    def test_the_error_is_a_datagrunt_pdf_error(self):
        assert issubclass(PDFSourceChangedError, DatagruntPDFError)

    @pytest.mark.parametrize("workers", [1, 2])
    def test_an_untouched_file_extracts_and_its_hash_is_its_bytes(self, tmp_path, workers):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 3)

        document = extract_document(path, workers=workers)

        assert document.metadata.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
        assert [page.status for page in document.pages] == ["ok"] * 3

    @pytest.mark.parametrize("strict", [False, True])
    def test_a_file_appended_to_before_pdfium_opens_it_raises_naming_size_and_mtime(
        self, tmp_path, monkeypatch, strict
    ):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 2)
        before = identity_of(path)
        after_hashing(monkeypatch, lambda: append_in_place(path))

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_document(path, strict=strict)

        assert str(caught.value) == changed(path, "when pdfium opened it", before, identity_of(path), "size", "mtime")

    def test_a_file_replaced_before_pdfium_opens_it_raises_naming_the_inode(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 2)
        other = build_pdf(tmp_path / "other.pdf", [mixed_page()] * 2)
        os.utime(other, ns=(os.stat(path).st_atime_ns, os.stat(path).st_mtime_ns))
        before = identity_of(path)
        after_hashing(monkeypatch, lambda: os.replace(other, path))

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_document(path)

        # The same bytes (the same spec builds the same file) and the same mtime: only the inode tells.
        assert identity_of(path).size == before.size
        assert str(caught.value) == changed(path, "when pdfium opened it", before, identity_of(path), "inode")

    def test_a_file_appended_to_during_extraction_raises_at_the_end(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 2)
        before = identity_of(path)
        real = pipeline._pooled_pages

        def then_append(*args):
            pooled = real(*args)
            append_in_place(path)
            return pooled

        monkeypatch.setattr(pipeline, "_pooled_pages", then_append)

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_document(path)

        when = "by the end of its extraction"
        assert str(caught.value) == changed(path, when, before, identity_of(path), "size", "mtime")

    def test_a_file_replaced_before_the_workers_open_it_raises_in_the_first(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        other = build_pdf(tmp_path / "other.pdf", [mixed_page()] * 4)
        os.utime(other, ns=(os.stat(path).st_atime_ns, os.stat(path).st_mtime_ns))
        before = identity_of(path)
        started = started_workers(monkeypatch)
        real = pipeline._pooled_pages

        def swapped_first(*args):
            os.replace(other, path)
            return real(*args)

        monkeypatch.setattr(pipeline, "_pooled_pages", swapped_first)

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_document(path, workers=2)

        when = "when pdfium opened it"  # in the first worker, which opens the document first
        assert str(caught.value) == changed(path, when, before, identity_of(path), "inode")
        assert_reaped(started)

    def test_a_file_replaced_while_a_worker_extracts_raises_when_it_finishes(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 4)
        build_pdf(tmp_path / "other.pdf", [mixed_page()] * 4)
        os.utime(tmp_path / "other.pdf", ns=(os.stat(path).st_atime_ns, os.stat(path).st_mtime_ns))
        before = identity_of(path)
        started = started_workers(monkeypatch)
        run_page_workers_as(monkeypatch, "swap_after_first_chunk")

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_document(path, workers=2)

        when = "by the time the worker for pages 1-2 finished them"
        assert str(caught.value) == changed(path, when, before, identity_of(path), "inode")
        assert_reaped(started)

    def test_a_page_opened_from_a_stale_identity_raises(self, tmp_path):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        other = build_pdf(tmp_path / "other.pdf", [PageSpec(items=body_text(100.0))])
        os.utime(path, ns=(os.stat(other).st_atime_ns, os.stat(other).st_mtime_ns))
        stale = identity_of(other)
        source = PDFSource(path=path, identity=stale, sha256=sha256_of(other))

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_page_at(source, 0, PipelineOptions())

        assert str(caught.value) == changed(path, "when pdfium opened it", stale, identity_of(path), "inode", "size")

    def test_a_page_whose_file_is_replaced_while_it_extracts_raises(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])
        other = build_pdf(tmp_path / "other.pdf", [mixed_page()])
        os.utime(other, ns=(os.stat(path).st_atime_ns, os.stat(path).st_mtime_ns))
        before = identity_of(path)
        real = _page_worker._isolated_page

        def then_swap(*args):
            page = real(*args)
            os.replace(other, path)
            return page

        monkeypatch.setattr(_page_worker, "_isolated_page", then_swap)

        with pytest.raises(PDFSourceChangedError) as caught:
            extract_page_at(PDFSource(path=path, identity=before, sha256=sha256_of(path)), 0, PipelineOptions())

        when = "by the time page 1 was extracted"
        assert str(caught.value) == changed(path, when, before, identity_of(path), "inode")

    def test_a_page_without_an_identity_is_not_checked(self, tmp_path):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])

        assert extract_page_at(PDFSource(path=path), 0, PipelineOptions()) == chain_page(path)

    def test_the_identity_checks_its_fields(self):
        with pytest.raises(ValueError, match=re.escape("size must be >= 0, got -1")):
            SourceIdentity(device=1, inode=2, size=-1, mtime_ns=0)
        with pytest.raises(TypeError, match=re.escape("inode must be an int, got 2.0 (float)")):
            SourceIdentity(device=1, inode=2.0, size=1, mtime_ns=0)
        with pytest.raises(TypeError, match=re.escape("identity must be a SourceIdentity or None, got tuple")):
            PDFSource(path="doc.pdf", identity=(1, 2, 3, 4))


class TestPageWorker:
    """The page worker in this process: its request in; its progress and pages, then done (or its error), out.

    Its memory cap is a no-op here: a cap is never set on the test process.
    """

    @pytest.fixture(autouse=True)
    def _uncapped(self, monkeypatch):
        monkeypatch.setattr(_page_worker, "apply_memory_cap", lambda cap, timeout: Lifetime(600.0))

    def request(self, path, chunk=(0, 2), **changes):
        source = PDFSource(path=path)
        pages = None if chunk is None else tuple(range(*chunk))
        payload = pipeline._chunk_payload(source, pages, 1, PipelineOptions())
        request = json.loads(_process.request_payload("pages", payload, 1 << 20))["request"]
        return request | changes

    def replies(self, message):
        stream = io.BytesIO()
        _page_worker._worker_main(message, stream)
        stream.seek(0)
        found = []
        for _ in range(40):
            reply = _process.read_message(stream, 1 << 30)
            if reply is None:
                return found
            found.append(reply)
        raise AssertionError("more than 40 replies")

    def test_it_sends_each_page_as_json_in_order_then_done(self, tmp_path):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page(), mixed_page()])

        replies = self.replies(self.request(path, (1, 3)))

        sent = [reply for reply in replies if reply[:1] != b"S"]
        assert [reply[:1] for reply in sent] == [b"P", b"P", b"D"]
        assert [_page_ipc.decode_page_reply(reply[1:], expected_source=path, password=None) for reply in sent[:2]] == [
            chain_page(path, 1),
            chain_page(path, 2),
        ]

    def test_it_says_each_page_it_begins_steps_1_to_3_then_step_4(self, tmp_path):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page(), mixed_page()])

        replies = self.replies(self.request(path, (1, 3)))

        kinds = [reply[:1] if reply[:1] != b"S" else pipeline._INDEX.unpack(reply[1:])[0] for reply in replies]
        assert kinds == [1, 2, 1, b"P", 2, b"P", b"D"]

    def test_the_first_worker_sends_the_documents_facts_then_its_chunk(self, tmp_path):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()] * 3, title="Parts", author="Ada")

        replies = self.replies(self.request(path, None, workers=2))

        assert replies[0] == b"F" + json.dumps({"page_count": 3, "title": "Parts", "author": "Ada"}).encode()
        pages = [
            _page_ipc.decode_page_reply(reply[1:], expected_source=path, password=None)
            for reply in replies
            if reply[:1] == b"P"
        ]
        assert [page.page_number for page in pages] == [1, 2]  # the first of 2 chunks of 3 pages
        assert replies[-1] == b"D"

    def test_each_page_is_sent_as_soon_as_it_is_extracted(self, tmp_path, monkeypatch):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page(), mixed_page()])
        events: list[str] = []
        real = _page_worker._routed

        def routed(raw, *args, **kwargs):
            events.append(f"route {raw.geometry.page_number}")
            return real(raw, *args, **kwargs)

        class Sent(io.BytesIO):
            def write(self, data):  # send_message writes each message's 8-byte length, then the message
                if len(data) != _process.LENGTH.size:
                    events.append(f"sent {bytes(data[:1]).decode()}")
                return super().write(data)

        monkeypatch.setattr(_page_worker, "_routed", routed)

        _page_worker._worker_main(self.request(path, (0, 3)), Sent())

        steps = ["sent S"] * 3
        each = [["sent S", f"route {number}", "sent P"] for number in (1, 2, 3)]
        assert events == [*steps, *each[0], *each[1], *each[2], "sent D"]

    def test_an_error_that_stops_the_chunk_is_sent_as_json_instead(self, tmp_path):
        path = break_page(build_pdf(tmp_path / "doc.pdf", [mixed_page(), mixed_page()]), 2)
        message = self.request(path, options=dataclasses.asdict(PipelineOptions(strict=True)))

        (reply,) = [reply for reply in self.replies(message) if reply[:1] != b"S"]

        assert reply[:1] == b"E"
        error = _process.read_error(reply[1:], "page worker")
        assert (type(error), str(error), error.page_number) == (
            PDFCorruptError,
            "page 2 is unreadable: Failed to load page.",
            2,
        )

    @pytest.mark.parametrize(
        "change,error",
        [
            pytest.param(
                {"pages": [[2, 1]]},
                "ValueError: pages must be ascending [start, stop] runs with 0 <= start < stop, got [[2, 1]]",
                id="pages",
            ),
            pytest.param(
                {"pages": [[0, True]]},
                "ValueError: pages must be ascending [start, stop] runs with 0 <= start < stop, got [[0, True]]",
                id="pages-bool",
            ),
            pytest.param(
                {"pages": [[2, 4], [3, 5]]},
                "ValueError: pages must be ascending [start, stop] runs with 0 <= start < stop, got [[2, 4], [3, 5]]",
                id="pages-overlap",
            ),
            pytest.param({"pages": []}, "ValueError: pages must be 1 to 64 [start, stop] runs, got []", id="no-pages"),
            pytest.param({"workers": 0}, "ValueError: workers must be >= 1, got 0", id="workers"),
            pytest.param({"memory_cap_bytes": 0}, "ValueError: memory_cap_bytes must be >= 1, got 0", id="cap"),
            pytest.param({"options": {"workers": 0}}, "ValueError: workers must be >= 1, got 0", id="options"),
            pytest.param({"options": {"threads": 2}}, "TypeError", id="options-unknown"),
            pytest.param({"extra": 1}, "ValueError: the page worker's request must hold exactly", id="keys"),
        ],
    )
    def test_a_request_it_cannot_read_is_sent_back_as_its_error(self, tmp_path, change, error):
        path = build_pdf(tmp_path / "doc.pdf", [mixed_page()])

        (reply,) = self.replies(self.request(path, (0, 1), **change))

        sent = _process.read_error(reply[1:], "page worker")
        assert reply[:1] == b"E" and f"{type(sent).__name__}: {sent}".startswith(error)


class TestSegmentOverflowStreamFallback:
    """When strict=False, exceeding MAX_PAGE_SEGMENTS degrades lattice segments only, preserving digital text."""

    def test_lenient_mode_preserves_digital_text_and_warns_while_strict_raises(self, tmp_path, monkeypatch):
        from datagrunt.pdf import pdfium_engine
        from pdf_tests.test_pdfium_extract_page import FOUR_PATHS, content_page

        monkeypatch.setattr(pdfium_engine, "MAX_PAGE_SEGMENTS", 7)
        path = content_page(tmp_path, b"BT /F1 12 Tf 72 200 Td (Hello CAD) Tj ET " + FOUR_PATHS)

        # Direct low-level extract_page without allow_segment_overflow still returns PageFailure.
        with pdfium_engine.open_document(path) as handle:
            assert isinstance(pdfium_engine.extract_page(handle, 0), pdfium_engine.PageFailure)

        # Strict pipeline still raises PDFCorruptError naming the bound.
        with pytest.raises(PDFCorruptError, match="7-segment bound"):
            extract_document(path, strict=True, ocr="never")

        # Default lenient pipeline preserves 100% of digital text with stream layout and emits warning.
        doc = extract_document(path, strict=False, ocr="never")
        (page,) = doc.pages
        assert (page.status, page.route, page.integrity_verified) == ("ok", "digital", True)
        assert element_texts(page) == ["Hello CAD"]
        assert any(
            "7-segment bound" in w and "no lattice tables were read; its text reads as stream text" in w
            for w in page.warnings
        )
