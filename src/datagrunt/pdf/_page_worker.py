"""The page worker (#372 A8a): a chunk's pages, steps 1-5 each, in a worker process whose memory is capped.

Internal: not exported from ``datagrunt`` or ``datagrunt.pdf``. Only a page
worker imports this module (the launcher's key ``"pages"``,
:mod:`datagrunt.pdf._process`); its caller's side, the request, the replies
and the module notes are :mod:`datagrunt.pdf.pipeline`'s.

The worker caps its own memory
(:func:`~datagrunt.pdf._memory_cap.apply_memory_cap`) before it opens the
PDF. The document's first worker then sends its facts (page count, title,
author: JSON) and reckons its chunk from the page count, as its caller
does. Each page is steps 1-5 (:func:`extract_page_at` is one page's, on a
load of its own), :data:`~datagrunt.pdf.pipeline._WINDOW_PAGES` pages at a
time; the worker says which page it begins (steps 1-3, then step 4) before
it works on it, sends each page as soon as it is done, re-checks the file,
then sends done. Reaching the cap (a ``MemoryError`` outside a page's
steps, or the watchdog) ends it with
:data:`~datagrunt.pdf._memory_cap.CAP_EXIT`: its caller makes the page it
was on an error page and gives the rest to a new worker.
"""

import json
import os
import sys
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from functools import partial
from typing import IO, NamedTuple, TypeVar

from datagrunt.pdf import _render_worker, pipeline
from datagrunt.pdf._hybrid_ocr import hybrid_page
from datagrunt.pdf._memory_cap import CAP_EXIT, Lifetime, apply_memory_cap
from datagrunt.pdf._options import PrerenderEntry, _PrerenderCache
from datagrunt.pdf._page_ipc import encode_page_reply
from datagrunt.pdf._process import MAX_REQUEST_BYTES, error_reply, read_message, send_message
from datagrunt.pdf.assembly import assemble_page
from datagrunt.pdf.codec import parse_json
from datagrunt.pdf.elements import Page
from datagrunt.pdf.exceptions import DatagruntPDFError, PDFCorruptError, PDFSourceChangedError
from datagrunt.pdf.layout import find_lattice_tables
from datagrunt.pdf.pdfium_engine import (
    DocumentHandle,
    PageFailure,
    RawPage,
    RecoveredText,
    _checked_index,
    document_metadata,
    extract_page,
    open_document,
    page_geometry,
    recover_dropped_text,
)
from datagrunt.pdf.pipeline import (
    _DONE,
    _ERROR,
    _FACTS,
    _INDEX,
    _PAGE,
    _STARTED,
    ChunkRequest,
    PDFSource,
    PipelineOptions,
    _check_unchanged,
    _span,
    error_page,
)
from datagrunt.pdf.quality import (
    Backdrop,
    PageAssessment,
    apply_visibility_diff,
    assess_page,
    needs_background,
    needs_visibility_diff,
)
from datagrunt.pdf.render import RenderedPage, RenderFailed, RenderRefused, effective_dpi, render_pages
from datagrunt.pdf.vision import fallback_page, vision_page

_default_extract_page = extract_page
_default_render_pages = render_pages
_default_effective_dpi = effective_dpi


_Drawn = RenderedPage | RenderRefused | RenderFailed | Exception

__all__ = ["extract_page_at"]

_T = TypeVar("_T")
_IDLE_LIFETIME_S = 3600.0

# Each page's begun steps, said to the caller: the page's index. extract_page_at says nothing.
Progress = Callable[[int], None]


def _quiet(index: int) -> None:
    """No caller to tell: extract_page_at's progress."""


def _worker_main(message: object, replies: IO[bytes]) -> None:
    """The page worker, run by the launcher's bootstrap (key ``"pages"``): a chunk's request in; replies out.

    It sends the document's facts (the first worker only), a progress
    message as it begins each page's steps, each page, pickled, as soon as
    it is extracted, in page order; then, its file re-checked after its last
    page (and at open), done. An exception that stops the chunk
    (``strict``'s PDFCorruptError, PDFSourceChangedError, an open error, a
    request it cannot read) is sent pickled instead of what is left, for the
    caller to raise. Reaching its memory cap ends it.
    """
    try:
        request = pipeline._chunk_request(message)
        lifetime = apply_memory_cap(request.memory_cap_bytes, pipeline._facts_bound_s())
        _extract(request, replies, lifetime)
    except MemoryError:
        os._exit(CAP_EXIT)
    except Exception as exc:  # sent, and raised by the caller: never swallowed here
        send_message(replies, _ERROR + error_reply(exc))
        return
    send_message(replies, _DONE)


def _pool_worker_main(replies: IO[bytes]) -> None:
    """A persistent page worker for :class:`~datagrunt.pdf.pipeline.PageWorkerPool`: loops over chunks on stdin."""
    lifetime: Lifetime | None = None
    applied_cap: int | None = None
    while True:
        if lifetime is not None:
            lifetime.reset(_IDLE_LIFETIME_S)
        raw = read_message(sys.stdin.buffer, MAX_REQUEST_BYTES)
        if raw is None:
            return
        try:
            message = parse_json(raw, "pool worker request")
            request = pipeline._chunk_request(message)
            if lifetime is None:
                lifetime = apply_memory_cap(request.memory_cap_bytes, pipeline._facts_bound_s())
                applied_cap = request.memory_cap_bytes
            else:
                if request.memory_cap_bytes != applied_cap:
                    raise ValueError(
                        f"pool worker memory cap mismatch: applied {applied_cap}, requested {request.memory_cap_bytes}"
                    )
                lifetime.reset(pipeline._facts_bound_s())
            _extract(request, replies, lifetime)
        except MemoryError:
            os._exit(CAP_EXIT)
        except Exception as exc:  # sent, and raised by the caller: never swallowed here
            try:
                send_message(replies, _ERROR + error_reply(exc))
            except OSError:
                return
            continue
        try:
            send_message(replies, _DONE)
        except OSError:
            return


def _extract(request: ChunkRequest, replies: IO[bytes], lifetime: Lifetime) -> None:
    """Open the document, send its facts (the first worker), then each of the chunk's pages; re-check the file."""
    source, pages = request.source, request.pages
    when = "when pdfium opened it" if pages is None else f"when the worker for pages {_span(pages)} opened it"
    with _opened_checked(source, when) as handle:
        if pages is None:
            info, count = document_metadata(handle), handle.page_count
            facts = {"page_count": count, "title": info.title, "author": info.author}
            send_message(replies, _FACTS + json.dumps(facts).encode("ascii"))
            pages = tuple(pipeline._chunks(count, request.workers)[0])
        lifetime.extend(pipeline._lifetime_s(len(pages), request.options))
        progress = partial(_send_started, replies)
        for page in _iter_pages(handle, source, pages, request.options, progress):  # bounded: the chunk's pages
            send_message(replies, _PAGE + encode_page_reply(page))
    _check_unchanged(source, os.stat(source.path), f"by the time the worker for pages {_span(pages)} finished them")


def _send_started(replies: IO[bytes], index: int) -> None:
    """Tell the caller the page at ``index`` is begun: it is the page an end of this worker now ends."""
    send_message(replies, _STARTED + _INDEX.pack(index))


@contextmanager
def _opened_checked(source: PDFSource, when: str) -> Iterator[DocumentHandle]:
    """The document, opened by pdfium from ``source.path`` and checked against ``source.identity`` at once.

    An open that fails on a file that is no longer the one hashed (cut
    short, replaced) raises PDFSourceChangedError, chained from the open's
    error: the file changed, which is what is said, not what pdfium made of
    the other file.
    """
    try:
        opened = open_document(source.path, password=source.password)
    except (DatagruntPDFError, OSError) as exc:
        _raise_if_changed(source, when, exc)
        raise
    with opened as handle:
        _check_unchanged(source, os.stat(source.path), when)
        yield handle


def _raise_if_changed(source: PDFSource, when: str, error: Exception) -> None:
    """Raise PDFSourceChangedError, from ``error``, if the file at the path is not ``source``'s; else return.

    A path that cannot be stat'ed has nothing to compare: the open's own error, re-raised by the caller, says why.
    """
    try:
        status = os.stat(source.path)
    except OSError:
        return
    try:
        _check_unchanged(source, status, when)
    except PDFSourceChangedError as changed:
        raise changed from error


def _can_fuse_page_load(options: PipelineOptions) -> bool:
    """True when ``extract_page`` and in-process rendering are unmocked and ``sandbox`` is False."""
    from datagrunt.pdf import pdfium_engine as _eng

    return (
        not options.sandbox
        and extract_page is _default_extract_page
        and render_pages is _default_render_pages
        and effective_dpi is _default_effective_dpi
        and _eng.collect_images is _eng.collect_images_from_img_mod
    )


def _capture_page_prerender(
    page: object,
    info: object,
    source: PDFSource,
    options: PipelineOptions,
    cache: _PrerenderCache | None = None,
) -> PrerenderEntry | None:
    """Render 8-bit grey full-page PNG before text removal; return None on refusal/failure/MemoryError."""
    import pypdfium2 as pdfium

    from datagrunt.pdf import _render_worker
    from datagrunt.pdf._options import MEMORY_CAP_BYTES
    from datagrunt.pdf._png import grey_png_bytes
    from datagrunt.pdf.pdfium_engine import _PageStageGuardInfo

    if not isinstance(page, pdfium.PdfPage):
        raise TypeError(f"page must be PdfPage, got {type(page).__name__}")
    if not isinstance(info, _PageStageGuardInfo):
        raise TypeError(f"info must be _PageStageGuardInfo, got {type(info).__name__}")
    if not isinstance(source, PDFSource):
        raise TypeError(f"source must be PDFSource, got {type(source).__name__}")
    geom = info.raw.geometry
    try:
        draw_dpi = effective_dpi(options.dpi, options.max_render_pixels, geom.width_pt, geom.height_pt)
        rendered = _render_worker.draw_open_page_in_process(
            page,
            geom,
            info.objects,
            info.image_items,
            info.first_render_refusal,
            source.path,
            dpi=draw_dpi,
            memory_cap_bytes=MEMORY_CAP_BYTES,
            colour=False,
            without_text=False,
            annotations=True,
            needs_sandbox=info.needs_sandbox,
            password=source.password,
        )
        png_data = grey_png_bytes(rendered.px_width, rendered.px_height, rendered.pixels)
    except MemoryError:
        if cache is not None:
            cache.mark_exhausted()
        return None
    except (RenderRefused, RenderFailed):
        return None
    return (draw_dpi, rendered.px_width, rendered.px_height, png_data)


def _draw_open_colour(
    page: object,
    info: object,
    source: PDFSource,
    dpi: int,
    cap: int,
    *,
    without_text: bool,
) -> _Drawn:
    """Render an open PdfPage in 24-bit BGR in-process, returning RenderRefused/RenderFailed as values."""
    try:
        return _render_worker.draw_open_page_in_process(
            page,
            info.raw.geometry,  # type: ignore[attr-defined]
            info.objects,  # type: ignore[attr-defined]
            info.image_items,  # type: ignore[attr-defined]
            info.first_render_refusal,  # type: ignore[attr-defined]
            source.path,
            dpi=dpi,
            memory_cap_bytes=cap,
            colour=True,
            without_text=without_text,
            annotations=False,
            needs_sandbox=info.needs_sandbox,  # type: ignore[attr-defined]
            password=source.password,
        )
    except (RenderRefused, RenderFailed) as exc:
        return exc


def _fused_render_stage(
    page: object,
    info: object,
    source: PDFSource,
    index: int,
    options: PipelineOptions,
    assessment: PageAssessment,
    bg_dpi: int | str | None,
    diff_dpi: int | str | None,
    drawn_out: dict[int, _Drawn],
    with_text_out: dict[int, _Drawn],
    prerender_out: _PrerenderCache | None,
) -> None:
    """Run optional pre-render, with-text visibility-diff render, and textless background render in safe order."""
    if (
        prerender_out is not None
        and not prerender_out.is_full
        and (options.ocr == "never" or assessment.route != "vision")
    ):
        captured = _capture_page_prerender(page, info, source, options, cache=prerender_out)
        if captured is not None:
            prerender_out.put(index, captured)
    cap = pipeline._vision(options).memory_cap_bytes
    if isinstance(diff_dpi, int):
        with_text_out[index] = _draw_open_colour(page, info, source, diff_dpi, cap, without_text=False)
    without_dpi = bg_dpi if isinstance(bg_dpi, int) else (diff_dpi if isinstance(diff_dpi, int) else None)
    if isinstance(without_dpi, int):
        drawn_out[index] = _draw_open_colour(page, info, source, without_dpi, cap, without_text=True)


def _assessed_fused_single_load(
    handle: DocumentHandle,
    source: PDFSource,
    index: int,
    options: PipelineOptions,
    drawn_out: dict[int, _Drawn],
    with_text_out: dict[int, _Drawn],
    prerender_out: _PrerenderCache | None,
) -> "_Assessed | PageFailure":
    """Load ``index`` once: extract stages, optionally pre-render gray PNG, and draw visibility/background renders."""
    from datagrunt.pdf import pdfium_engine as _eng

    with _eng._PDFIUM_LOCK:
        try:
            page, page_number = _eng._load_page(handle, index)
        except PDFCorruptError as exc:
            if exc.page_number is None or options.strict:
                raise
            return PageFailure(page_number=exc.page_number, stage="page", message=str(exc))
        try:
            info = _eng._read_stages_with_guard(page, page_number, allow_segment_overflow=not options.strict)
            if isinstance(info, PageFailure):
                if options.strict:
                    raise PDFCorruptError(info.message, page_number=info.page_number)
                return info
            dropped = info.raw.text.stats.dropped_text_objects
            recovered = recover_dropped_text(handle, index) if dropped > 0 else None
            assessment = assess_page(info.raw, ocr=options.ocr, recovered=recovered)
            bg_dpi = _background_dpi(info.raw, assessment, options)
            diff_dpi = _diff_dpi(info.raw, assessment, options)
            _fused_render_stage(
                page,
                info,
                source,
                index,
                options,
                assessment,
                bg_dpi,
                diff_dpi,
                drawn_out,
                with_text_out,
                prerender_out,
            )
            return _Assessed(index, info.raw, recovered, assessment, bg_dpi, diff_dpi)
        finally:
            page.close()


def _iter_pages(
    handle: DocumentHandle,
    source: PDFSource,
    pages: Sequence[int],
    options: PipelineOptions,
    progress: Progress,
    *,
    prerender_out: _PrerenderCache | None = None,
) -> Iterator[Page]:
    """The pages at ``pages`` of the open document, in order, each as it is done; a window of pages at a time."""
    size = pipeline._WINDOW_PAGES
    for start in range(0, len(pages), size):  # bounded: one window per _WINDOW_PAGES pages
        yield from _window_pages(
            handle, source, pages[start : start + size], options, progress, prerender_out=prerender_out
        )


def _window_pages(
    handle: DocumentHandle,
    source: PDFSource,
    window: Sequence[int],
    options: PipelineOptions,
    progress: Progress,
    *,
    prerender_out: _PrerenderCache | None = None,
) -> Iterator[Page]:
    """The window's pages, each as it is done: steps 1-3 for each, its gated pages drawn in one worker, then step 4."""
    staged: list["Page | _Assessed | PageFailure"] = []
    fuse = _can_fuse_page_load(options)
    drawn: dict[int, _Drawn] = {}
    with_text_drawn: dict[int, _Drawn] = {}
    for index in window:  # bounded: the window's pages
        progress(index)
        step_fn = (
            partial(_assessed_fused_single_load, handle, source, index, options, drawn, with_text_drawn, prerender_out)
            if fuse
            else partial(_assessed, handle, index, options)
        )
        staged.append(_isolated(handle, index, options, step_fn))
    if not fuse:
        drawn = _backgrounds(handle, source, staged, options)
        with_text_drawn = _with_text_renders(handle, source, staged, options)
    for item in staged:  # bounded: the window's pages
        if isinstance(item, Page):
            yield item
            continue
        index = item.page_number - 1 if isinstance(item, PageFailure) else item.page_index
        progress(index)
        yield _isolated(
            handle,
            index,
            options,
            partial(
                _step_four, handle, item, drawn.get(index), source, options, with_text_drawn=with_text_drawn.get(index)
            ),
        )


def _error_page(handle: DocumentHandle, index: int, error: str) -> Page:
    """The A1 error page of the page at ``index``, its size read from ``handle`` when it can be (module notes)."""
    try:
        geometry = page_geometry(handle, index)
    except Exception as exc:  # an error page is never dropped: its size is read when it can be
        return error_page(index, error, why=f"{type(exc).__name__}: {exc}")
    return error_page(index, error, size=(geometry.width_pt, geometry.height_pt))


def extract_page_at(handle_source: PDFSource, index: int, options: PipelineOptions) -> Page:
    """Extract the page at 0-based ``index``: steps 1-5 (see the module notes), on a load of its own.

    Picklable in and out (a worker's step): the document is opened from
    ``handle_source`` and closed before returning, on every path.

    Raises:
        TypeError: If ``handle_source`` is not a PDFSource, ``options`` not
            a PipelineOptions, or ``index`` not an int (bool rejected).
        IndexError: If ``index`` is outside ``0..page_count - 1``.
        FileNotFoundError, PermissionError, PDFEncryptedError: As
            :func:`~datagrunt.pdf.pdfium_engine.open_document` raises them;
            and PDFCorruptError for an unreadable file.
        PDFCorruptError: Under ``options.strict``, for a page that fails,
            naming it (``page_number`` is set).
        PDFSourceChangedError: If ``handle_source.identity`` is set and the
            file at its path is not that file, when pdfium opens it or once
            the page is extracted.
    """
    _check_arguments(handle_source, options)
    with _opened_checked(handle_source, "when pdfium opened it") as handle:
        _checked_index(index, handle.page_count)
        page = _isolated_page(handle, handle_source, index, options)
    _check_unchanged(handle_source, os.stat(handle_source.path), f"by the time page {index + 1} was extracted")
    return page


def _check_arguments(handle_source: object, options: object) -> None:
    """Require a PDFSource and a PipelineOptions."""
    if not isinstance(handle_source, PDFSource):
        raise TypeError(f"handle_source must be a PDFSource, got {type(handle_source).__name__}")
    if not isinstance(options, PipelineOptions):
        raise TypeError(f"options must be a PipelineOptions, got {type(options).__name__}")


def _isolated_page(handle: DocumentHandle, source: PDFSource, index: int, options: PipelineOptions) -> Page:
    """Steps 1-4 for the page, each isolated (step 5): a window of one page."""
    (page,) = _window_pages(handle, source, (index,), options, _quiet)
    return page


class _Assessed(NamedTuple):
    """A page through steps 1-3 but its visibility-diff and background checks.

    ``background_dpi`` is the DPI its background is drawn at (the gate
    passed it), why it cannot be drawn (a str), or None (the gate did not
    pass it). ``diff_dpi`` is the DPI for visibility-diff rendering, or None.
    """

    page_index: int
    raw: RawPage
    recovered: RecoveredText | None
    assessment: PageAssessment
    background_dpi: int | str | None
    diff_dpi: int | str | None = None


def _isolated(handle: DocumentHandle, index: int, options: PipelineOptions, step: Callable[[], _T]) -> _T | Page:
    """``step()`` of the page at ``index`` (step 5): a failure is an error page; under ``strict`` it raises."""
    page_number = index + 1
    try:
        return step()
    except Exception as exc:  # step 5: per-page isolation; an interrupt (BaseException) is never caught
        if not options.strict:
            return _error_page(handle, index, f"{type(exc).__name__}: {exc}")
        if isinstance(exc, PDFCorruptError) and exc.page_number == page_number:
            raise
        message = f"page {page_number}: {type(exc).__name__}: {exc}"
        raise PDFCorruptError(message, page_number=page_number) from exc


def _assessed(handle: DocumentHandle, index: int, options: PipelineOptions) -> _Assessed | PageFailure:
    """Steps 1-3 (A2, recovery when the page drops text, A3, the gate); a page A2 could not read is its PageFailure.

    Under ``strict`` that failure raises here; else the page is read by OCR in its step 4 (:func:`_step_four`).
    """
    raw = (
        extract_page(handle, index, allow_segment_overflow=True)
        if extract_page is _default_extract_page and not options.strict
        else extract_page(handle, index)
    )
    if isinstance(raw, PageFailure):
        if options.strict:
            raise PDFCorruptError(raw.message, page_number=raw.page_number)
        return raw
    dropped = raw.text.stats.dropped_text_objects
    recovered = recover_dropped_text(handle, index) if dropped > 0 else None
    assessment = assess_page(raw, ocr=options.ocr, recovered=recovered)
    bg_dpi = _background_dpi(raw, assessment, options)
    diff_dpi = _diff_dpi(raw, assessment, options)
    return _Assessed(index, raw, recovered, assessment, bg_dpi, diff_dpi)


def _render_dpi_or_reason(raw: RawPage, options: PipelineOptions) -> int | str:
    """Compute the capped background/diff DPI for ``raw``, or the refusal message if it cannot be rendered."""
    bound = min(options.max_render_pixels, pipeline._BACKGROUND_MAX_PIXELS)
    try:
        return effective_dpi(pipeline._BACKGROUND_DPI, bound, raw.geometry.width_pt, raw.geometry.height_pt)
    except RenderRefused as exc:
        return str(exc)


def _background_dpi(raw: RawPage, assessment: PageAssessment, options: PipelineOptions) -> int | str | None:
    """The DPI the page's background is drawn at, why it cannot be drawn, or None when the gate does not pass it."""
    if not needs_background(raw, assessment):
        return None
    return _render_dpi_or_reason(raw, options)


def _diff_dpi(raw: RawPage, assessment: PageAssessment, options: PipelineOptions) -> int | str | None:
    """The DPI for visibility-diff rendering, why it cannot be drawn, or None when not needed (#395)."""
    if not needs_visibility_diff(assessment, raw):
        return None
    return _render_dpi_or_reason(raw, options)


def _in_process_renders(
    handle: DocumentHandle,
    source: PDFSource,
    pages: tuple[tuple[int, int], ...],
    options: PipelineOptions,
    *,
    without_text: bool,
) -> dict[int, _Drawn]:
    """Draw each page in 24-bit BGR directly on the open ``handle``."""
    cap = pipeline._vision(options).memory_cap_bytes
    outcomes: dict[int, _Drawn] = {}
    for page_index, dpi in pages:
        try:
            outcomes[page_index] = _render_worker.draw_loaded_in_process(
                handle,
                source.path,
                page_index,
                dpi=dpi,
                memory_cap_bytes=cap,
                colour=True,
                without_text=without_text,
                annotations=False,
                password=source.password,
            )
        except (RenderRefused, RenderFailed) as exc:
            outcomes[page_index] = exc
    return outcomes


def _batch_colour_renders(
    handle: DocumentHandle,
    source: PDFSource,
    pages: tuple[tuple[int, int], ...],
    options: PipelineOptions,
    *,
    without_text: bool,
) -> dict[int, _Drawn]:
    """Render ``pages`` in 24-bit BGR (in-process when unsandboxed, else via guarded ``render_pages`` worker)."""
    if not pages:
        return {}
    if not options.sandbox and render_pages is _default_render_pages:
        return _in_process_renders(handle, source, pages, options, without_text=without_text)
    try:
        drawn = render_pages(
            source.path,
            pages,
            password=source.password,
            memory_cap_bytes=pipeline._vision(options).memory_cap_bytes,
            timeout_s=pipeline._BACKGROUND_START_S + pipeline._BACKGROUND_PAGE_S * len(pages),
            colour=True,
            without_text=without_text,
        )
    except Exception as exc:  # step 5, page by page: see the docstring
        return dict.fromkeys((index for index, _dpi in pages), exc)
    return {index: result for (index, _dpi), result in zip(pages, drawn, strict=True)}


def _backgrounds(
    handle: DocumentHandle,
    source: PDFSource,
    staged: list[Page | _Assessed | PageFailure],
    options: PipelineOptions,
) -> dict[int, _Drawn]:
    """Each gated or visibility-diff page's textless BGR render, by page index."""
    pages: list[tuple[int, int]] = []
    for item in staged:
        if not isinstance(item, _Assessed):
            continue
        dpi = item.background_dpi if isinstance(item.background_dpi, int) else item.diff_dpi
        if isinstance(dpi, int):
            pages.append((item.page_index, dpi))
    return _batch_colour_renders(handle, source, tuple(pages), options, without_text=True)


def _with_text_renders(
    handle: DocumentHandle,
    source: PDFSource,
    staged: list[Page | _Assessed | PageFailure],
    options: PipelineOptions,
) -> dict[int, _Drawn]:
    """Each visibility-diff page's with-text BGR render, by page index."""
    pages = tuple(
        (item.page_index, item.diff_dpi)
        for item in staged
        if isinstance(item, _Assessed) and isinstance(item.diff_dpi, int)
    )
    return _batch_colour_renders(handle, source, pages, options, without_text=False)


def _step_four(
    handle: DocumentHandle,
    item: _Assessed | PageFailure,
    drawn: _Drawn | None,
    source: PDFSource,
    options: PipelineOptions,
    *,
    with_text_drawn: _Drawn | None = None,
) -> Page:
    """Step 4: a page A2 could not read is A5b's ``fallback_page`` (render and OCR); else :func:`_finished`."""
    if isinstance(item, PageFailure):
        vision = pipeline._vision(options)
        return fallback_page(
            handle,
            item,
            source=source.path,
            password=source.password,
            identity=source.identity,
            sha256=source.sha256,
            ocr=options.ocr,
            options=vision,
        )
    return _finished(item, drawn, source, options, with_text_drawn=with_text_drawn)


def _backdrop_or_none(drawn: _Drawn | None) -> Backdrop | None:
    """Convert a RenderedPage to a Backdrop, or None when absent/refused/failed."""
    if isinstance(drawn, RenderedPage):
        return Backdrop(pixels=drawn.pixels, px_width=drawn.px_width, px_height=drawn.px_height)
    return None


def _finished(
    item: _Assessed,
    drawn: _Drawn | None,
    source: PDFSource,
    options: PipelineOptions,
    *,
    with_text_drawn: _Drawn | None = None,
) -> Page:
    """Step 3's visibility diff and background check, then step 4 routing."""
    assessment = item.assessment
    with_bg = _backdrop_or_none(with_text_drawn)
    without_bg = _backdrop_or_none(drawn)
    if isinstance(item.diff_dpi, int) and with_bg is not None and without_bg is not None:
        assessment = apply_visibility_diff(
            assessment, item.raw, with_text=with_bg, without_text=without_bg, ocr=options.ocr
        )
    background = _background(item, drawn) if item.background_dpi is not None else None
    if background is not None:
        assessment = assess_page(
            item.raw, ocr=options.ocr, recovered=item.recovered, background=background, _initial=assessment
        )
    return _routed(item.raw, assessment, source, options)


def _background(item: _Assessed, drawn: _Drawn | None) -> Backdrop | str | None:
    """The page's backdrop, why it could not be drawn, or None (the gate did not pass it); its batch's error raised."""
    if isinstance(item.background_dpi, str):
        return item.background_dpi
    if drawn is None:
        return None
    if isinstance(drawn, RenderedPage):
        return Backdrop(pixels=drawn.pixels, px_width=drawn.px_width, px_height=drawn.px_height)
    if isinstance(drawn, (RenderRefused, RenderFailed)):
        return str(drawn)
    raise drawn


def _routed(raw: RawPage, assessment: PageAssessment, source: PDFSource, options: PipelineOptions) -> Page:
    """Step 4: vision_page for vision, region OCR for hybrid pages with unmapped regions, else assemble."""
    if assessment.route == "vision":
        return vision_page(
            raw,
            assessment,
            source=source.path,
            password=source.password,
            identity=source.identity,
            sha256=source.sha256,
            min_image_dimension=options.min_image_dimension,
            options=pipeline._vision(options),
        )
    if assessment.route == "hybrid" and options.ocr != "never" and assessment.unmapped_regions:
        return hybrid_page(
            raw,
            assessment,
            source=source.path,
            password=source.password,
            identity=source.identity,
            sha256=source.sha256,
            min_image_dimension=options.min_image_dimension,
            dpi=options.dpi,
            max_render_pixels=options.max_render_pixels,
            sandbox=options.sandbox,
            options=pipeline._vision(options),
        )
    return _assembled_page(raw, assessment, source, options)


def _assembled_page(raw: RawPage, assessment: PageAssessment, source: PDFSource, options: PipelineOptions) -> Page:
    """A digital or hybrid page: A4a's lattice tables, then A4b's assembly."""
    lattice = find_lattice_tables(raw.segments.segments, assessment.pieces)
    return assemble_page(
        raw,
        assessment,
        lattice,
        source=source.path,
        password=source.password,
        identity=source.identity,
        sha256=source.sha256,
        min_image_dimension=options.min_image_dimension,
        dpi=options.dpi,
        max_render_pixels=options.max_render_pixels,
        sandbox=options.sandbox,
    )
