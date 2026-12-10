"""pypdfium2 engine for the v5 PDF document model (#365).

Internal: not exported from ``datagrunt`` or ``datagrunt.pdf``.

pdfium behaviour this module relies on, observed with pypdfium2 5.14.0 /
pdfium 156.0.8076.0 on ReportLab-, PyMuPDF- and hand-built PDFs (#365 T1),
and pinned by ``tests/pdf_tests/test_pdfium_engine.py``:

- Char boxes (``PdfTextPage.get_charbox``) and top-level object bounds
  (``PdfObject.get_bounds``) are ``(left, bottom, right, top)`` in PDF user
  space: bottom-left origin, unrotated, absolute (not relative to the
  CropBox). They are identical on every /Rotate and with or without a CropBox.
- ``PdfPage.get_bbox()`` (``FPDF_GetPageBoundingBox``) is the visible box:
  CropBox intersected with MediaBox, normalised, inherited from the page tree.
  ``get_mediabox()`` / ``get_cropbox()`` do NOT inherit (an inherited
  MediaBox reads as the 612 x 792 fallback), so geometry uses ``get_bbox()``.
- Rendering shows the visible box turned clockwise by ``get_rotation()``;
  ``get_size()`` is that displayed size (width and height swap on 90 / 270).
- An empty MediaBox (``[0 0 0 0]``) reads as (0, 0, 612, 792) in
  ``get_bbox()``, as the renderer draws it.
- ``/UserUnit`` is not supported: pdfium ignores it, so sizes are in user
  units (``/UserUnit 2`` on a 400 x 300 MediaBox reads, and renders, 400 x
  300), and so are this module's points.
- ``FPDF_LoadDocument`` returns NULL on failure and sets
  ``FPDF_GetLastError()``: ``FPDF_ERR_PASSWORD`` for a missing or wrong
  password, ``FPDF_ERR_SECURITY`` for an unknown security handler,
  ``FPDF_ERR_FILE`` when the OS refuses the read, ``FPDF_ERR_FORMAT`` for
  non-PDF, empty and truncated files. A successful load never resets that
  code, so it is read only after a NULL return. A well-formed file with no
  pages loads successfully; pypdfium2 5.14's path open then raises with the
  stale code (an unencrypted file can read as "Incorrect password") and leaks
  the document (``_open_pdf`` never calls ``FPDF_CloseDocument``). So this
  module loads with ``FPDF_LoadDocument`` itself, closes a zero-page
  document, and hands the handle to ``PdfDocument`` (a documented input).

Text (#365 T2): see :mod:`datagrunt.pdf._pdfium_text`.

Paths (#365 T3), pinned by ``tests/pdf_tests/test_pdfium_segments.py``:

- Path points (``FPDFPathSegment_GetPoint``) are in the path's own space.
  ``FPDFPageObj_GetMatrix`` of a path is the CTM at its painting operator
  inside its form, that form's /Matrix included; of a form object, the CTM
  at its ``Do`` in the parent's space. Neither includes an enclosing form's
  matrix, so page space is point x path matrix x each enclosing form's
  matrix, innermost first (``get_bounds()`` is no help: it is form space).
- pdfium writes every close as an edge: ``h``, ``s``, ``b`` and ``re``
  append a LINETO back to the subpath's start, flagged close (``re`` reads
  MOVETO + 4 LINETO). ``n`` and clip-only (``W n``) paths make no object.
- ``FPDFPageObj_GetStrokeWidth`` is ``w`` as written, in the path's space;
  a negative width strokes as a hairline, like 0. A zero-area fill (a
  zero-height ``re f``) paints as a hairline. A dash pattern does not
  change the path's points; ``FPDFPageObj_GetDashArray`` reads it as
  written, and pdfium strokes ``[0 0]`` and ``[4 0]`` solid.
- A number pdfium cannot read as a PDF number (``1e5``, or 39 digits)
  reads as 0, so such a ``cm`` collapses a path rather than overflowing.
- pdfium keeps the CTM in 32-bit floats: five ``1000000000 0 0 1000000000
  0 0 cm`` overflow it, and objects drawn under it read a matrix of
  ``(inf, nan, nan, inf, 0, 0)`` and NaN textpage boxes; pdfium renders the
  rest of the page. The engine skips and counts such objects.

Images (#365 T4), pinned by ``tests/pdf_tests/test_pdfium_images.py``:

- An image object's matrix maps its unit square into the enclosing form's
  space (that form's /Matrix included, an enclosing form's not), as a
  path's does, and so do its bounds; the engine composes form matrices.
  Inline images (``BI`` ... ``EI``) are image objects too, and an object
  under an overflowed CTM reads the same non-finite matrix as a path.
- ``FPDFImageObj_GetImageDataRaw`` is the stream as written, still
  filter-encoded but decrypted (an encrypted PDF's image hashes as the
  unencrypted one's), and an inline image's data between ``ID`` and ``EI``;
  an empty stream reads 0 bytes. Filter names are pdfium's full names (an
  inline ``/AHx`` reads ``ASCIIHexDecode``).
- ``FPDFImageObj_GetImageMetadata`` reads 0 bits per pixel and colour
  space 0 (unknown) for an image it cannot load (a missing or zero /Width,
  which reads as 0 px wide, or an empty stream); an image mask reads 1 bit
  and colour space 0; CMYK reads 24 bits (pdfium decodes it to RGB).
- ``FPDFImageObj_GetBitmap`` decodes at the image's own size (16 x 8
  samples drawn 80 x 40 pt decode 16 x 8; ``GetRenderedBitmap`` would
  resample to 80 x 40) as Gray or BGR, ignoring the matrix and any mask:
  CCITT and 1-bit images arrive as 8-bit gray, CMYK and Indexed as BGR.
  It returns NULL for an image it cannot load (a zero /Width, an empty
  stream).
- pdfium decodes a DCT image at its JPEG frame's (SOF) size whatever /Width
  says (declared 16 x 16 with a 2000 x 2000 frame decodes 2000 x 2000;
  declared 12000 x 12000 with a 16 x 16 frame, 16 x 16), and a JPX image at
  its codestream's SIZ size. ``FPDFImageObj_GetImageMetadata`` decodes a JPX
  image in full (0.14 s, 78 MB at 9000 x 9000) and OpenJPEG allocates ~12
  KB per tile as it reads the header (761 MB for a 2000 x 2000 codestream
  in 16 x 16 tiles); for DCT, Flate and CCITT the call reads no pixels
  (unchanged RSS at a 9000 x 9000 frame and a 9400 x 9400 Flate image of
  zeros). Behind LZWDecode, ASCII85Decode or ASCIIHexDecode (or FlateDecode
  or RunLengthDecode before another filter) it decodes the stream in full,
  whatever /Width says, so such a stream is checked first
  (:mod:`datagrunt.pdf._stream_decode`, see ``ImageStats``).
- pdfium decodes no side over 131071 (``/Width 131072`` reads bits per
  pixel 0 and a NULL bitmap) and reads ``/Width -5`` as 4294967291.
- ``FPDFImageObj_GetImageDataRaw``'s length query copies the stream too
  (4 ms against 8 ms for the read of a 200 MB stream).
  ``FPDFImageObj_GetImageDataDecoded`` of ``[/ASCII85Decode /DCTDecode]``
  (what ReportLab writes for every JPEG) is the JPEG as written; of
  ``[/FlateDecode /DCTDecode]`` it is the inflated JPEG with its
  ``/DecodeParms`` predictor undone (no pdfium API reads /DecodeParms), so a
  predictor can hide one frame behind another (#369 A5a).

Pages (#365 T5), pinned by ``tests/pdf_tests/test_pdfium_extract_page.py``:

- :func:`extract_page` loads a page once and reads its geometry, text,
  segments and images from that load, in that order. A PDFCorruptError in a
  stage becomes a :class:`PageFailure` naming the stage, with the message
  that stage's own function raises, so one bad page never fails a batch;
  any other error is a bug and propagates.
- Every walk of a page is bounded, each bound checked on pdfium's counts
  before what it counts is read: its objects, forms' contents included
  (:data:`MAX_PAGE_OBJECTS`, and no object in a form nested past 64), its
  path segments (:data:`MAX_PAGE_SEGMENTS`) and its textpage chars
  (``_pdfium_text.MAX_PAGE_CHARS``). A page past one is the PDFCorruptError
  of the stage that reached it, naming the bound: the page is not read,
  never read in part. A page whose own load passes the worker's memory cap
  (pdfium parses every form a page draws as it loads it) ends its worker
  instead (:mod:`datagrunt.pdf.pipeline`). :class:`RawPage` and
  :class:`PageFailure` are picklable: they cross the process pool.

Recovery (#366 task 3), pinned by ``tests/pdf_tests/test_pdfium_recover.py``
(see :mod:`datagrunt.pdf._pdfium_recover`):

- pdfium's textpage drops a text object whose box is under 0.01 pt wide
  (``Tf 0``; a tiny size: "HIDDEN" goes at 0.002 pt, stays at 0.004; ``Tz
  0.01`` goes, ``Tz 0.05`` stays) and a copy of identical text drawn within
  its duplicate window of one of the five text objects before it: 0.9 of
  its last glyph's advance at its ``Tf`` along x ("Total" at 12 pt goes 2.39
  pt away, stays 2.41; "TOTAL DUE MW" goes 10.18), whatever matrix scales
  the text, and about an eighth of its width across while the boxes
  overlap. The object keeps its chars but owns no textpage char, and
  ``FPDFTextObj_GetText`` reads it as empty. ``Tz`` is in the object's
  matrix (``Tz 0`` reads ``a = b = 0``); a ``Tf 0`` object's bounds are the
  point at its origin, a ``Tz 0`` one's a line with no width. So are a 12
  pt single space's and no-break space's (their glyph has no outline), and
  two spaces' that char spacing draws on one spot (a 12 pt re-layout spreads
  them apart; they read as a space): the text stage counts such objects as
  empty, not dropped.
- ``() Tj``, ``[] TJ``, ``[-500] TJ`` and a ``BT`` ... ``ET`` that shows
  nothing make no text object at all.
- ``FPDFTextObj_SetFontSize`` alone changes nothing the textpage reads;
  ``FPDFPageObj_SetMatrix`` after it lays the object out again, and a fresh
  textpage reads its text (a new size after the matrix: nothing). A copy
  moved off the text it copies reads too; left in place, it stays dropped.
  An object of a single space stays dropped, its box a point, at any size
  and matrix.
- These edits live in their page load only: a fresh load of the page drops
  the same objects. :func:`recover_dropped_text` loads the page itself and
  saves nothing.

Metadata (#372 A8a), pinned by ``tests/pdf_tests/test_pdfium_metadata.py``:
``FPDF_GetMetaText`` reads an /Info entry as UTF-16LE with a 2-byte NUL
terminator (a PDFDocEncoding or UTF-16BE string alike, decrypted in an
encrypted file); a missing entry, or a file with no /Info, reads as the
terminator alone (2 bytes). Its length query copies nothing, so
:func:`document_metadata` checks the length against its bound first.

Object boxes (#400), pinned by ``tests/pdf_tests/test_pdfium_object_boxes.py``:
:func:`page_object_boxes` gives the displayed box of every non-text object
the walk visits (paths, images, shadings, any object of an unknown type,
inside forms or not): pdfium's bounds in the object's form space
(``FPDFPageObj_GetBounds``: a stroke's box includes its width, a shading's
is its clip's, or the page's when it is unclipped), through every
enclosing form's matrix to page space. A form object itself has no box:
its bounds hold its contents, text included, and the walk boxes those
contents one by one. An object
whose bounds pdfium cannot read, or whose box is not finite, is counted in
``ObjectBoxes.unboxed``: the background check counts it as under all text.

Render guard (#369 A5a), pinned by ``tests/pdf_tests/test_render.py``:
:func:`image_refusal` walks a loaded page as :func:`page_images` does, its
walk bounded by an object count and the form depth, and refuses the render
at the first image A2 would not decode (or could not size), never decoding
a pixel. :func:`loaded_page` keeps that load open for the render.
"""

import ctypes
import errno
import hashlib
import math
import os
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from types import MappingProxyType
from typing import Literal, NamedTuple, NoReturn

import pypdfium2 as pdfium
import pypdfium2.raw as pdfium_c

from datagrunt.pdf._hidden_geometry import ClipPathPoly, ClipRegion, Occluder, intersect_clips
from datagrunt.pdf._path_segments import (
    IDENTITY,
    Matrix,
    NonFiniteGeometry,
    PageSegments,
    PathPaint,
    PathPoint,
    RawSegment,
    SegmentStats,
    path_segments,
)
from datagrunt.pdf._pdfium_common import Box, PdfiumFailure, WalkBoundHit, object_address, read_rgba
from datagrunt.pdf._pdfium_images import (
    DecodeRefused,
    ImageStats,
    OversizedStream,
    PageImages,
    PixelFacts,
    RawImage,
    collect_images,
    collect_images_and_refusal,
    declared_size,
    decoded_png,
    decoded_png_detached,
    image_outcomes,
    pixel_facts,
    read_filters,
    read_raw_stream,
    wrapped_codestream,
)
from datagrunt.pdf._pdfium_recover import (
    Display,
    RecoveredSpan,
    RecoveredText,
    RecoveryStats,
    Target,
    TextObject,
    is_glyphless,
    isolate_dropped,
    recovered_text,
)
from datagrunt.pdf._pdfium_text import ObjectWalk, PageText, RawSpan, TextStats, collect_text
from datagrunt.pdf._validate import checked_password as _checked_password
from datagrunt.pdf._validate import checked_path as _checked_path
from datagrunt.pdf._validate import (
    choice_str,
    finite_tuple,
    int_at_least,
    non_blank_str,
    optional_str,
    ordered_box,
    positive_float,
    strict_bool,
    typed_tuple,
)
from datagrunt.pdf.elements import _MAX_ASSET_BYTES
from datagrunt.pdf.exceptions import DatagruntPDFError, PDFCorruptError, PDFEncryptedError

collect_images_from_img_mod = collect_images

__all__ = [
    "DocumentHandle",
    "DocumentInfo",
    "ImageLoader",
    "ImageStats",
    "ObjectBoxes",
    "PageFailure",
    "PageGeometry",
    "PageImages",
    "PageSegments",
    "PageText",
    "RawImage",
    "RawPage",
    "RawSegment",
    "RawSpan",
    "RecoveredSpan",
    "RecoveredText",
    "RecoveryStats",
    "SegmentStats",
    "TextStats",
    "document_metadata",
    "extract_page",
    "image_refusal",
    "loaded_page",
    "open_document",
    "page_geometry",
    "page_images",
    "page_object_boxes",
    "page_segments",
    "page_text",
    "recover_dropped_text",
    "to_display_box",
]

# Process-wide reentrant lock serializing all pypdfium2 / FPDF_* C calls across threads.
_PDFIUM_LOCK = threading.RLock()

# ``get_rotation()`` normalises /Rotate (-90 reads 270, 450 reads 90, 45 reads 0).
_ROTATIONS = (0, 90, 180, 270)


def _checked_rotation(rotation_deg: object) -> int:
    """Return ``rotation_deg`` if it is one of 0, 90, 180, 270 (bool rejected)."""
    if isinstance(rotation_deg, bool) or not isinstance(rotation_deg, int):
        raise TypeError(f"rotation_deg must be an int, got {rotation_deg!r} ({type(rotation_deg).__name__})")
    if rotation_deg not in _ROTATIONS:
        raise ValueError(f"rotation_deg must be one of {_ROTATIONS}, got {rotation_deg!r}")
    return rotation_deg


def _checked_box(name: str, box: object, *, allow_empty: bool) -> Box:
    """Return ``box`` as 4 finite floats ``(left, bottom, right, top)``, edges in order."""
    left, bottom, right, top = finite_tuple(name, box, 4)
    ordered = left <= right and bottom <= top if allow_empty else left < right and bottom < top
    if not ordered:
        relation = "<=" if allow_empty else "<"
        raise ValueError(f"{name} must have left {relation} right and bottom {relation} top, got {box!r}")
    return left, bottom, right, top


def _fast_user_box(box: object) -> Box | None:
    """Fast-path check for a 4-float/int finite ordered user-space box."""
    if type(box) is not tuple or len(box) != 4:
        return None
    left, bottom, right, top = box
    t0, t1, t2, t3 = type(left), type(bottom), type(right), type(top)
    if not (
        (t0 is float or t0 is int)
        and (t1 is float or t1 is int)
        and (t2 is float or t2 is int)
        and (t3 is float or t3 is int)
    ):
        return None
    fl, fb, fr, ft = float(left), float(bottom), float(right), float(top)
    isfinite = math.isfinite
    if not (isfinite(fl) and isfinite(fb) and isfinite(fr) and isfinite(ft)):
        return None
    return (fl, fb, fr, ft) if fl <= fr and fb <= ft else None


def _to_display_checked(box: Box, *, rotation: int, page_box: Box) -> Box:
    """Map ``box`` to display coordinates given pre-checked ``rotation`` and ``page_box``."""
    fast = _fast_user_box(box)
    left, bottom, right, top = _checked_box("box", box, allow_empty=True) if fast is None else fast
    page_left, page_bottom, page_right, page_top = page_box
    match rotation:
        case 0:
            return left - page_left, page_top - top, right - page_left, page_top - bottom
        case 90:
            return bottom - page_bottom, left - page_left, top - page_bottom, right - page_left
        case 180:
            return page_right - right, bottom - page_bottom, page_right - left, top - page_bottom
        case _:  # 270: the only value left after _checked_rotation
            return page_top - top, page_right - right, page_top - bottom, page_right - left


def to_display_box(box: Box, *, rotation_deg: int, page_box: Box) -> Box:
    """Map a pdfium page-space box to a displayed, top-left box.

    Args:
        box: ``(left, bottom, right, top)`` in PDF user space, as pdfium
            reports char boxes and object bounds.
        rotation_deg: The page's clockwise /Rotate: 0, 90, 180, or 270.
        page_box: The page's visible box ``(left, bottom, right, top)``, as
            ``PdfPage.get_bbox()`` reports it (CropBox within MediaBox).

    Returns:
        ``(x0, y0, x1, y1)`` in points from the displayed page's top-left
        corner, with ``x0 <= x1`` and ``y0 <= y1``. A box outside the visible
        area keeps its (possibly negative) coordinates.

    Raises:
        TypeError: If ``rotation_deg`` is not an int (bool rejected) or a box
            is not a tuple of numbers.
        ValueError: If ``rotation_deg`` is not a right angle, a box value is
            not finite, ``box`` has reversed edges, or ``page_box`` is empty.
    """
    rotation = _checked_rotation(rotation_deg)
    _checked_box("box", box, allow_empty=True)
    checked_page = _checked_box("page_box", page_box, allow_empty=False)
    return _to_display_checked(box, rotation=rotation, page_box=checked_page)


@dataclass(frozen=True, slots=True, kw_only=True)
class PageGeometry:
    """One page's displayed size, rotation and visible-box offset.

    Attributes:
        page_number: 1-based page number.
        width_pt: Displayed width in points (after /Rotate).
        height_pt: Displayed height in points (after /Rotate).
        rotation_deg: Clockwise /Rotate: 0, 90, 180, or 270.
        crop_offset: ``(left, bottom)`` of the visible box (CropBox within
            MediaBox) in PDF user space; ``(0.0, 0.0)`` when it starts at
            the user-space origin.
    """

    page_number: int
    width_pt: float
    height_pt: float
    rotation_deg: int
    crop_offset: tuple[float, float]

    def __post_init__(self) -> None:
        int_at_least("page_number", self.page_number, 1)
        object.__setattr__(self, "width_pt", positive_float("width_pt", self.width_pt))
        object.__setattr__(self, "height_pt", positive_float("height_pt", self.height_pt))
        _checked_rotation(self.rotation_deg)
        object.__setattr__(self, "crop_offset", finite_tuple("crop_offset", self.crop_offset, 2))

    @property
    def page_box(self) -> Box:
        """The visible box ``(left, bottom, right, top)`` in PDF user space.

        This is the ``page_box`` :func:`to_display_box` takes: the displayed
        size turned back by the rotation, placed at ``crop_offset``.
        """
        quarter_turn = self.rotation_deg in (90, 270)
        across, up = (self.height_pt, self.width_pt) if quarter_turn else (self.width_pt, self.height_pt)
        left, bottom = self.crop_offset
        return left, bottom, left + across, bottom + up


class DocumentHandle:
    """An open pdfium document, owned by the engine.

    Callers never have to close it. pypdfium2 attaches a ``weakref.finalize``
    to every ``PdfDocument``; this handle holds the only reference and forms
    no reference cycle, so dropping the last reference to the handle closes
    the document at once, by refcounting alone. ``close()`` and ``with``
    release it early.

    Not thread-safe: pdfium is not, so a handle belongs to one thread of one
    process. It cannot be pickled; a worker process reopens the PDF from its
    path (and password) with :func:`open_document`.
    """

    __slots__ = ("_pdf", "_page_count")

    def __init__(self, pdf: pdfium.PdfDocument) -> None:
        if not isinstance(pdf, pdfium.PdfDocument):
            raise TypeError(f"pdf must be a pypdfium2 PdfDocument, got {type(pdf).__name__}")
        with _PDFIUM_LOCK:
            page_count = len(pdf)
        if page_count < 1:
            raise ValueError("pdf has no pages: a DocumentHandle needs at least one")
        self._pdf = pdf
        self._page_count: int = page_count

    @property
    def closed(self) -> bool:
        """True once the pdfium document is closed."""
        return self._pdf.raw is None

    @property
    def page_count(self) -> int:
        """Number of pages, at least 1: the handle refuses a document with none."""
        self._require_open()
        return self._page_count

    def close(self) -> None:
        """Close the pdfium document now; closing twice is a no-op."""
        with _PDFIUM_LOCK:
            self._pdf.close()

    def __enter__(self) -> "DocumentHandle":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def __reduce__(self) -> NoReturn:
        raise TypeError(
            "DocumentHandle cannot be pickled: a pdfium document belongs to one process and is not "
            "thread-safe; send the PDF's path (and password) instead and reopen it from its path "
            "with open_document() in the worker"
        )

    def _require_open(self) -> pdfium.PdfDocument:
        if self.closed:
            raise ValueError("document handle is closed")
        return self._pdf


# FPDF_GetLastError() codes after a failed FPDF_LoadDocument, named as pdfium's docs name them.
_LOAD_ERROR_NAMES = MappingProxyType(
    {
        pdfium_c.FPDF_ERR_UNKNOWN: "Unknown error",
        pdfium_c.FPDF_ERR_FILE: "File access error",
        pdfium_c.FPDF_ERR_FORMAT: "Data format error",
        pdfium_c.FPDF_ERR_PASSWORD: "Incorrect password error",
        pdfium_c.FPDF_ERR_SECURITY: "Unsupported security scheme error",
        pdfium_c.FPDF_ERR_PAGE: "Page not found or content error",
    }
)

# pypdfium2's path encoding for FPDF_LoadDocument, so both open the same files.
_PATH_ERRORS = "strict" if sys.platform.startswith("win32") else "surrogateescape"


def _load_error(path: Path, password: str | None, code: int) -> Exception:
    """Translate a failed FPDF_LoadDocument's last-error code into a datagrunt error."""
    if code == pdfium_c.FPDF_ERR_PASSWORD:
        if password is None:
            return PDFEncryptedError(f"{path} is encrypted; pass its password to open it")
        return PDFEncryptedError(f"{path} is encrypted and the password is incorrect")
    if code == pdfium_c.FPDF_ERR_SECURITY:
        return PDFEncryptedError(f"{path} is encrypted with a security handler pdfium does not support")
    reason = _LOAD_ERROR_NAMES.get(code, f"error code {code}")
    if code == pdfium_c.FPDF_ERR_FILE:
        # The path is a file (checked first), so the OS refused the read.
        return PermissionError(errno.EACCES, f"pdfium cannot read the file (pdfium: {reason})", str(path))
    return PDFCorruptError(f"{path} is not a readable PDF (pdfium: {reason})")


def _load_raw_document(path: Path, password: str | None) -> pdfium_c.FPDF_DOCUMENT:
    """Load ``path`` with FPDF_LoadDocument; return a handle to a document with pages."""
    resolved = path.expanduser().resolve()
    if not resolved.is_file():
        raise FileNotFoundError(errno.ENOENT, "not an existing file", str(path))
    encoded_path = (str(resolved) + "\x00").encode("utf-8", errors=_PATH_ERRORS)
    encoded_password = None if password is None else (password + "\x00").encode("utf-8")
    raw = pdfium_c.FPDF_LoadDocument(encoded_path, encoded_password)
    if not raw:
        raise _load_error(path, password, pdfium_c.FPDF_GetLastError())
    if pdfium_c.FPDF_GetPageCount(raw) < 1:
        pdfium_c.FPDF_CloseDocument(raw)
        raise PDFCorruptError(f"{path} has no pages")
    return raw


def open_document(path: str | os.PathLike[str], *, password: str | None = None) -> DocumentHandle:
    """Open the PDF at ``path`` with pdfium.

    Args:
        path: Path to the PDF file.
        password: The user or owner password of an encrypted PDF; ignored by
            pdfium for an unencrypted one.

    Returns:
        A handle that closes the document when it is dropped (or on
        ``close()`` / ``with`` exit, if the caller wants it earlier).

    Raises:
        TypeError: If ``path`` is not a str or os.PathLike of str, or
            ``password`` is not a str or None.
        ValueError: If ``password`` contains NUL.
        FileNotFoundError: If ``path`` is not an existing file.
        PDFEncryptedError: If the password is missing or wrong, or the file
            uses a security handler pdfium does not support.
        PermissionError: If the OS refuses to let pdfium read the file
            (``errno`` is ``EACCES``).
        PDFCorruptError: If the file is not a readable PDF or has no pages
            (``page_number`` is None: the container itself is unreadable).
    """
    source = _checked_path(path)
    checked_pw = _checked_password(password)
    with _PDFIUM_LOCK:
        raw = _load_raw_document(source, checked_pw)
        return DocumentHandle(pdfium.PdfDocument(raw))


# An /Info entry is read whole or not at all: the asset limit (1 GiB) bounds the copy.
_MAX_META_TEXT_BYTES = _MAX_ASSET_BYTES
# FPDF_GetMetaText ends every value with a UTF-16 NUL.
_META_TERMINATOR_BYTES = 2


@dataclass(frozen=True, slots=True, kw_only=True)
class DocumentInfo:
    """A document's /Info entries, as :func:`document_metadata` reads them.

    Attributes:
        title: /Title verbatim, or None when it is missing or blank.
        author: /Author verbatim, or None when it is missing or blank.
    """

    title: str | None
    author: str | None

    def __post_init__(self) -> None:
        optional_str("title", self.title)
        optional_str("author", self.author)


def document_metadata(handle: DocumentHandle) -> DocumentInfo:
    """Return the document's /Title and /Author, read with pdfium's ``FPDF_GetMetaText``.

    Each value is decoded from UTF-16LE as written: nothing is stripped or
    replaced (a lone surrogate is kept, as page text keeps it). A missing
    or blank (whitespace-only) value is None.

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle.
        ValueError: If ``handle`` is closed.
        DatagruntPDFError: If a value is over :data:`_MAX_META_TEXT_BYTES`
            (the asset limit): it is refused unread, never cut short.
    """
    if not isinstance(handle, DocumentHandle):
        raise TypeError(f"handle must be a DocumentHandle, got {type(handle).__name__}")
    with _PDFIUM_LOCK:
        raw = handle._require_open().raw
        return DocumentInfo(title=_meta_text(raw, "Title"), author=_meta_text(raw, "Author"))


def _meta_text(raw: pdfium_c.FPDF_DOCUMENT, tag: str) -> str | None:
    """The /Info entry ``tag``, decoded; None when it is missing or blank."""
    key = tag.encode("ascii")
    size = pdfium_c.FPDF_GetMetaText(raw, key, None, 0)
    if size > _MAX_META_TEXT_BYTES:
        bound = f"over the {_MAX_META_TEXT_BYTES}-byte bound: it is not read"
        raise DatagruntPDFError(f"the document's /{tag} is {size} bytes (UTF-16LE), {bound}")
    if size <= _META_TERMINATOR_BYTES:
        return None
    buffer = ctypes.create_string_buffer(size)
    pdfium_c.FPDF_GetMetaText(raw, key, buffer, size)
    text = buffer.raw[: size - _META_TERMINATOR_BYTES].decode("utf-16-le", errors="surrogatepass")
    return text if text.strip() else None


def _checked_index(index: object, page_count: int) -> int:
    """Return ``index`` if it is an int in ``0..page_count - 1`` (no wraparound)."""
    if isinstance(index, bool) or not isinstance(index, int):
        raise TypeError(f"index must be an int, got {index!r} ({type(index).__name__})")
    if not 0 <= index < page_count:
        raise IndexError(f"index must be in 0..{page_count - 1}, got {index}")
    return index


def _load_page(handle: object, index: object) -> tuple[pdfium.PdfPage, int]:
    """Validate ``handle`` and ``index``; load the page and return it with its 1-based number."""
    if not isinstance(handle, DocumentHandle):
        raise TypeError(f"handle must be a DocumentHandle, got {type(handle).__name__}")
    pdf = handle._require_open()
    page_number = _checked_index(index, handle.page_count) + 1
    try:
        return pdf[page_number - 1], page_number
    except pdfium.PdfiumError as exc:
        raise PDFCorruptError(f"page {page_number} is unreadable: {exc}", page_number=page_number) from exc


def _read_geometry(page: pdfium.PdfPage, page_number: int) -> PageGeometry:
    """Read a loaded page's displayed geometry."""
    try:
        rotation, visible_box = page.get_rotation(), page.get_bbox()
    except pdfium.PdfiumError as exc:
        raise PDFCorruptError(f"page {page_number} is unreadable: {exc}", page_number=page_number) from exc
    try:
        left, bottom, right, top = _checked_box("visible box", visible_box, allow_empty=False)
    except ValueError as exc:
        message = f"page {page_number} has no visible area (CropBox within MediaBox): {exc}"
        raise PDFCorruptError(message, page_number=page_number) from exc
    across, up = right - left, top - bottom
    width, height = (up, across) if rotation in (90, 270) else (across, up)
    return PageGeometry(
        page_number=page_number, width_pt=width, height_pt=height, rotation_deg=rotation, crop_offset=(left, bottom)
    )


def page_geometry(handle: DocumentHandle, index: int) -> PageGeometry:
    """Return the displayed geometry of the page at 0-based ``index``.

    The size comes from ``get_bbox()`` (the visible box, inherited from the
    page tree) turned by ``get_rotation()``; this equals pdfium's own
    ``get_size()``. The page handle is closed before returning.

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle, or ``index`` is not
            an int (bool rejected).
        ValueError: If ``handle`` is closed.
        IndexError: If ``index`` is outside ``0..page_count - 1``.
        PDFCorruptError: If pdfium cannot load the page, or its CropBox and
            MediaBox leave no visible area (``page_number`` is set).
    """
    with _PDFIUM_LOCK:
        page, page_number = _load_page(handle, index)
        try:
            return _read_geometry(page, page_number)
        finally:
            page.close()


# pdfium parses Form XObjects at most 40 levels deep (observed: 80 nested
# forms yield the text of 40), so this bound reaches every object it parsed.
_MAX_FORM_DEPTH = 64

# The most objects one page's walk reads, forms' contents included; each extraction walk and a loader's walk pass it
# (the render guard passes its own). A page holding more is not read: it fails whole, naming the bound, never read in
# part. Extraction walks a page five times and asks pdfium about each object: ~1.5 KiB of its worker's memory an
# object (a page of 611,669 objects, nested forms in a 2.4 KB file, peaked at 1 GiB and took 9 s), so a page at the
# bound stays well inside the page worker's 2 GiB memory cap.
MAX_PAGE_OBJECTS = 500_000


def _children(
    count: int, get_child: Callable[[int], pdfium_c.FPDF_PAGEOBJECT], owner: str
) -> list[pdfium_c.FPDF_PAGEOBJECT]:
    """The ``count`` objects of the page or a form, in paint order; ``owner`` names it."""
    if count < 0:
        raise PdfiumFailure(f"count the objects of {owner}")
    children = []
    for index in range(count):
        child = get_child(index)
        if not child:
            raise PdfiumFailure(f"read object {index} of {owner}")
        children.append(child)
    return children


def _page_objects_and_types(
    page_raw: pdfium_c.FPDF_PAGE, *, max_objects: int
) -> tuple[list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]], list[int]]:
    """Every page object in depth-first paint order plus its ``FPDFPageObj_GetType`` code."""
    count = pdfium_c.FPDFPage_CountObjects(page_raw)
    total = _counted(0, count, max_objects, "the page holds {count} objects, over the walk's {bound}-object bound")
    top = _children(count, partial(pdfium_c.FPDFPage_GetObject, page_raw), "the page")
    ordered: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] = []
    kinds: list[int] = []
    get_type = pdfium_c.FPDFPageObj_GetType
    form_kind = pdfium_c.FPDF_PAGEOBJ_FORM
    stack = [(iter(top), -1)]
    while stack:
        siblings, parent = stack[-1]
        child = next(siblings, None)
        if child is None:
            stack.pop()
            continue
        kind = get_type(child)
        ordered.append((child, parent))
        kinds.append(kind)
        if kind != form_kind:
            continue
        form_index, count = len(ordered) - 1, pdfium_c.FPDFFormObj_CountObjects(child)
        owner = f"form object {form_index}"
        if len(stack) > _MAX_FORM_DEPTH:
            if count > 0:
                raise WalkBoundHit(
                    f"{owner} holds {count} object(s) past the walk's {_MAX_FORM_DEPTH}-form depth bound"
                )
            continue
        over = owner + " holds {count} objects, which take the page over the walk's {bound}-object bound"
        total = _counted(total, count, max_objects, over)
        stack.append((iter(_children(count, partial(pdfium_c.FPDFFormObj_GetObject, child), owner)), form_index))
    return ordered, kinds


def _page_objects(page_raw: pdfium_c.FPDF_PAGE, *, max_objects: int) -> list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]]:
    """Every page object in depth-first paint order (a form, then its contents), within ``max_objects``."""
    return _page_objects_and_types(page_raw, max_objects=max_objects)[0]


def _counted(total: int, count: int, max_objects: int, message: str) -> int:
    """``total`` plus a pdfium ``count`` of objects (a negative count fails in _children, called next).

    Raises WalkBoundHit, with ``message`` formatted, if that passes ``max_objects``.
    """
    added = total + count
    if added > max_objects:
        raise WalkBoundHit(message.format(count=count, bound=max_objects))
    return added


def _text_walk(objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]], kinds: list[int] | None = None) -> ObjectWalk:
    """The walk as the text stage reads it: each text object's index and address, and which draw no glyph."""
    text_kind = pdfium_c.FPDF_PAGEOBJ_TEXT
    if kinds is None:
        get_type = pdfium_c.FPDFPageObj_GetType
        indices = {
            object_address(obj): index for index, (obj, _form) in enumerate(objects) if get_type(obj) == text_kind
        }
    else:
        indices = {
            object_address(obj): index
            for index, ((obj, _form), kind) in enumerate(zip(objects, kinds, strict=True))
            if kind == text_kind
        }
    return ObjectWalk(indices, frozenset(indices), partial(_glyphless, objects, indices))


def _glyphless(objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]], indices: dict[int, int], address: int) -> bool:
    """Whether the walked text object at ``address`` draws no glyph with extent (its own matrix: its box's space)."""
    index = indices[address]
    text_object, _form = objects[index]
    label = f"object {index}"
    return is_glyphless(text_object, _read_matrix(text_object, label), label)


def _pdfium_error(page_number: int, failure: PdfiumFailure) -> PDFCorruptError:
    """The PDFCorruptError for a pdfium call that failed on page ``page_number``."""
    return PDFCorruptError(f"page {page_number}: pdfium cannot {failure}", page_number=page_number)


@contextmanager
def _pdfium_errors(page_number: int) -> Iterator[None]:
    """Raise a PdfiumFailure or a WalkBoundHit from inside as page ``page_number``'s PDFCorruptError."""
    try:
        yield
    except PdfiumFailure as exc:
        raise _pdfium_error(page_number, exc) from exc
    except WalkBoundHit as exc:
        message = f"page {page_number}: {exc}; the page is not read"
        raise PDFCorruptError(message, page_number=page_number) from exc


@contextmanager
def _opened_textpage(page: pdfium.PdfPage, page_number: int) -> Iterator[pdfium.PdfTextPage]:
    """A textpage of the loaded ``page``, closed on leaving; a failed load is the page's PDFCorruptError."""
    try:
        textpage = page.get_textpage()
    except pdfium.PdfiumError as exc:
        message = f"page {page_number}: pdfium cannot load the text page: {exc}"
        raise PDFCorruptError(message, page_number=page_number) from exc
    try:
        yield textpage
    finally:
        textpage.close()


def _read_page_text_objects_and_types(
    page: pdfium.PdfPage, geometry: PageGeometry
) -> tuple[PageText, list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]], list[int]]:
    """Read a loaded page's spans, walked object tree, and object types once, closing its textpage."""
    page_number = geometry.page_number
    with _opened_textpage(page, page_number) as textpage, _pdfium_errors(page_number):
        objects, kinds = _page_objects_and_types(page.raw, max_objects=MAX_PAGE_OBJECTS)
        walk = _text_walk(objects, kinds)
        text_clips = _text_clips(objects, kinds, geometry)
        collected = collect_text(textpage.raw, _display_mapping(geometry), walk, text_clips=text_clips)
        return collected.page_text, objects, kinds


def _read_page_text_and_objects(
    page: pdfium.PdfPage, geometry: PageGeometry
) -> tuple[PageText, list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]]]:
    """Read a loaded page's spans and walked object tree once, closing its textpage."""
    text, objects, _kinds = _read_page_text_objects_and_types(page, geometry)
    return text, objects


def _read_page_text(page: pdfium.PdfPage, geometry: PageGeometry) -> PageText:
    """Read a loaded page's spans, closing its textpage."""
    return _read_page_text_and_objects(page, geometry)[0]


def page_text(handle: DocumentHandle, index: int) -> PageText:
    """Return the text spans and textpage counts of the page at 0-based ``index``.

    One pass over the textpage: chars pdfium inserted (generated spaces and
    line breaks, and ownerless spaces between right-to-left words) are
    counted and skipped, and become a ``generated_breaks`` offset when they
    fall inside a span; every other char joins the span of its owning text
    object (see :class:`RawSpan`), unless pdfium places that object at a
    non-finite position or size: it is skipped whole and counted
    (``TextStats.skipped_nonfinite_objects``), and the page's other text is
    kept. Text objects that own no char are counted
    (``TextStats.dropped_text_objects``: see :func:`recover_dropped_text`).
    Boxes are mapped to the displayed page with :func:`to_display_box`.
    The page and textpage handles are closed before returning.

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle, or ``index`` is not
            an int (bool rejected).
        ValueError: If ``handle`` is closed.
        IndexError: If ``index`` is outside ``0..page_count - 1``.
        PDFCorruptError: If pdfium cannot load the page or its textpage, or a
            pdfium call on them fails, or the page is past a walk bound: its
            objects (:data:`MAX_PAGE_OBJECTS`) or its textpage's chars
            (``_pdfium_text.MAX_PAGE_CHARS``) (``page_number`` is set).
    """
    with _PDFIUM_LOCK:
        page, page_number = _load_page(handle, index)
        try:
            return _read_page_text(page, _read_geometry(page, page_number))
        finally:
            page.close()


# pdfium's path segment types, as PathPoint kinds (FPDF_SEGMENT_UNKNOWN, -1, is a failure).
_POINT_KINDS: MappingProxyType[int, Literal["move", "line", "curve"]] = MappingProxyType(
    {
        pdfium_c.FPDF_SEGMENT_MOVETO: "move",
        pdfium_c.FPDF_SEGMENT_LINETO: "line",
        pdfium_c.FPDF_SEGMENT_BEZIERTO: "curve",
    }
)
_FILL_MODES = (pdfium_c.FPDF_FILLMODE_NONE, pdfium_c.FPDF_FILLMODE_ALTERNATE, pdfium_c.FPDF_FILLMODE_WINDING)


def _read_paint(path: pdfium_c.FPDF_PAGEOBJECT, label: str) -> PathPaint:
    """Read how a path object is painted: stroke and fill, line width and dashes (if stroked), colours."""
    fill_mode, stroke = ctypes.c_int(), ctypes.c_int()
    if not pdfium_c.FPDFPath_GetDrawMode(path, fill_mode, stroke) or fill_mode.value not in _FILL_MODES:
        raise PdfiumFailure(f"read the draw mode of {label}")
    width = ctypes.c_float()
    if stroke.value and not pdfium_c.FPDFPageObj_GetStrokeWidth(path, width):
        raise PdfiumFailure(f"read the stroke width of {label}")
    return PathPaint(
        stroked=bool(stroke.value),
        filled=fill_mode.value != pdfium_c.FPDF_FILLMODE_NONE,
        stroke_width=width.value,
        dashed=bool(stroke.value) and _is_dashed(path, label),
        stroke_rgba=read_rgba(pdfium_c.FPDFPageObj_GetStrokeColor, path, f"stroke colour of {label}"),
        fill_rgba=read_rgba(pdfium_c.FPDFPageObj_GetFillColor, path, f"fill colour of {label}"),
    )


# Maximum dash-array entries copied from PDFium per stroked path (#454 item 3).
# FPDFPageObj_GetDashArray refuses partial prefix reads (returns 0 if n < count),
# so arrays longer than this bound are treated as dashed in O(1) without copying.
_MAX_DASH_COUNT = 256


def _read_dashes(path: pdfium_c.FPDF_PAGEOBJECT, label: str) -> tuple[float, ...] | None:
    """Read a path object's dash array (empty for solid, None when over :data:`_MAX_DASH_COUNT`)."""
    count = pdfium_c.FPDFPageObj_GetDashCount(path)
    if count < 0:
        raise PdfiumFailure(f"read the dash pattern of {label}")
    if count == 0:
        return ()
    if count > _MAX_DASH_COUNT:
        return None
    dashes = (ctypes.c_float * count)()
    if not pdfium_c.FPDFPageObj_GetDashArray(path, dashes, count):
        raise PdfiumFailure(f"read the dash pattern of {label}")
    return tuple(dashes)


def _is_dashed(path: pdfium_c.FPDF_PAGEOBJECT, label: str) -> bool:
    """Whether a stroked path object's dash pattern leaves gaps, bounded at :data:`_MAX_DASH_COUNT`."""
    dashes = _read_dashes(path, label)
    return True if dashes is None else _leaves_gaps(dashes)


def _leaves_gaps(dashes: tuple[float, ...]) -> bool:
    """Whether a dash array strokes with gaps.

    Its odd entries are the gaps; an odd-length array repeats, so each entry
    is a gap in turn. pdfium strokes an all-zero array (and one whose gaps
    are all 0) solid.
    """
    gaps = dashes[1::2] if len(dashes) % 2 == 0 else dashes
    return any(value > 0 for value in gaps) and any(value != 0 for value in dashes)


# The most path segments (points) one page's walk reads, over all its paths. A page holding more is not read: it fails
# whole, naming the path that passed the bound. Each segment costs its worker ~0.9 KiB as it is read and laid out (a
# path of 1,000,001 segments, in a 23 KB file, peaked at 0.95 GiB and took 6 s), so a page at the bound stays inside
# the page worker's 2 GiB memory cap.
MAX_PAGE_SEGMENTS = 1_000_000


class _SegmentRoom:
    """The path segments a page's walk may still read: :data:`MAX_PAGE_SEGMENTS` at first."""

    __slots__ = ("remaining",)

    def __init__(self) -> None:
        self.remaining = MAX_PAGE_SEGMENTS

    def take(self, count: int, label: str) -> None:
        """Take ``count`` segments of path ``label``; WalkBoundHit, naming it, if they are more than are left."""
        if count > self.remaining:
            bound = f"the walk's {MAX_PAGE_SEGMENTS}-segment bound"
            raise WalkBoundHit(f"{label}'s {count} path segments take the page over {bound}")
        self.remaining -= count


def _read_points(path: pdfium_c.FPDF_PAGEOBJECT, label: str, room: _SegmentRoom) -> list[PathPoint]:
    """Read a path object's points, in its own space, once ``room`` takes their count (none is read past it)."""
    count = pdfium_c.FPDFPath_CountSegments(path)
    if count < 0:
        raise PdfiumFailure(f"count the path segments of {label}")
    room.take(count, label)
    return _read_counted_points(path, count, label)


class _PathScratch:
    """Reusable ctypes buffers hoisted once per page walk to avoid per-object allocations."""

    __slots__ = ("bounds", "fill_mode", "fs_matrix", "pt_xy", "rgba", "stroke", "stroke_width")

    def __init__(self) -> None:
        self.fs_matrix = pdfium_c.FS_MATRIX()
        self.bounds = (ctypes.c_float(), ctypes.c_float(), ctypes.c_float(), ctypes.c_float())
        self.fill_mode = ctypes.c_int()
        self.stroke = ctypes.c_int()
        self.stroke_width = ctypes.c_float()
        self.rgba = (ctypes.c_uint(), ctypes.c_uint(), ctypes.c_uint(), ctypes.c_uint())
        self.pt_xy = (ctypes.c_float(), ctypes.c_float())


def _read_counted_points(
    path: pdfium_c.FPDF_PAGEOBJECT,
    count: int,
    label: str,
    pt_xy: tuple[ctypes.c_float, ctypes.c_float] | None = None,
) -> list[PathPoint]:
    """Read ``count`` already-charged path segments from ``path``."""
    points: list[PathPoint] = []
    x, y = (ctypes.c_float(), ctypes.c_float()) if pt_xy is None else pt_xy
    make_pt = PathPoint
    get_seg = pdfium_c.FPDFPath_GetPathSegment
    get_type = pdfium_c.FPDFPathSegment_GetType
    get_pt = pdfium_c.FPDFPathSegment_GetPoint
    get_close = pdfium_c.FPDFPathSegment_GetClose
    kinds = _POINT_KINDS
    for index in range(count):
        segment = get_seg(path, index)
        kind = kinds.get(get_type(segment)) if segment else None
        if kind is None or not get_pt(segment, x, y):
            raise PdfiumFailure(f"read path segment {index} of {label}")
        points.append(make_pt(kind, x.value, y.value, bool(get_close(segment))))
    return points


def _read_matrix(obj: pdfium_c.FPDF_PAGEOBJECT, label: str, raw_buf: pdfium_c.FS_MATRIX | None = None) -> Matrix:
    """Read a page object's matrix (path_segments skips a path whose composed matrix is not finite)."""
    raw = pdfium_c.FS_MATRIX() if raw_buf is None else raw_buf
    if not pdfium_c.FPDFPageObj_GetMatrix(obj, raw):
        raise PdfiumFailure(f"read the matrix of {label}")
    return Matrix(raw.a, raw.b, raw.c, raw.d, raw.e, raw.f)


_FAST_CULL_PT = 11.9


def _own_precancel_mag(own: Matrix, l_v: float, b_v: float, r_v: float, t_v: float) -> float | None:
    """Upper bound on binary32 intermediate magnitudes inside ``FPDFPageObj_GetBounds`` before ``own`` cancellation."""
    a, b, c, d, e, f = own
    w_max = max(abs(l_v - e), abs(r_v - e), abs(b_v - f), abs(t_v - f))
    post_max = max(abs(l_v), abs(b_v), abs(r_v), abs(t_v), abs(e), abs(f), w_max)
    if b == 0.0 and c == 0.0:
        if a == 0.0 or d == 0.0:
            return None
        return post_max
    det = a * d - b * c
    frob2 = a * a + b * b + c * c + d * d
    if not (math.isfinite(det) and math.isfinite(frob2)) or frob2 == 0.0 or abs(det) <= 1e-6 * frob2:
        return None
    bound = max(post_max, (frob2 / abs(det)) * w_max)
    return bound if math.isfinite(bound) else None


def _culled_from_bounds(l_v: float, b_v: float, r_v: float, t_v: float, *, own: Matrix, outer: Matrix) -> bool:
    """True when pre-read ``(l_v, b_v, r_v, t_v)`` mapped by ``outer`` is provably < 11.9 pt in both axes."""
    isfinite = math.isfinite
    if not (isfinite(l_v) and isfinite(b_v) and isfinite(r_v) and isfinite(t_v)):
        return False
    pre_mag = _own_precancel_mag(own, l_v, b_v, r_v, t_v)
    if pre_mag is None:
        return False
    if outer is IDENTITY or outer == IDENTITY:
        slack = pre_mag * 1e-5
        return isfinite(slack) and (abs(r_v - l_v) + slack) < _FAST_CULL_PT and (abs(t_v - b_v) + slack) < _FAST_CULL_PT
    oa, ob, oc, od, oe, of_ = outer
    scale = max(abs(oa) + abs(oc), abs(ob) + abs(od))
    slack = pre_mag * scale * 1e-5
    x0, x1 = oa * l_v + oc * b_v + oe, oa * r_v + oc * b_v + oe
    x2, x3 = oa * l_v + oc * t_v + oe, oa * r_v + oc * t_v + oe
    y0, y1 = ob * l_v + od * b_v + of_, ob * r_v + od * b_v + of_
    y2, y3 = ob * l_v + od * t_v + of_, ob * r_v + od * t_v + of_
    all_fin = (
        isfinite(x0)
        and isfinite(x1)
        and isfinite(x2)
        and isfinite(x3)
        and isfinite(y0)
        and isfinite(y1)
        and isfinite(y2)
        and isfinite(y3)
        and isfinite(slack)
    )
    if not all_fin:
        return False
    return (max(x0, x1, x2, x3) - min(x0, x1, x2, x3) + slack) < _FAST_CULL_PT and (
        max(y0, y1, y2, y3) - min(y0, y1, y2, y3) + slack
    ) < _FAST_CULL_PT


def _culled_by_outer_bounds(
    path: pdfium_c.FPDF_PAGEOBJECT,
    *,
    own: Matrix,
    outer: Matrix,
    bounds_buf: tuple[ctypes.c_float, ctypes.c_float, ctypes.c_float, ctypes.c_float] | None = None,
) -> bool:
    """True when ``FPDFPageObj_GetBounds(path)`` mapped by ``outer`` is provably < 11.9 pt in both axes."""
    left, bottom, right, top = (
        (ctypes.c_float(), ctypes.c_float(), ctypes.c_float(), ctypes.c_float()) if bounds_buf is None else bounds_buf
    )
    if not pdfium_c.FPDFPageObj_GetBounds(path, left, bottom, right, top):
        return False
    return _culled_from_bounds(left.value, bottom.value, right.value, top.value, own=own, outer=outer)


def _path_object_segments(
    path: pdfium_c.FPDF_PAGEOBJECT,
    index: int,
    matrix: Matrix,
    to_display: Callable[[Box], Box],
    room: _SegmentRoom,
    *,
    own: Matrix = IDENTITY,
    outer: Matrix = IDENTITY,
    scratch: _PathScratch | None = None,
) -> list[RawSegment] | None:
    """The segments of path object ``index`` (matrix to page space ``matrix``), or None if non-finite."""
    label = f"object {index}"
    fill_mode, stroke = (ctypes.c_int(), ctypes.c_int()) if scratch is None else (scratch.fill_mode, scratch.stroke)
    if not pdfium_c.FPDFPath_GetDrawMode(path, fill_mode, stroke) or fill_mode.value not in _FILL_MODES:
        raise PdfiumFailure(f"read the draw mode of {label}")
    width = ctypes.c_float() if scratch is None else scratch.stroke_width
    width_val = 0.0
    if stroke.value:
        if not pdfium_c.FPDFPageObj_GetStrokeWidth(path, width):
            raise PdfiumFailure(f"read the stroke width of {label}")
        width_val = width.value
    count = pdfium_c.FPDFPath_CountSegments(path)
    if count < 0:
        raise PdfiumFailure(f"count the path segments of {label}")
    room.take(count, label)
    painted = bool(stroke.value) or fill_mode.value != pdfium_c.FPDF_FILLMODE_NONE
    if (
        count > 0
        and painted
        and matrix.is_finite()
        and (matrix is own or own.is_finite())
        and math.isfinite(width_val)
        and _culled_by_outer_bounds(path, own=own, outer=outer, bounds_buf=None if scratch is None else scratch.bounds)
    ):
        return []
    rgba_buf = None if scratch is None else scratch.rgba
    paint = PathPaint(
        stroked=bool(stroke.value),
        filled=fill_mode.value != pdfium_c.FPDF_FILLMODE_NONE,
        stroke_width=width_val,
        dashed=bool(stroke.value) and _is_dashed(path, label),
        stroke_rgba=read_rgba(pdfium_c.FPDFPageObj_GetStrokeColor, path, f"stroke colour of {label}", rgba_buf),
        fill_rgba=read_rgba(pdfium_c.FPDFPageObj_GetFillColor, path, f"fill colour of {label}", rgba_buf),
    )
    points = _read_counted_points(path, count, label, None if scratch is None else scratch.pt_xy)
    try:
        return path_segments(points, matrix=matrix, paint=paint, object_index=index, to_display=to_display)
    except NonFiniteGeometry:
        return None


def _objects_in_forms(
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]], kind: int
) -> Iterator[tuple[int, pdfium_c.FPDF_PAGEOBJECT, Matrix, Matrix]]:
    """Each walked object of type ``kind`` (not a form): its walk index, its matrix and its forms' matrix.

    pdfium's object matrix maps into the enclosing form's space only, so
    each form's matrix to page space is composed here, in walk order (a form
    precedes its contents); the last item maps the object's form space to
    page space (IDENTITY off a form).
    """
    form_matrices: dict[int, Matrix] = {}
    for index, (obj, form) in enumerate(objects):
        obj_kind = pdfium_c.FPDFPageObj_GetType(obj)
        if obj_kind not in (kind, pdfium_c.FPDF_PAGEOBJ_FORM):
            continue
        own, outer = _read_matrix(obj, f"object {index}"), form_matrices[form] if form >= 0 else IDENTITY
        if obj_kind == pdfium_c.FPDF_PAGEOBJ_FORM:
            # A non-finite form matrix is kept: everything inside it is then skipped.
            form_matrices[index] = own.then(outer)
        else:
            yield index, obj, own, outer


def _placed_objects(
    page_raw: pdfium_c.FPDF_PAGE,
    kind: int,
    *,
    max_objects: int,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
) -> Iterator[tuple[int, pdfium_c.FPDF_PAGEOBJECT, Matrix]]:
    """Each page object of type ``kind`` (not a form) with its walk index and its matrix to page space.

    ``max_objects`` bounds the walk as :func:`_page_objects` does.
    """
    walked = _page_objects(page_raw, max_objects=max_objects) if objects is None else objects
    for index, obj, own, outer in _objects_in_forms(walked, kind):
        yield index, obj, own.then(outer)


def _display_mapping(geometry: PageGeometry) -> Callable[[Box], Box]:
    """:func:`to_display_box` for the page ``geometry`` describes."""
    rotation = _checked_rotation(geometry.rotation_deg)
    checked_page = _checked_box("page_box", geometry.page_box, allow_empty=False)
    return partial(_to_display_checked, rotation=rotation, page_box=checked_page)


def _display_coords_fn(geometry: PageGeometry) -> Callable[[float, float, float, float], Box]:
    """Direct 4-float display mapper for engine-verified finite ordered user-space coordinates."""
    rotation = _checked_rotation(geometry.rotation_deg)
    page_left, page_bottom, page_right, page_top = _checked_box("page_box", geometry.page_box, allow_empty=False)
    if rotation == 0:
        return lambda left, bottom, right, top: (
            left - page_left,
            page_top - top,
            right - page_left,
            page_top - bottom,
        )
    if rotation == 90:
        return lambda left, bottom, right, top: (
            bottom - page_bottom,
            left - page_left,
            top - page_bottom,
            right - page_left,
        )
    if rotation == 180:
        return lambda left, bottom, right, top: (
            page_right - right,
            bottom - page_bottom,
            page_right - left,
            top - page_bottom,
        )
    return lambda left, bottom, right, top: (
        page_top - top,
        page_right - right,
        page_top - bottom,
        page_right - left,
    )


def _collect_segments(
    page_raw: pdfium_c.FPDF_PAGE,
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
    *,
    allow_segment_overflow: bool = False,
) -> PageSegments:
    """The segments of every path object on the page, forms' included, in object-walk order, within the bounds."""
    to_display = _display_mapping(geometry)
    walked = _page_objects(page_raw, max_objects=MAX_PAGE_OBJECTS) if objects is None else objects
    segments: list[RawSegment] = []
    skipped = 0
    room = _SegmentRoom()
    scratch = _PathScratch()
    try:
        for index, path, own, outer in _objects_in_forms(walked, pdfium_c.FPDF_PAGEOBJ_PATH):
            matrix = own if (outer is IDENTITY and own.is_finite()) else own.then(outer)
            found = _path_object_segments(path, index, matrix, to_display, room, own=own, outer=outer, scratch=scratch)
            if found is None:
                skipped += 1
            else:
                segments.extend(found)
    except WalkBoundHit as exc:
        if not allow_segment_overflow:
            raise
        return PageSegments._trusted(
            (),
            SegmentStats(skipped_nonfinite_paths=skipped, segment_bound_hit=str(exc)),
        )
    return PageSegments._trusted(tuple(segments), SegmentStats(skipped_nonfinite_paths=skipped))


def _read_segments(
    page: pdfium.PdfPage,
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
    *,
    allow_segment_overflow: bool = False,
) -> PageSegments:
    """Read a loaded page's segments."""
    with _pdfium_errors(geometry.page_number):
        return _collect_segments(page.raw, geometry, objects=objects, allow_segment_overflow=allow_segment_overflow)


def page_segments(handle: DocumentHandle, index: int) -> PageSegments:
    """Return the axis-aligned segments of the page at 0-based ``index``.

    Every path object is read, those inside Form XObjects included (as deep
    as pdfium parses them), with its full transform to page space composed
    here. A stroked path gives each straight edge at least 12 pt long and
    axis-aligned within 0.5 pt (closing edges included; Bézier curves and
    diagonals are ignored); a filled one gives each rectangle at most 3 pt
    thick and at least 12 pt long as one ``thin_fill`` along its length, and
    each side at least 12 pt long of a thicker rectangle as a ``fill_edge``
    (see :class:`RawSegment`). Segments follow the object walk, and within one
    path its fill's before its stroke's, as PDF paints them. A path whose
    page-space geometry is not finite (matrix, point or stroke width) is
    skipped and counted in :class:`SegmentStats`; pdfium still renders the
    rest of such a page. The page handle is closed before returning.

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle, or ``index`` is not
            an int (bool rejected).
        ValueError: If ``handle`` is closed.
        IndexError: If ``index`` is outside ``0..page_count - 1``.
        PDFCorruptError: If pdfium cannot load the page or a pdfium call on
            it fails, or the page is past a walk bound: its objects
            (:data:`MAX_PAGE_OBJECTS`) or its path segments
            (:data:`MAX_PAGE_SEGMENTS`) (``page_number`` is set).
    """
    with _PDFIUM_LOCK:
        page, page_number = _load_page(handle, index)
        try:
            return _read_segments(page, _read_geometry(page, page_number))
        finally:
            page.close()


def _placed_from_entries(
    entries: list[tuple[int, pdfium_c.FPDF_PAGEOBJECT, Matrix]],
) -> Iterator[tuple[int, pdfium_c.FPDF_PAGEOBJECT, Matrix]]:
    """Compose each pre-filtered object's own matrix with its enclosing form ``outer`` matrix."""
    raw_buf = pdfium_c.FS_MATRIX()
    for index, obj, outer in entries:
        own = _read_matrix(obj, f"object {index}", raw_buf)
        yield index, obj, own.then(outer)


def _read_images_and_refusal(
    page: pdfium.PdfPage,
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
    *,
    image_entries: list[tuple[int, pdfium_c.FPDF_PAGEOBJECT, Matrix]] | None = None,
) -> tuple[PageImages, str | None]:
    """Read a loaded page's image objects plus its first render-guard refusal string (if any)."""
    with _pdfium_errors(geometry.page_number):
        placed = (
            _placed_from_entries(image_entries)
            if image_entries is not None
            else _placed_objects(page.raw, pdfium_c.FPDF_PAGEOBJ_IMAGE, max_objects=MAX_PAGE_OBJECTS, objects=objects)
        )
        to_disp = _display_mapping(geometry)
        if collect_images is not collect_images_from_img_mod:
            return collect_images(placed, page.raw, geometry.page_box, to_disp), None
        return collect_images_and_refusal(placed, page.raw, geometry.page_box, to_disp)


def _read_images(
    page: pdfium.PdfPage,
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
    *,
    image_entries: list[tuple[int, pdfium_c.FPDF_PAGEOBJECT, Matrix]] | None = None,
) -> PageImages:
    """Read a loaded page's image objects (no pixel is decoded)."""
    imgs, _refusal = _read_images_and_refusal(page, geometry, objects=objects, image_entries=image_entries)
    return imgs


def page_images(handle: DocumentHandle, index: int) -> PageImages:
    """Return the image objects of the page at 0-based ``index``, with their stats.

    Every image object is read: XObjects and inline images (``BI`` ... ``EI``),
    those inside Form XObjects included (as deep as pdfium parses them), with
    the full transform to page space composed here. No size filter applies:
    these are raw facts (A4 applies ``min_image_dimension``). No pixel is
    decoded here: each image's raw stream is copied out once to hash it
    (within a per-page stream budget), JPEG and JPEG 2000 sizes are read
    from their own headers, and pdfium is asked for bits per pixel and
    colour space only for images it may decode and reads them for without
    decoding (not JPX or JBIG2). Pixels are decoded by :class:`ImageLoader`.
    An image whose page-space geometry is not finite is skipped; images too
    big, of unknown size or past the budget are recorded with those facts
    left out; each is counted in :class:`ImageStats`. The page handle is
    closed before returning.

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle, or ``index`` is not
            an int (bool rejected).
        ValueError: If ``handle`` is closed.
        IndexError: If ``index`` is outside ``0..page_count - 1``.
        PDFCorruptError: If pdfium cannot load the page or a pdfium call on
            it fails, or the page holds more than :data:`MAX_PAGE_OBJECTS`
            objects (``page_number`` is set).
    """
    with _PDFIUM_LOCK:
        page, page_number = _load_page(handle, index)
        try:
            return _read_images(page, _read_geometry(page, page_number))
        finally:
            page.close()


@contextmanager
def loaded_page(handle: DocumentHandle, index: int) -> Iterator[tuple[pdfium.PdfPage, PageGeometry]]:
    """The page at 0-based ``index``, loaded, with its displayed geometry; the page is closed on leaving.

    For a caller that reads a page and then draws it from the same load (the
    render guard, then the render: no second load can differ from the
    first).

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle, or ``index`` is not
            an int (bool rejected).
        ValueError: If ``handle`` is closed.
        IndexError: If ``index`` is outside ``0..page_count - 1``.
        PDFCorruptError: If pdfium cannot load the page, or its CropBox and
            MediaBox leave no visible area (``page_number`` is set).
    """
    with _PDFIUM_LOCK:
        page, page_number = _load_page(handle, index)
        try:
            yield page, _read_geometry(page, page_number)
        finally:
            page.close()


def image_render_check(
    page: pdfium.PdfPage,
    geometry: PageGeometry,
    *,
    max_objects: int,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
) -> tuple[str | None, bool]:
    """Return ``(refusal, needs_sandbox)`` for ``page`` in one pass over its image objects.

    ``refusal`` is non-None when rendering must be refused altogether; ``needs_sandbox``
    is True when rendering must be escalated to a memory-capped worker (an ``overlong``
    image stream or a non-in-process codec such as ``JBIG2Decode``).
    """
    if not isinstance(page, pdfium.PdfPage):
        raise TypeError(f"page must be a pypdfium2 PdfPage, got {type(page).__name__}")
    if not isinstance(geometry, PageGeometry):
        raise TypeError(f"geometry must be a PageGeometry, got {type(geometry).__name__}")
    int_at_least("max_objects", max_objects, 1)
    needs_sandbox = False
    with _PDFIUM_LOCK:
        placed = _placed_objects(page.raw, pdfium_c.FPDF_PAGEOBJ_IMAGE, max_objects=max_objects, objects=objects)
        try:
            for outcome in image_outcomes(placed, page.raw, geometry.page_box, _display_mapping(geometry)):
                if outcome.render_refusal is not None:
                    return outcome.render_refusal, False
                if outcome.needs_sandbox:
                    needs_sandbox = True
        except WalkBoundHit as exc:
            return str(exc), False
        except PdfiumFailure as exc:
            return f"pdfium cannot {exc}", False
        return None, needs_sandbox


def image_refusal(
    page: pdfium.PdfPage,
    geometry: PageGeometry,
    *,
    max_objects: int,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
) -> str | None:
    """Why the loaded ``page`` must not be rendered, naming the object; None when it may be (#369 A5a).

    The render guard. It walks the page's objects as :func:`page_images`
    does, forms included, bounded by ``max_objects`` and the form depth bound
    (see :func:`_page_objects`), and reads each image object's decode facts
    as :func:`page_images` records them, without decoding a pixel. The first
    of these, in walk order, is the refusal:

    - the walk reaches either bound;
    - an image A2 refuses to decode (see :class:`ImageStats`: over the pixel,
      component or JPEG 2000 tile bound; of a size that cannot be
      read without decoding; its raw stream over the asset limit, or past
      the page's stream budget), but not one A2 refuses only in the calling
      process (its stream decodes past its declared size, or cannot be
      checked): the worker's memory cap bounds its decode;
    - an image whose matrix to page space is not finite (its size is never
      read, so it cannot pass the bounds);
    - a pdfium call fails while walking or sizing.

    A JBIG2 image passes at its declared size (A2's, within the pixel bound):
    pdfium decodes it only in a page render, in the render worker, whose
    memory cap bounds its decode (#407). Images the object walk cannot see (soft
    masks, patterns, Type3 glyph procedures, annotation appearance streams)
    are not checked: the capped render worker is their bound.

    Raises:
        TypeError: If ``page`` is not a PdfPage, ``geometry`` not a
            PageGeometry, or ``max_objects`` not an int (bool rejected).
        ValueError: If ``max_objects`` is under 1.
    """
    refusal, _needs_sandbox = image_render_check(page, geometry, max_objects=max_objects, objects=objects)
    return refusal


_SINGLE_GLYPH_MAX_PT = 16.0
_MAX_GLYPH_PATH_PT = 36.0
_MIN_COMPOUND_MINOR_PT = 2.5
_MAX_COMPOUND_MAJOR_PT = 600.0
_MIN_COMPOUND_SEGMENTS = 24
_MIN_COMPOUND_DENSITY = 0.30
_MIN_VISIBLE_ALPHA = 13
_WHITE_DIST_SQ = 16


def _is_glyph_or_word_scale(bw: float, bh: float, segs: int, stroked: bool) -> bool:
    """True for stroked single glyphs (<= 36 pt), small filled glyphs (<= 16 pt), or >= 24-seg word paths."""
    if (bw <= 0.0 and bh <= 0.0) or segs <= 0:
        return False
    minor, major = (bw, bh) if bw <= bh else (bh, bw)
    if not stroked and segs <= 6 and minor > 4.0:
        return False
    single_cap = _MAX_GLYPH_PATH_PT if stroked else _SINGLE_GLYPH_MAX_PT
    if bw <= single_cap and bh <= single_cap:
        return True
    if minor < _MIN_COMPOUND_MINOR_PT or minor > _MAX_GLYPH_PATH_PT or major > _MAX_COMPOUND_MAJOR_PT:
        return False
    return segs >= max(_MIN_COMPOUND_SEGMENTS, math.ceil(_MIN_COMPOUND_DENSITY * major))


def _visible_rgba(r: int, g: int, b: int, a: int) -> bool:
    """True when RGBA paint is non-transparent and visibly non-white."""
    return a >= _MIN_VISIBLE_ALPHA and ((255 - r) ** 2 + (255 - g) ** 2 + (255 - b) ** 2) >= _WHITE_DIST_SQ


def _within_glyph_envelope(bw: float, bh: float) -> bool:
    """Fast reject before FFI colour/segment checks when ``(bw, bh)`` exceeds glyph or word bounds."""
    if bw <= 0.0 and bh <= 0.0:
        return False
    minor, major = (bw, bh) if bw <= bh else (bh, bw)
    return major <= _MAX_COMPOUND_MAJOR_PT and minor <= _MAX_GLYPH_PATH_PT


def _is_glyph_from_paint(
    box: Box,
    segs: int,
    *,
    stroked: bool,
    filled: bool,
    stroke_rgba: tuple[int, int, int, int],
    fill_rgba: tuple[int, int, int, int],
) -> bool:
    """Glyph/word-scale check reusing already-read draw mode, segment count, and RGBA tuples."""
    bw, bh = box[2] - box[0], box[3] - box[1]
    if not _within_glyph_envelope(bw, bh):
        return False
    stroke_visible = stroked and _visible_rgba(*stroke_rgba)
    fill_visible = not stroke_visible and filled and _visible_rgba(*fill_rgba)
    if not (stroke_visible or fill_visible):
        return False
    return _is_glyph_or_word_scale(bw, bh, segs, stroked=stroke_visible)


def _is_visible_glyph_from_mode(
    obj: pdfium_c.FPDF_PAGEOBJECT,
    box: Box,
    segs: int,
    *,
    stroked: bool,
    filled: bool,
    rgba_buf: tuple[ctypes.c_uint, ctypes.c_uint, ctypes.c_uint, ctypes.c_uint],
) -> bool:
    """Glyph/word-scale check reusing already-read ``stroked``, ``filled``, and ``segs``."""
    bw, bh = box[2] - box[0], box[3] - box[1]
    if not _within_glyph_envelope(bw, bh):
        return False
    r, g, b, a = rgba_buf
    stroke_visible = bool(
        stroked
        and pdfium_c.FPDFPageObj_GetStrokeColor(obj, r, g, b, a)
        and _visible_rgba(r.value, g.value, b.value, a.value)
    )
    fill_visible = not stroke_visible and bool(
        filled
        and pdfium_c.FPDFPageObj_GetFillColor(obj, r, g, b, a)
        and _visible_rgba(r.value, g.value, b.value, a.value)
    )
    if not (stroke_visible or fill_visible):
        return False
    return _is_glyph_or_word_scale(bw, bh, segs, stroked=stroke_visible)


def _is_visible_glyph_path(obj: pdfium_c.FPDF_PAGEOBJECT, box: Box, scratch: _PathScratch | None = None) -> bool:
    """True when ``obj`` is a glyph/word-scale path painting visible non-white ink (SHX/outlined CAD glyphs)."""
    bw, bh = box[2] - box[0], box[3] - box[1]
    if not _within_glyph_envelope(bw, bh):
        return False
    fill_mode, stroke = (ctypes.c_int(), ctypes.c_int()) if scratch is None else (scratch.fill_mode, scratch.stroke)
    if not pdfium_c.FPDFPath_GetDrawMode(obj, fill_mode, stroke):
        return False
    rgba = (ctypes.c_uint(), ctypes.c_uint(), ctypes.c_uint(), ctypes.c_uint()) if scratch is None else scratch.rgba
    r, g, b, a = rgba
    stroke_visible = bool(
        stroke.value
        and pdfium_c.FPDFPageObj_GetStrokeColor(obj, r, g, b, a)
        and _visible_rgba(r.value, g.value, b.value, a.value)
    )
    fill_visible = not stroke_visible and bool(
        fill_mode.value != pdfium_c.FPDF_FILLMODE_NONE
        and pdfium_c.FPDFPageObj_GetFillColor(obj, r, g, b, a)
        and _visible_rgba(r.value, g.value, b.value, a.value)
    )
    if not (stroke_visible or fill_visible):
        return False
    segs = int(pdfium_c.FPDFPath_CountSegments(obj))
    return _is_glyph_or_word_scale(bw, bh, segs, stroked=stroke_visible)


@dataclass(frozen=True, slots=True, kw_only=True)
class ObjectBoxes:
    """The displayed box of each of the page's non-text objects: what may paint under its text (#400).

    Attributes:
        boxes: One displayed, top-left box per path, image, shading and
            unknown-type object, in object-walk order, those inside forms
            included: pdfium's bounds through every enclosing form's matrix.
            A form object has none: it paints nothing of its own, and its
            bounds (the union of its contents, text included) would put
            paint under text the form draws.
        unboxed: How many such objects have no box the walk can give
            (pdfium cannot read their bounds, or the box is not finite). The
            background check counts each as under every piece of text.
        glyph_stroke_boxes: Subset of ``boxes`` from glyph-scale paths that
            paint visible non-white ink (for AutoCAD SHX ``3 Tr`` detection).
    """

    boxes: tuple[Box, ...]
    unboxed: int
    glyph_stroke_boxes: tuple[Box, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.boxes, tuple):
            raise TypeError(f"boxes must be a tuple, got {type(self.boxes).__name__}")
        checked = tuple(ordered_box(f"boxes[{index}]", box) for index, box in enumerate(self.boxes))
        object.__setattr__(self, "boxes", checked)
        int_at_least("unboxed", self.unboxed, 0)
        if not isinstance(self.glyph_stroke_boxes, tuple):
            raise TypeError(f"glyph_stroke_boxes must be a tuple, got {type(self.glyph_stroke_boxes).__name__}")
        checked_glyphs = tuple(
            ordered_box(f"glyph_stroke_boxes[{index}]", box) for index, box in enumerate(self.glyph_stroke_boxes)
        )
        object.__setattr__(self, "glyph_stroke_boxes", checked_glyphs)

    @classmethod
    def _trusted(
        cls,
        boxes: tuple[Box, ...],
        unboxed: int,
        glyph_stroke_boxes: tuple[Box, ...] = (),
    ) -> "ObjectBoxes":
        """Construct from engine-validated ordered finite float boxes without O(N) re-validation."""
        if not isinstance(boxes, tuple) or not isinstance(glyph_stroke_boxes, tuple):
            raise TypeError("boxes and glyph_stroke_boxes must be tuples")
        if isinstance(unboxed, bool) or not isinstance(unboxed, int) or unboxed < 0:
            raise ValueError(f"unboxed must be an int >= 0, got {unboxed!r}")
        self = object.__new__(cls)
        object.__setattr__(self, "boxes", boxes)
        object.__setattr__(self, "unboxed", unboxed)
        object.__setattr__(self, "glyph_stroke_boxes", glyph_stroke_boxes)
        return self


def _box_from_raw_coords(
    l_v: float,
    b_v: float,
    r_v: float,
    t_v: float,
    outer: Matrix,
    to_coords: Callable[[float, float, float, float], Box],
) -> Box | None:
    """Map pre-read ``(l_v, b_v, r_v, t_v)`` through ``outer`` and 4-float ``to_coords``."""
    isfinite = math.isfinite
    if outer is IDENTITY or outer == IDENTITY:
        if not (isfinite(l_v) and isfinite(b_v) and isfinite(r_v) and isfinite(t_v)):
            return None
        x0, x1 = (l_v + 0.0, r_v + 0.0) if l_v <= r_v else (r_v + 0.0, l_v + 0.0)
        y0, y1 = (b_v + 0.0, t_v + 0.0) if b_v <= t_v else (t_v + 0.0, b_v + 0.0)
        return to_coords(x0, y0, x1, y1)
    oa, ob, oc, od, oe, of_ = outer
    x0, x1 = oa * l_v + oc * b_v + oe, oa * r_v + oc * b_v + oe
    x2, x3 = oa * l_v + oc * t_v + oe, oa * r_v + oc * t_v + oe
    y0, y1 = ob * l_v + od * b_v + of_, ob * r_v + od * b_v + of_
    y2, y3 = ob * l_v + od * t_v + of_, ob * r_v + od * t_v + of_
    if not (
        isfinite(x0)
        and isfinite(x1)
        and isfinite(x2)
        and isfinite(x3)
        and isfinite(y0)
        and isfinite(y1)
        and isfinite(y2)
        and isfinite(y3)
    ):
        return None
    return to_coords(min(x0, x1, x2, x3), min(y0, y1, y2, y3), max(x0, x1, x2, x3), max(y0, y1, y2, y3))


def _box_from_raw_bounds(
    l_v: float, b_v: float, r_v: float, t_v: float, outer: Matrix, to_display: Callable[[Box], Box]
) -> Box | None:
    """Map pre-read ``(l_v, b_v, r_v, t_v)`` through ``outer`` and ``to_display``."""
    return _box_from_raw_coords(l_v, b_v, r_v, t_v, outer, lambda x0, y0, x1, y1: to_display((x0, y0, x1, y1)))


def _collect_object_boxes(
    page_raw: pdfium_c.FPDF_PAGE,
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
) -> ObjectBoxes:
    """The displayed box of every non-text, non-form object on the page, forms' contents included, in walk order."""
    to_display = _display_mapping(geometry)
    walked = _page_objects(page_raw, max_objects=MAX_PAGE_OBJECTS) if objects is None else objects
    form_matrices: dict[int, Matrix] = {}
    boxes: list[Box] = []
    glyph_boxes: list[Box] = []
    unboxed = 0
    scratch = _PathScratch()
    for index, (obj, form) in enumerate(walked):  # bounded: the walk's objects
        kind = pdfium_c.FPDFPageObj_GetType(obj)
        outer = form_matrices[form] if form >= 0 else IDENTITY
        if kind == pdfium_c.FPDF_PAGEOBJ_FORM:
            form_matrices[index] = _read_matrix(obj, f"object {index}", scratch.fs_matrix).then(outer)
            continue
        if kind == pdfium_c.FPDF_PAGEOBJ_TEXT:
            continue
        box = _object_box(obj, outer, to_display, scratch.bounds)
        if box is None:
            unboxed += 1
        else:
            boxes.append(box)
            if kind == pdfium_c.FPDF_PAGEOBJ_PATH and _is_visible_glyph_path(obj, box, scratch):
                glyph_boxes.append(box)
    return ObjectBoxes._trusted(tuple(boxes), unboxed, tuple(glyph_boxes))


def _object_box(
    obj: pdfium_c.FPDF_PAGEOBJECT,
    outer: Matrix,
    to_display: Callable[[Box], Box],
    bounds: tuple[ctypes.c_float, ctypes.c_float, ctypes.c_float, ctypes.c_float] | None = None,
) -> Box | None:
    """The object's displayed box: its bounds (in its form's space) through ``outer`` to page space; None if none."""
    left, bottom, right, top = (
        (ctypes.c_float(), ctypes.c_float(), ctypes.c_float(), ctypes.c_float()) if bounds is None else bounds
    )
    if not pdfium_c.FPDFPageObj_GetBounds(obj, left, bottom, right, top):
        return None
    return _box_from_raw_bounds(left.value, bottom.value, right.value, top.value, outer, to_display)


def _read_object_boxes(
    page: pdfium.PdfPage,
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None,
) -> ObjectBoxes:
    """Read a loaded page's object boxes."""
    with _pdfium_errors(geometry.page_number):
        return _collect_object_boxes(page.raw, geometry, objects=objects)


def page_object_boxes(handle: DocumentHandle, index: int) -> ObjectBoxes:
    """Return the displayed box of every non-text object of the page at 0-based ``index`` (see the module notes).

    Every object of the walk is read, forms' contents included (as deep as
    pdfium parses them). The page handle is closed before returning.

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle, or ``index`` is not
            an int (bool rejected).
        ValueError: If ``handle`` is closed.
        IndexError: If ``index`` is outside ``0..page_count - 1``.
        PDFCorruptError: If pdfium cannot load the page or read a form's
            matrix, or the page holds more than :data:`MAX_PAGE_OBJECTS`
            objects (``page_number`` is set).
    """
    with _PDFIUM_LOCK:
        page, page_number = _load_page(handle, index)
        try:
            return _read_object_boxes(page, _read_geometry(page, page_number))
        finally:
            page.close()


@dataclass(frozen=True, slots=True, kw_only=True)
class RawPage:
    """One page's raw facts, read by :func:`extract_page` from one load of the page.

    Picklable, so it crosses the process pool: its images carry no pixels
    (an :class:`ImageLoader` reads them on demand).

    Attributes:
        geometry: The displayed size, rotation and crop offset, as
            :func:`page_geometry` returns them.
        text: The spans and textpage counts, as :func:`page_text` returns them.
        segments: The axis-aligned segments, as :func:`page_segments` returns
            them.
        images: The image objects and their stats, as :func:`page_images`
            returns them.
        object_boxes: The non-text objects' boxes, as
            :func:`page_object_boxes` returns them.
    """

    geometry: PageGeometry
    text: PageText
    segments: PageSegments
    images: PageImages
    object_boxes: ObjectBoxes
    occluders: tuple[Occluder, ...] = ()
    image_occluders: tuple[Occluder, ...] = ()

    def __post_init__(self) -> None:
        checks = (
            ("geometry", self.geometry, PageGeometry),
            ("text", self.text, PageText),
            ("segments", self.segments, PageSegments),
            ("images", self.images, PageImages),
            ("object_boxes", self.object_boxes, ObjectBoxes),
        )
        for name, value, expected in checks:
            if not isinstance(value, expected):
                raise TypeError(f"{name} must be a {expected.__name__}, got {type(value).__name__}")
        typed_tuple("occluders", self.occluders, Occluder)
        typed_tuple("image_occluders", self.image_occluders, Occluder)

    @property
    def page_number(self) -> int:
        """The 1-based page number, read from ``geometry``."""
        return self.geometry.page_number


PageStage = Literal["page", "text", "objects"]
_STAGES: tuple[PageStage, ...] = ("page", "text", "objects")


@dataclass(frozen=True, slots=True, kw_only=True)
class PageFailure:
    """A page :func:`extract_page` could not read, and the stage that failed.

    A raw fact, not an error: the caller decides what it means (A3/A5:
    ``strict`` raises ``PDFCorruptError(message, page_number=page_number)``;
    otherwise the page falls back to vision or becomes an error page).
    Picklable, so it crosses the process pool.

    Attributes:
        page_number: 1-based page number.
        stage: ``"page"`` (loading the page or reading its geometry),
            ``"text"`` (its textpage) or ``"objects"`` (its segments, then its
            images).
        message: The message of the PDFCorruptError that the stage's own
            function (:func:`page_geometry`, :func:`page_text`,
            :func:`page_segments` or :func:`page_images`) raises for the page.
    """

    page_number: int
    stage: PageStage
    message: str

    def __post_init__(self) -> None:
        int_at_least("page_number", self.page_number, 1)
        choice_str("stage", self.stage, _STAGES)
        non_blank_str("message", self.message)


def extract_page(handle: DocumentHandle, index: int, *, allow_segment_overflow: bool = False) -> RawPage | PageFailure:
    """Return every raw fact of the page at 0-based ``index``, read from one load of it.

    The page is loaded once and read in stages: geometry, text, then
    segments, images and object boxes; the page and its textpage are closed
    before returning. A good page equals the :class:`RawPage` of
    :func:`page_geometry`, :func:`page_text`, :func:`page_segments`,
    :func:`page_images` and :func:`page_object_boxes` (each of which loads
    the page again). A page pdfium
    cannot read, or one past a walk bound (more than :data:`MAX_PAGE_OBJECTS`
    objects, :data:`MAX_PAGE_SEGMENTS` path segments or
    ``_pdfium_text.MAX_PAGE_CHARS`` textpage chars), is no error here: the
    PDFCorruptError a stage raises becomes a :class:`PageFailure` of that
    stage with the same message, so one bad page never fails a batch, and
    no page is ever read in part. Any other error (a PDFCorruptError naming no
    page included) propagates unchanged: it is a bug, not a page fault.

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle, or ``index`` is not
            an int (bool rejected).
        ValueError: If ``handle`` is closed.
        IndexError: If ``index`` is outside ``0..page_count - 1``.
    """
    strict_bool("allow_segment_overflow", allow_segment_overflow)
    with _PDFIUM_LOCK:
        try:
            page, page_number = _load_page(handle, index)
        except PDFCorruptError as exc:
            if exc.page_number is None:
                raise
            return PageFailure(page_number=exc.page_number, stage="page", message=str(exc))
        try:
            return _read_stages(page, page_number, allow_segment_overflow=allow_segment_overflow)
        finally:
            page.close()


_MAX_CLIP_PATHS = 16
_MAX_CLIP_SEGMENTS = 256
_MAX_OCCLUDERS = 8_000
_MAX_OCCLUDER_SEGMENTS = 1024
_BEZIER_STEPS = 8
_RECT_AXIS_TOL = 1e-2
_EMPTY_CLIP_BOX: Box = (0.0, 0.0, 0.0, 0.0)


def _display_point_fn(geometry: PageGeometry) -> Callable[[float, float], tuple[float, float]]:
    """Map a single finite user-space ``(x, y)`` point to display coordinates."""
    rotation = _checked_rotation(geometry.rotation_deg)
    pl, pb, pr, pt = _checked_box("page_box", geometry.page_box, allow_empty=False)
    if rotation == 0:
        return lambda x, y: (x - pl, pt - y)
    if rotation == 90:
        return lambda x, y: (y - pb, x - pl)
    if rotation == 180:
        return lambda x, y: (pr - x, y - pb)
    return lambda x, y: (pt - y, pr - x)


def _flatten_cubic(
    p0: tuple[float, float],
    p1: tuple[float, float],
    p2: tuple[float, float],
    p3: tuple[float, float],
    out: list[tuple[float, float]],
) -> None:
    """Append ``_BEZIER_STEPS`` display-space vertices approximating cubic Bézier ``(p0, p1, p2, p3)``."""
    x0, y0 = p0
    x1, y1 = p1
    x2, y2 = p2
    x3, y3 = p3
    inv = 1.0 / _BEZIER_STEPS
    for step in range(1, _BEZIER_STEPS + 1):
        t = step * inv
        u = 1.0 - t
        u2 = u * u
        t2 = t * t
        c0 = u2 * u
        c1 = 3.0 * u2 * t
        c2 = 3.0 * u * t2
        c3 = t2 * t
        out.append((c0 * x0 + c1 * x1 + c2 * x2 + c3 * x3, c0 * y0 + c1 * y1 + c2 * y2 + c3 * y3))


def _dedup_closing_ring(poly: list[tuple[float, float]]) -> tuple[tuple[float, float], ...]:
    """Remove consecutive duplicate vertices and a redundant closing repeat of the first vertex."""
    out: list[tuple[float, float]] = [poly[0]]
    for pt in poly[1:]:
        if pt != out[-1]:
            out.append(pt)
    if len(out) > 1 and out[-1] == out[0]:
        out.pop()
    return tuple(out)


def _build_display_subpaths(
    mapped: list[tuple[str, float, float]],
) -> tuple[tuple[tuple[float, float], ...], ...]:
    """Split mapped display-space ``(kind, x, y)`` commands into flattened polygon subpaths."""
    subpaths: list[list[tuple[float, float]]] = []
    idx = 0
    total = len(mapped)
    while idx < total:
        kind, x, y = mapped[idx]
        if kind == "move" or not subpaths:
            subpaths.append([(x, y)])
            idx += 1
            continue
        if kind == "line":
            subpaths[-1].append((x, y))
            idx += 1
            continue
        if idx + 2 < total and mapped[idx + 1][0] == "curve" and mapped[idx + 2][0] == "curve":
            p0 = subpaths[-1][-1]
            p2 = (mapped[idx + 1][1], mapped[idx + 1][2])
            p3 = (mapped[idx + 2][1], mapped[idx + 2][2])
            _flatten_cubic(p0, (x, y), p2, p3, subpaths[-1])
            idx += 3
            continue
        subpaths[-1].append((x, y))
        idx += 1
    return tuple(_dedup_closing_ring(poly) for poly in subpaths if poly)


def _path_points_to_display_polys(
    points: list[PathPoint],
    matrix: Matrix,
    to_pt: Callable[[float, float], tuple[float, float]],
) -> tuple[tuple[tuple[tuple[float, float], ...], ...], bool] | None:
    """Transform and flatten ``points`` into closed display-space subpaths plus ``has_curve``; None if non-finite."""
    if not matrix.is_finite():
        return None
    a, b, c, d, e, f = matrix
    isfinite = math.isfinite
    mapped: list[tuple[str, float, float]] = []
    has_curve = False
    for kind, px, py, _closes in points:
        ux = a * px + c * py + e
        uy = b * px + d * py + f
        if not (isfinite(ux) and isfinite(uy)):
            return None
        dx, dy = to_pt(ux, uy)
        if not (isfinite(dx) and isfinite(dy)):
            return None
        has_curve = has_curve or (kind == "curve")
        mapped.append((kind, dx, dy))
    return _build_display_subpaths(mapped), has_curve


def _is_axis_aligned_rect(poly: tuple[tuple[float, float], ...], bbox: Box) -> bool:
    """Return True if ``poly`` is a simple axis-aligned rectangle filling ``bbox``."""
    x0, y0, x1, y1 = bbox
    w, h = x1 - x0, y1 - y0
    if w == 0.0 or h == 0.0:
        return True
    if len(poly) < 4:
        return False
    ring = tuple(zip(poly, (*poly[1:], poly[0])))
    if not all(abs(bx - ax) <= _RECT_AXIS_TOL or abs(by - ay) <= _RECT_AXIS_TOL for (ax, ay), (bx, by) in ring):
        return False
    area = abs(sum(ax * by - bx * ay for (ax, ay), (bx, by) in ring)) * 0.5
    return abs(area - w * h) <= _RECT_AXIS_TOL * (w + h) + 1e-6


def _polys_bbox_and_shape(
    polys: tuple[tuple[tuple[float, float], ...], ...], has_curve: bool
) -> tuple[Box, tuple[tuple[tuple[float, float], ...], ...] | None]:
    """Compute display-space ``(bbox, polygons_or_none)``; ``polygons`` is None for a single axis-aligned rect."""
    xs = [pt[0] for poly in polys for pt in poly]
    ys = [pt[1] for poly in polys for pt in poly]
    if not xs:
        return _EMPTY_CLIP_BOX, None
    bbox = (min(xs), min(ys), max(xs), max(ys))
    if not has_curve and len(polys) == 1 and _is_axis_aligned_rect(polys[0], bbox):
        return bbox, None
    return bbox, polys


def _read_clip_path_points(
    clip: pdfium_c.FPDF_CLIPPATH,
    path_idx: int,
    seg_count: int,
    pt_xy: tuple[ctypes.c_float, ctypes.c_float],
) -> list[PathPoint] | None:
    """Read ``seg_count`` segments of clip path ``path_idx``; None if any PDFium read fails."""
    x, y = pt_xy
    get_seg = pdfium_c.FPDFClipPath_GetPathSegment
    get_type = pdfium_c.FPDFPathSegment_GetType
    get_pt = pdfium_c.FPDFPathSegment_GetPoint
    get_close = pdfium_c.FPDFPathSegment_GetClose
    kinds = _POINT_KINDS
    points: list[PathPoint] = []
    for seg_idx in range(seg_count):
        segment = get_seg(clip, path_idx, seg_idx)
        kind = kinds.get(get_type(segment)) if segment else None
        if kind is None or not get_pt(segment, x, y):
            return None
        points.append(PathPoint(kind, x.value, y.value, bool(get_close(segment))))
    return points


def _clip_path_to_poly(
    clip: pdfium_c.FPDF_CLIPPATH,
    path_idx: int,
    outer: Matrix,
    to_pt: Callable[[float, float], tuple[float, float]],
    pt_xy: tuple[ctypes.c_float, ctypes.c_float],
) -> ClipPathPoly | None:
    """Convert clip path ``path_idx`` into a display-space :class:`ClipPathPoly`; None to skip fail-open."""
    seg_count = pdfium_c.FPDFClipPath_CountPathSegments(clip, path_idx)
    if seg_count < 0 or seg_count > _MAX_CLIP_SEGMENTS:
        return None
    if seg_count == 0:
        return ClipPathPoly(bbox=_EMPTY_CLIP_BOX, polygons=None, even_odd=False)
    points = _read_clip_path_points(clip, path_idx, seg_count, pt_xy)
    if points is None:
        return None
    converted = _path_points_to_display_polys(points, outer, to_pt)
    if converted is None:
        return None
    polys, has_curve = converted
    bbox, shape_polys = _polys_bbox_and_shape(polys, has_curve)
    return ClipPathPoly(bbox=bbox, polygons=shape_polys, even_odd=False)


def _object_clip(
    obj: pdfium_c.FPDF_PAGEOBJECT,
    outer: Matrix,
    to_pt: Callable[[float, float], tuple[float, float]],
    pt_xy: tuple[ctypes.c_float, ctypes.c_float],
) -> tuple[ClipRegion | None, bool]:
    """Read ``obj``'s clip as ``(ClipRegion | None, is_text_only_clip)``.

    ``count_paths < 0`` or NULL clip means no clip. ``count_paths == 0``
    means a ``7 Tr`` text-only clip (not empty for text; suppresses opaque
    occluder emission).
    """
    clip = pdfium_c.FPDFPageObj_GetClipPath(obj)
    if not clip:
        return None, False
    count_paths = pdfium_c.FPDFClipPath_CountPaths(clip)
    if count_paths < 0:
        return None, False
    if count_paths == 0:
        return None, True
    region: ClipRegion | None = None
    for path_idx in range(min(count_paths, _MAX_CLIP_PATHS)):
        entry = _clip_path_to_poly(clip, path_idx, outer, to_pt, pt_xy)
        if entry is None:
            continue
        region = intersect_clips(region, ClipRegion(bbox=entry.bbox, paths=(entry,)))
    return region, False


def _text_clips(
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]],
    kinds: list[int],
    geometry: PageGeometry,
) -> dict[int, ClipRegion]:
    """Collect display-space :class:`ClipRegion`s keyed by text object address."""
    to_pt = _display_point_fn(geometry)
    pt_xy = (ctypes.c_float(), ctypes.c_float())
    fs_matrix = pdfium_c.FS_MATRIX()
    form_matrices: dict[int, Matrix] = {}
    form_clips: dict[int, ClipRegion | None] = {}
    text_clips: dict[int, ClipRegion] = {}
    form_kind = pdfium_c.FPDF_PAGEOBJ_FORM
    text_kind = pdfium_c.FPDF_PAGEOBJ_TEXT
    for index, ((obj, form), kind) in enumerate(zip(objects, kinds, strict=True)):
        if kind == form_kind:
            outer = form_matrices[form] if form >= 0 else IDENTITY
            parent_clip = form_clips[form] if form >= 0 else None
            form_matrices[index] = _read_matrix(obj, f"object {index}", fs_matrix).then(outer)
            own_clip, _text_only = _object_clip(obj, outer, to_pt, pt_xy)
            form_clips[index] = intersect_clips(parent_clip, own_clip)
            continue
        if kind != text_kind:
            continue
        outer = form_matrices[form] if form >= 0 else IDENTITY
        parent_clip = form_clips[form] if form >= 0 else None
        own_clip, _text_only = _object_clip(obj, outer, to_pt, pt_xy)
        eff = intersect_clips(parent_clip, own_clip)
        if eff is not None:
            text_clips[object_address(obj)] = eff
    return text_clips


class _FormContext(NamedTuple):
    """Inherited transform, clip, transparency, and text-clip flags from enclosing Form XObjects."""

    matrix: Matrix
    clip: ClipRegion | None
    transparent: bool
    text_clipped: bool


_ROOT_FORM = _FormContext(IDENTITY, None, False, False)


class _FusedWalkState:
    """Mutable accumulator for single-pass segments + object_boxes + occluders + image placement walk."""

    __slots__ = (
        "allow_overflow",
        "boxes",
        "glyph_boxes",
        "image_entries",
        "image_occluders",
        "occluders",
        "room",
        "scratch",
        "seg_overflow",
        "segments",
        "skipped",
        "to_coords",
        "to_display",
        "to_pt",
        "unboxed",
    )

    def __init__(
        self,
        to_display: Callable[[Box], Box],
        to_coords: Callable[[float, float, float, float], Box],
        to_pt: Callable[[float, float], tuple[float, float]],
        *,
        allow_overflow: bool,
    ) -> None:
        self.to_display = to_display
        self.to_coords = to_coords
        self.to_pt = to_pt
        self.allow_overflow = allow_overflow
        self.scratch = _PathScratch()
        self.room = _SegmentRoom()
        self.segments: list[RawSegment] = []
        self.skipped = 0
        self.seg_overflow: str | None = None
        self.boxes: list[Box] = []
        self.glyph_boxes: list[Box] = []
        self.occluders: list[Occluder] = []
        self.image_occluders: list[Occluder] = []
        self.unboxed = 0
        self.image_entries: list[tuple[int, pdfium_c.FPDF_PAGEOBJECT, Matrix]] = []


def _append_path_occluder(
    state: _FusedWalkState,
    obj: pdfium_c.FPDF_PAGEOBJECT,
    index: int,
    fill_mode: int,
    fill_rgba: tuple[int, int, int, int],
    points: list[PathPoint],
    matrix: Matrix,
    ctx: _FormContext,
) -> None:
    """Append a display-space :class:`Occluder` for an opaque filled path when valid and non-empty."""
    if fill_rgba[3] != 255 or ctx.transparent or ctx.text_clipped or len(state.occluders) >= _MAX_OCCLUDERS:
        return
    if pdfium_c.FPDFPageObj_HasTransparency(obj):
        return
    obj_clip, text_clipped = _object_clip(obj, ctx.matrix, state.to_pt, state.scratch.pt_xy)
    if text_clipped:
        return
    converted = _path_points_to_display_polys(points, matrix, state.to_pt)
    if converted is None:
        return
    polys, has_curve = converted
    bbox, shape_polys = _polys_bbox_and_shape(polys, has_curve)
    if bbox[0] >= bbox[2] or bbox[1] >= bbox[3]:
        return
    eff_clip = intersect_clips(ctx.clip, obj_clip)
    if eff_clip is not None and (eff_clip.bbox[0] >= eff_clip.bbox[2] or eff_clip.bbox[1] >= eff_clip.bbox[3]):
        return
    even_odd = fill_mode == pdfium_c.FPDF_FILLMODE_ALTERNATE
    state.occluders.append(
        Occluder(object_index=index, bbox=bbox, polygons=shape_polys, even_odd=even_odd, clip=eff_clip)
    )


def _maybe_culled_path_occluder(
    state: _FusedWalkState,
    obj: pdfium_c.FPDF_PAGEOBJECT,
    index: int,
    label: str,
    fill_mode: int,
    count: int,
    matrix: Matrix,
    ctx: _FormContext,
) -> None:
    """Collect an opaque filled path occluder even when the path was < 11.9 pt and culled from segments."""
    if fill_mode == pdfium_c.FPDF_FILLMODE_NONE or count > _MAX_OCCLUDER_SEGMENTS:
        return
    if ctx.transparent or ctx.text_clipped or len(state.occluders) >= _MAX_OCCLUDERS:
        return
    if pdfium_c.FPDFPageObj_HasTransparency(obj):
        return
    fill_rgba = read_rgba(pdfium_c.FPDFPageObj_GetFillColor, obj, f"fill colour of {label}", state.scratch.rgba)
    if fill_rgba[3] != 255:
        return
    points = _read_counted_points(obj, count, label, state.scratch.pt_xy)
    _append_path_occluder(state, obj, index, fill_mode, fill_rgba, points, matrix, ctx)


def _append_image_occluder(
    state: _FusedWalkState,
    obj: pdfium_c.FPDF_PAGEOBJECT,
    index: int,
    box: Box,
    ctx: _FormContext,
) -> None:
    """Append a candidate image :class:`Occluder` (``/SMask`` disambiguated later via guarded render diff)."""
    if ctx.transparent or ctx.text_clipped or len(state.image_occluders) >= _MAX_OCCLUDERS:
        return
    if box[0] >= box[2] or box[1] >= box[3] or pdfium_c.FPDFPageObj_HasTransparency(obj):
        return
    obj_clip, text_clipped = _object_clip(obj, ctx.matrix, state.to_pt, state.scratch.pt_xy)
    if text_clipped:
        return
    eff_clip = intersect_clips(ctx.clip, obj_clip)
    if eff_clip is not None and (eff_clip.bbox[0] >= eff_clip.bbox[2] or eff_clip.bbox[1] >= eff_clip.bbox[3]):
        return
    state.image_occluders.append(Occluder(object_index=index, bbox=box, polygons=None, even_odd=False, clip=eff_clip))


def _enter_form_context(
    obj: pdfium_c.FPDF_PAGEOBJECT, index: int, parent: _FormContext, state: _FusedWalkState
) -> _FormContext:
    """Compose a Form XObject's transform, clip, transparency, and text-clip state onto ``parent``."""
    own = _read_matrix(obj, f"object {index}", state.scratch.fs_matrix)
    own_clip, text_only = _object_clip(obj, parent.matrix, state.to_pt, state.scratch.pt_xy)
    transparent = parent.transparent or bool(pdfium_c.FPDFPageObj_HasTransparency(obj))
    return _FormContext(
        matrix=own.then(parent.matrix),
        clip=intersect_clips(parent.clip, own_clip),
        transparent=transparent,
        text_clipped=parent.text_clipped or text_only,
    )


def _step_overflow_path_box(state: _FusedWalkState, obj: pdfium_c.FPDF_PAGEOBJECT, outer: Matrix) -> None:
    """Collect object and glyph boxes after ``MAX_PAGE_SEGMENTS`` overflow stopped segment collection."""
    box = _object_box(obj, outer, state.to_display, state.scratch.bounds)
    if box is None:
        state.unboxed += 1
    else:
        state.boxes.append(box)
        if _is_visible_glyph_path(obj, box, state.scratch):
            state.glyph_boxes.append(box)


def _read_path_header(
    state: _FusedWalkState, obj: pdfium_c.FPDF_PAGEOBJECT, label: str
) -> tuple[Matrix, int, bool, float, int]:
    """Read a path's matrix, draw mode, stroke width, and segment count once per path."""
    s = state.scratch
    own = _read_matrix(obj, label, s.fs_matrix)
    if not pdfium_c.FPDFPath_GetDrawMode(obj, s.fill_mode, s.stroke) or s.fill_mode.value not in _FILL_MODES:
        raise PdfiumFailure(f"read the draw mode of {label}")
    fill_mode = s.fill_mode.value
    stroked = bool(s.stroke.value)
    width_val = 0.0
    if stroked:
        if not pdfium_c.FPDFPageObj_GetStrokeWidth(obj, s.stroke_width):
            raise PdfiumFailure(f"read the stroke width of {label}")
        width_val = s.stroke_width.value
    count = pdfium_c.FPDFPath_CountSegments(obj)
    if count < 0:
        raise PdfiumFailure(f"count the path segments of {label}")
    return own, fill_mode, stroked, width_val, count


def _record_path_bounds(
    state: _FusedWalkState, obj: pdfium_c.FPDF_PAGEOBJECT, outer: Matrix
) -> tuple[bool, float, float, float, float, Box | None]:
    """Read and record a path's display box once, returning ``(has_bounds, l, b, r, t, box)``."""
    b_l, b_b, b_r, b_t = state.scratch.bounds
    has_bounds = bool(pdfium_c.FPDFPageObj_GetBounds(obj, b_l, b_b, b_r, b_t))
    l_v, b_v, r_v, t_v = b_l.value, b_b.value, b_r.value, b_t.value
    box = _box_from_raw_coords(l_v, b_v, r_v, t_v, outer, state.to_coords) if has_bounds else None
    if box is None:
        state.unboxed += 1
    else:
        state.boxes.append(box)
    return has_bounds, l_v, b_v, r_v, t_v, box


def _step_fused_path(state: _FusedWalkState, obj: pdfium_c.FPDF_PAGEOBJECT, index: int, ctx: _FormContext) -> None:
    """Inspect one path object once for ``PageSegments``, ``ObjectBoxes``, and ``Occluder``s."""
    outer = ctx.matrix
    if state.seg_overflow is not None:
        _step_overflow_path_box(state, obj, outer)
        return
    label = f"object {index}"
    own, fill_mode, stroked, width_val, count = _read_path_header(state, obj, label)
    matrix = own if (outer is IDENTITY and own.is_finite()) else own.then(outer)
    filled = fill_mode != pdfium_c.FPDF_FILLMODE_NONE
    try:
        state.room.take(count, label)
    except WalkBoundHit as exc:
        if not state.allow_overflow:
            raise
        state.seg_overflow = str(exc)
        state.segments.clear()
    has_bounds, l_v, b_v, r_v, t_v, box = _record_path_bounds(state, obj, outer)
    if state.seg_overflow is not None:
        if box is not None and _is_visible_glyph_from_mode(
            obj, box, count, stroked=stroked, filled=filled, rgba_buf=state.scratch.rgba
        ):
            state.glyph_boxes.append(box)
        return
    culled = (
        count > 0
        and (stroked or filled)
        and matrix.is_finite()
        and (matrix is own or own.is_finite())
        and math.isfinite(width_val)
        and has_bounds
        and _culled_from_bounds(l_v, b_v, r_v, t_v, own=own, outer=outer)
    )
    if culled:
        if box is not None and _is_visible_glyph_from_mode(
            obj, box, count, stroked=stroked, filled=filled, rgba_buf=state.scratch.rgba
        ):
            state.glyph_boxes.append(box)
        _maybe_culled_path_occluder(state, obj, index, label, fill_mode, count, matrix, ctx)
        return
    _emit_nonculled_path(
        state, obj, index, label, matrix, box, count, stroked=stroked, fill_mode=fill_mode, width_val=width_val, ctx=ctx
    )


def _emit_nonculled_path(
    state: _FusedWalkState,
    obj: pdfium_c.FPDF_PAGEOBJECT,
    index: int,
    label: str,
    matrix: Matrix,
    box: Box | None,
    count: int,
    *,
    stroked: bool,
    fill_mode: int,
    width_val: float,
    ctx: _FormContext,
) -> None:
    """Read RGBA and points once for glyph-box, ``path_segments``, and opaque fill ``Occluder`` checks."""
    s = state.scratch
    filled = fill_mode != pdfium_c.FPDF_FILLMODE_NONE
    stroke_rgba = read_rgba(pdfium_c.FPDFPageObj_GetStrokeColor, obj, f"stroke colour of {label}", s.rgba)
    fill_rgba = read_rgba(pdfium_c.FPDFPageObj_GetFillColor, obj, f"fill colour of {label}", s.rgba)
    if box is not None and _is_glyph_from_paint(
        box, count, stroked=stroked, filled=filled, stroke_rgba=stroke_rgba, fill_rgba=fill_rgba
    ):
        state.glyph_boxes.append(box)
    paint = PathPaint(
        stroked=stroked,
        filled=filled,
        stroke_width=width_val,
        dashed=stroked and _is_dashed(obj, label),
        stroke_rgba=stroke_rgba,
        fill_rgba=fill_rgba,
    )
    points = _read_counted_points(obj, count, label, s.pt_xy)
    if filled and count <= _MAX_OCCLUDER_SEGMENTS:
        _append_path_occluder(state, obj, index, fill_mode, fill_rgba, points, matrix, ctx)
    try:
        found = path_segments(points, matrix=matrix, paint=paint, object_index=index, to_display=state.to_display)
    except NonFiniteGeometry:
        state.skipped += 1
    else:
        state.segments.extend(found)


def _step_non_path_object(
    state: _FusedWalkState, obj: pdfium_c.FPDF_PAGEOBJECT, index: int, kind: int, ctx: _FormContext
) -> None:
    """Record image placement, object box, and candidate image occluder for a non-path, non-form object."""
    if kind == pdfium_c.FPDF_PAGEOBJ_IMAGE:
        state.image_entries.append((index, obj, ctx.matrix))
    box = _object_box(obj, ctx.matrix, state.to_display, state.scratch.bounds)
    if box is None:
        state.unboxed += 1
        return
    state.boxes.append(box)
    if kind == pdfium_c.FPDF_PAGEOBJ_IMAGE:
        _append_image_occluder(state, obj, index, box, ctx)


def _collect_segments_and_boxes(
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]],
    *,
    kinds: list[int] | None = None,
    allow_segment_overflow: bool = False,
) -> tuple[
    PageSegments,
    ObjectBoxes,
    list[tuple[int, pdfium_c.FPDF_PAGEOBJECT, Matrix]],
    tuple[Occluder, ...],
    tuple[Occluder, ...],
]:
    """Walk ``objects`` once to collect segments, boxes, images, path occluders, and candidate image occluders."""
    state = _FusedWalkState(
        _display_mapping(geometry),
        _display_coords_fn(geometry),
        _display_point_fn(geometry),
        allow_overflow=allow_segment_overflow,
    )
    form_ctx: dict[int, _FormContext] = {}
    resolved_kinds = [pdfium_c.FPDFPageObj_GetType(obj) for obj, _f in objects] if kinds is None else kinds
    for index, ((obj, form), kind) in enumerate(zip(objects, resolved_kinds, strict=True)):
        if kind == pdfium_c.FPDF_PAGEOBJ_TEXT:
            continue
        ctx = form_ctx[form] if form >= 0 else _ROOT_FORM
        if kind == pdfium_c.FPDF_PAGEOBJ_FORM:
            form_ctx[index] = _enter_form_context(obj, index, ctx, state)
        elif kind == pdfium_c.FPDF_PAGEOBJ_PATH:
            _step_fused_path(state, obj, index, ctx)
        else:
            _step_non_path_object(state, obj, index, kind, ctx)
    seg_stats = SegmentStats(skipped_nonfinite_paths=state.skipped, segment_bound_hit=state.seg_overflow)
    seg_items = () if state.seg_overflow is not None else tuple(state.segments)
    seg_result = PageSegments._trusted(seg_items, seg_stats)
    box_result = ObjectBoxes._trusted(tuple(state.boxes), state.unboxed, tuple(state.glyph_boxes))
    return seg_result, box_result, state.image_entries, tuple(state.occluders), tuple(state.image_occluders)


class _PageStageGuardInfo(NamedTuple):
    """Single-load page extraction result bundled with pre-walked render-guard metadata."""

    raw: RawPage
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]]
    image_items: list[tuple[int, pdfium_c.FPDF_PAGEOBJECT]]
    first_render_refusal: str | None
    needs_sandbox: bool = False


def _read_stages_with_guard(
    page: pdfium.PdfPage, page_number: int, *, allow_segment_overflow: bool = False
) -> _PageStageGuardInfo | PageFailure:
    """Read a loaded page stage by stage and retain ``(objects, image_items, first_render_refusal, needs_sandbox)``."""
    stage: PageStage = "page"
    try:
        geometry = _read_geometry(page, page_number)
        stage = "text"
        text, objects, kinds = _read_page_text_objects_and_types(page, geometry)
        stage = "objects"
        with _pdfium_errors(page_number):
            segments, object_boxes, image_entries, occluders, image_occluders = _collect_segments_and_boxes(
                geometry, objects, kinds=kinds, allow_segment_overflow=allow_segment_overflow
            )
        images, first_refusal = _read_images_and_refusal(page, geometry, objects=objects, image_entries=image_entries)
    except PDFCorruptError as exc:
        return PageFailure(page_number=page_number, stage=stage, message=str(exc))
    raw = RawPage(
        geometry=geometry,
        text=text,
        segments=segments,
        images=images,
        object_boxes=object_boxes,
        occluders=occluders,
        image_occluders=image_occluders,
    )
    image_items = [(idx, obj) for idx, obj, _outer in image_entries]
    needs_sandbox = images.stats.skipped_overlong_images > 0 or any(
        "JBIG2Decode" in img.filters for img in images.images
    )
    return _PageStageGuardInfo(
        raw=raw,
        objects=objects,
        image_items=image_items,
        first_render_refusal=first_refusal,
        needs_sandbox=needs_sandbox,
    )


def _read_stages(
    page: pdfium.PdfPage, page_number: int, *, allow_segment_overflow: bool = False
) -> RawPage | PageFailure:
    """Read a loaded page stage by stage; a stage's PDFCorruptError becomes its PageFailure."""
    res = _read_stages_with_guard(page, page_number, allow_segment_overflow=allow_segment_overflow)
    return res if isinstance(res, PageFailure) else res.raw


def recover_dropped_text(handle: DocumentHandle, index: int) -> RecoveredText:
    """Read back the text of the page's text objects that its textpage drops.

    Worth calling only when the page's ``TextStats.dropped_text_objects`` is
    over 0 (a page with none recovers nothing, at the cost of a load and two
    textpages; empty objects never need it). On a load of its own, the
    page's dropped text objects (forms' included, as deep as pdfium parses
    them: those that own no textpage char and are not empty) are each
    drawn at 12 pt with an unscaled matrix at a place of their own, and a
    fresh textpage reads them (see :mod:`datagrunt.pdf._pdfium_recover`).
    Each recovered span sits at its object's original displayed box, with
    its original size and its hidden reasons; overprint copies and
    whitespace-only objects are counted, not emitted, and so are objects
    whose box is still a point once laid out again (empty, as a ``Tf 0``
    space); objects with extent that pdfium still drops, or places nowhere,
    are counted as unrecovered. Nothing is saved: the edits die with that
    page load, which is closed (with both textpages) before returning.

    Raises:
        TypeError: If ``handle`` is not a DocumentHandle, or ``index`` is not
            an int (bool rejected).
        ValueError: If ``handle`` is closed.
        IndexError: If ``index`` is outside ``0..page_count - 1``.
        PDFCorruptError: If pdfium cannot load the page or a textpage, or a
            pdfium call on them fails, or the page is past a walk bound
            (objects, textpage chars) (``page_number`` is set).
    """
    with _PDFIUM_LOCK:
        page, page_number = _load_page(handle, index)
        try:
            return _recover(page, _read_geometry(page, page_number))
        finally:
            page.close()


def _recovery_walk(
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]],
) -> tuple[tuple[TextObject, ...], dict[int, pdfium_c.FPDF_PAGEOBJECT], dict[int, Matrix]]:
    """Collect text objects with enclosing form chains plus each form's handle and own matrix."""
    form_handles: dict[int, pdfium_c.FPDF_PAGEOBJECT] = {}
    form_own: dict[int, Matrix] = {}
    form_outer: dict[int, Matrix] = {}
    form_chains: dict[int, tuple[int, ...]] = {}
    texts: list[TextObject] = []
    for index, (obj, form) in enumerate(objects):
        kind = pdfium_c.FPDFPageObj_GetType(obj)
        if kind not in (pdfium_c.FPDF_PAGEOBJ_TEXT, pdfium_c.FPDF_PAGEOBJ_FORM):
            continue
        own = _read_matrix(obj, f"object {index}")
        outer = form_outer[form] if form >= 0 else IDENTITY
        chain = form_chains[form] if form >= 0 else ()
        if kind == pdfium_c.FPDF_PAGEOBJ_FORM:
            form_handles[index] = obj
            form_own[index] = own
            form_outer[index] = own.then(outer)
            form_chains[index] = (index, *chain)
        else:
            texts.append(TextObject(index, obj, own, outer, chain))
    return tuple(texts), form_handles, form_own


def _expand_box(current: Box, box: Box) -> Box:
    """Union of two finite user-space boxes."""
    return min(current[0], box[0]), min(current[1], box[1]), max(current[2], box[2]), max(current[3], box[3])


def _mapped_bounds_box(raw_box: Box, matrix: Matrix) -> Box | None:
    """Map a user-space box's 4 corners through ``matrix``; None if any coordinate is non-finite."""
    left, bottom, right, top = raw_box
    if matrix is IDENTITY or matrix == IDENTITY:
        if not all(math.isfinite(value) for value in raw_box):
            return None
        return min(left, right), min(bottom, top), max(left, right), max(bottom, top)
    corners = (
        matrix.apply(left, bottom),
        matrix.apply(right, bottom),
        matrix.apply(left, top),
        matrix.apply(right, top),
    )
    xs = [point[0] for point in corners]
    ys = [point[1] for point in corners]
    if not all(math.isfinite(value) for value in (*xs, *ys)):
        return None
    return min(xs), min(ys), max(xs), max(ys)


def _include_mapped_box(occupied: Box, raw_box: Box, matrix: Matrix) -> Box:
    """Expand ``occupied`` by ``raw_box`` mapped through ``matrix`` when finite."""
    mapped = _mapped_bounds_box(raw_box, matrix)
    return _expand_box(occupied, mapped) if mapped is not None else occupied


def _seed_occupied_box(page: pdfium.PdfPage, geometry: PageGeometry) -> Box:
    """Union of the page's visible box and explicit MediaBox when present and finite."""
    occupied = geometry.page_box
    try:
        media = page.get_mediabox()
    except pdfium.PdfiumError:
        return occupied
    return _include_mapped_box(occupied, media, IDENTITY)


def _page_occupied_box(
    page: pdfium.PdfPage,
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]],
    form_own: dict[int, Matrix],
    moved_indices: frozenset[int],
    reset_forms: frozenset[int],
) -> Box:
    """Union user-space box of MediaBox and every stationary page object before and after form resets."""
    occupied = _seed_occupied_box(page, geometry)
    orig_outer: dict[int, Matrix] = {}
    after_outer: dict[int, Matrix] = {}
    bounds = (ctypes.c_float(), ctypes.c_float(), ctypes.c_float(), ctypes.c_float())
    for index, (obj, form) in enumerate(objects):
        parent_orig = orig_outer[form] if form >= 0 else IDENTITY
        parent_after = after_outer[form] if form >= 0 else IDENTITY
        if index in form_own:
            orig_outer[index] = form_own[index].then(parent_orig)
            after_outer[index] = IDENTITY if index in reset_forms else form_own[index].then(parent_after)
            continue
        if index in moved_indices or not pdfium_c.FPDFPageObj_GetBounds(obj, *bounds):
            continue
        raw_box = (bounds[0].value, bounds[1].value, bounds[2].value, bounds[3].value)
        occupied = _include_mapped_box(occupied, raw_box, parent_orig)
        if parent_after != parent_orig:
            occupied = _include_mapped_box(occupied, raw_box, parent_after)
    return occupied


def _isolate_page_dropped(
    page: pdfium.PdfPage,
    geometry: PageGeometry,
    objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]],
    texts: tuple[TextObject, ...],
    dropped: frozenset[int],
    to_display: Callable[[Box], Box],
    *,
    form_handles: dict[int, pdfium_c.FPDF_PAGEOBJECT],
    form_own: dict[int, Matrix],
) -> tuple[Target, ...]:
    """Isolate dropped text objects on ``page`` outside MediaBox and every stationary page object."""
    occupied_cb = partial(_page_occupied_box, page, geometry, objects, form_own)
    return isolate_dropped(
        texts,
        dropped,
        to_display,
        form_handles=form_handles,
        form_matrices=form_own,
        occupied_for_reset=occupied_cb,
    )


def _recover(page: pdfium.PdfPage, geometry: PageGeometry) -> RecoveredText:
    """Recover a loaded page's dropped text: read a textpage, move the dropped objects, read another."""
    page_number, to_display = geometry.page_number, _display_mapping(geometry)
    with _pdfium_errors(page_number):
        objects = _page_objects(page.raw, max_objects=MAX_PAGE_OBJECTS)
        walk = _text_walk(objects)
        texts, form_handles, form_own = _recovery_walk(objects)
        with _opened_textpage(page, page_number) as textpage:
            before = collect_text(textpage.raw, to_display, walk)
        targets = _isolate_page_dropped(
            page,
            geometry,
            objects,
            texts,
            before.dropped,
            to_display,
            form_handles=form_handles,
            form_own=form_own,
        )
        with _opened_textpage(page, page_number) as textpage:
            after = collect_text(textpage.raw, to_display, walk)
    display = Display(to_display, geometry.width_pt, geometry.height_pt)
    spans, stats = recovered_text(targets, texts, before.page_text, after.page_text, display)
    return RecoveredText(page_number=page_number, spans=spans, stats=stats)


@dataclass(frozen=True, slots=True, kw_only=True)
class ImageLoader:
    """Reads one image object's bytes on demand, from the PDF on disk.

    A picklable stand-in for the image (it crosses the process pool): each
    read reopens ``source`` (with ``password``), finds the object by the same
    object walk that numbered it, and checks it is still ``image`` (its raw
    stream's hash and its pixel facts) before returning anything.

    Attributes:
        source: The PDF's path, made absolute at construction (a worker's
            later ``chdir`` cannot redirect it).
        page_index: The 0-based page holding the image.
        image: The image as :func:`page_images` recorded it; it must have a
            ``raw_sha256`` (its stream was read). ``object_index`` and
            ``raw_sha256`` read from it.
        password: The encrypted PDF's password, or None. Excluded from repr,
            equality and hashing, and never put in an error message; a
            pickle of the loader carries it (the worker needs it).
    """

    source: Path
    page_index: int
    image: RawImage
    password: str | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "source", _checked_path(self.source, "source").absolute())
        int_at_least("page_index", self.page_index, 0)
        if not isinstance(self.image, RawImage):
            raise TypeError(f"image must be a RawImage, got {type(self.image).__name__}")
        if self.image.raw_sha256 is None:
            raise ValueError(
                "image has no raw_sha256 (its stream was not read): there is nothing to verify a read against"
            )
        _checked_password(self.password)

    @property
    def object_index(self) -> int:
        """The image object's index in its page's object walk."""
        return self.image.object_index

    @property
    def raw_sha256(self) -> str:
        """The SHA-256 every read verifies the image's raw stream against."""
        digest = self.image.raw_sha256
        if digest is None:  # refused at construction; this narrows the type
            raise ValueError("image has no raw_sha256")
        return digest

    def raw_bytes(self) -> bytes:
        """Return the image's raw stream, as :attr:`RawImage.raw_sha256` hashed it.

        Raises:
            DatagruntPDFError: If the object at ``page_index`` /
                ``object_index`` is not an image whose raw stream hashes to
                ``raw_sha256`` and whose pixel facts are ``image``'s (the file
                changed), or the stream is over the asset limit.
            PDFCorruptError: If pdfium cannot load the page or a pdfium call
                on it fails (``page_number`` is set).
            FileNotFoundError, PermissionError, PDFEncryptedError: As
                :func:`open_document` raises them.
        """
        return self._read(lambda image, raw, facts, label: raw)

    def png_bytes(self) -> bytes:
        """Return the image decoded by pdfium at its own pixel size, as PNG bytes.

        A derived artifact, not what ``raw_sha256`` hashes: the image is
        verified as :meth:`raw_bytes` verifies it, then decoded with
        ``FPDFImageObj_GetBitmap`` (its samples through its filters and
        colour space; its matrix, soft mask and image mask not applied) and
        encoded with fixed Pillow settings, so the same image gives the same
        bytes on every run with a given Pillow and zlib build.

        Raises:
            DatagruntPDFError: As :meth:`raw_bytes` raises it, or, before
                pdfium decodes anything, if the image would decode to more
                than 89,478,485 pixels (Pillow's default decompression-bomb
                bound: 1 GiB / 4 / 3), with more than 4 components (a JPEG
                or JPEG 2000 codestream) or in more than 4096 JPEG 2000
                tiles, or its decode size cannot be known first (see
                :class:`ImageStats`), or it is a JBIG2 image, or its stream
                decodes past its declared size or cannot be checked (each
                decoded only by a page render, in the render worker); or if
                the bitmap pdfium decodes is over the pixel bound after all.
            PDFCorruptError: If pdfium cannot load the page, decode the image,
                or a pdfium call fails (``page_number`` is set).
            FileNotFoundError, PermissionError, PDFEncryptedError: As
                :func:`open_document` raises them.
        """
        return self._read(lambda image, raw, facts, label: decoded_png(image, facts, label))

    def read_from_handle(self, handle: DocumentHandle, kind: Literal["png", "raw"]) -> bytes:
        """Read the verified image's ``"png"`` or ``"raw"`` bytes from an already-open ``handle``."""
        if not isinstance(handle, DocumentHandle):
            raise TypeError(f"handle must be a DocumentHandle, got {type(handle).__name__}")
        choice_str("kind", kind, ("png", "raw"))
        if kind == "raw":
            return self._read_on_handle(handle, lambda _image, raw, _facts, _label: raw)
        return self._read_on_handle(handle, lambda image, _raw, facts, label: decoded_png(image, facts, label))

    def _read(self, finish: Callable[[pdfium_c.FPDF_PAGEOBJECT, bytes, PixelFacts, str], bytes]) -> bytes:
        """Reopen the PDF, verify the image and return ``finish(image, raw stream, pixel facts, label)``.

        The page and the document are closed before returning.
        """
        with _PDFIUM_LOCK, open_document(self.source, password=self.password) as handle:
            return self._read_on_handle(handle, finish)

    def _read_on_handle(
        self,
        handle: DocumentHandle,
        finish: Callable[[pdfium_c.FPDF_PAGEOBJECT, bytes, PixelFacts, str], bytes],
    ) -> bytes:
        """Verify the image on ``handle`` and run ``finish``; note PNG encoding runs outside PDFium C calls."""
        with _PDFIUM_LOCK:
            if self.page_index >= handle.page_count:
                raise self._changed(f"it has {handle.page_count} page(s)")
            page, page_number = _load_page(handle, self.page_index)
            try:
                image, raw, facts = self._verified_image(page.raw)
                return finish(image, raw, facts, f"object {self.object_index}")
            except PdfiumFailure as exc:
                message = f"{self.source}: page {page_number}: pdfium cannot {exc}"
                raise PDFCorruptError(message, page_number=page_number) from exc
            except (OversizedStream, DecodeRefused) as exc:
                raise DatagruntPDFError(f"{self.source}: page {page_number}: {exc}") from exc
            finally:
                page.close()

    def _verified_image(self, page_raw: pdfium_c.FPDF_PAGE) -> tuple[pdfium_c.FPDF_PAGEOBJECT, bytes, PixelFacts]:
        """The image object this loader names on the loaded page, its verified raw stream and pixel facts."""
        try:
            objects = _page_objects(page_raw, max_objects=MAX_PAGE_OBJECTS)
        except WalkBoundHit as exc:  # its page was within the bound when the image was recorded
            raise self._changed(str(exc)) from exc
        return self._verified_on_objects(page_raw, objects)

    def _verified_on_objects(
        self,
        page_raw: pdfium_c.FPDF_PAGE,
        objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]],
    ) -> tuple[pdfium_c.FPDF_PAGEOBJECT, bytes, PixelFacts]:
        """Verify this image against pre-walked ``objects`` of ``page_raw`` without re-walking the page."""
        if self.object_index >= len(objects):
            raise self._changed(f"the page has {len(objects)} object(s)")
        image, _form = objects[self.object_index]
        kind = pdfium_c.FPDFPageObj_GetType(image)
        if kind != pdfium_c.FPDF_PAGEOBJ_IMAGE:
            name = _OBJECT_KIND_NAMES.get(kind, f"type {kind}")
            raise self._changed(f"object {self.object_index} is a {name} object, not an image")
        label = f"object {self.object_index}"
        raw = read_raw_stream(image, label)
        actual = hashlib.sha256(raw).hexdigest()
        if actual != self.raw_sha256:
            raise self._changed(f"its raw stream hashes to {actual}, not {self.raw_sha256}")
        filters = read_filters(image, label)
        wrapped = partial(wrapped_codestream, image, filters, raw, label, _uncharged)
        facts = pixel_facts(image, page_raw, label, filters, declared_size(image, label), raw, wrapped, _uncharged)
        found = _described(filters, facts.px_width, facts.px_height, facts.declared_px, facts, facts.read_metadata)
        expected = _described(
            self.image.filters,
            self.image.px_width,
            self.image.px_height,
            self.image.declared_px,
            self.image,
            facts.read_metadata,
        )
        if found != expected:
            raise self._changed(f"the image now reads {found}; the loader expects {expected}")
        return image, raw, facts

    def _changed(self, detail: str) -> DatagruntPDFError:
        """The error for a source that no longer holds this image (never naming the password)."""
        where = f"{self.source}: page {self.page_index + 1}, object {self.object_index}"
        return DatagruntPDFError(f"{where} is not the image this loader was made for: the file changed ({detail})")


class FigureSession:
    """Reads verified figures from one open ``DocumentHandle``, loading and walking each page once."""

    __slots__ = ("_handle", "_load_error", "_objects", "_page", "_page_index", "_page_number", "_walk_error")

    def __init__(self, handle: DocumentHandle) -> None:
        if not isinstance(handle, DocumentHandle):
            raise TypeError(f"handle must be a DocumentHandle, got {type(handle).__name__}")
        if handle.closed:
            raise ValueError("document handle is closed")
        self._handle = handle
        self._page_index: int | None = None
        self._page: pdfium.PdfPage | None = None
        self._page_number: int = 0
        self._objects: list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]] | None = None
        self._walk_error: str | None = None
        self._load_error: PdfiumFailure | None = None

    def __enter__(self) -> "FigureSession":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Close any cached page under ``_PDFIUM_LOCK``."""
        with _PDFIUM_LOCK:
            if self._page is not None:
                if not self._handle.closed:
                    self._page.close()
                self._page = None
            self._page_index = None
            self._objects = None
            self._walk_error = None
            self._load_error = None

    def _ensure_page(self, loader: ImageLoader) -> tuple[pdfium.PdfPage, list[tuple[pdfium_c.FPDF_PAGEOBJECT, int]]]:
        if self._handle.closed:
            self._page = None
            self._page_index = None
            self._objects = None
            self._walk_error = None
            raise ValueError("document handle is closed")
        if self._page_index == loader.page_index:
            if self._walk_error is not None:
                raise loader._changed(self._walk_error)
            if self._page is not None and self._objects is not None:
                return self._page, self._objects
        self.close()
        if loader.page_index >= self._handle.page_count:
            raise loader._changed(f"it has {self._handle.page_count} page(s)")
        page, page_number = _load_page(self._handle, loader.page_index)
        try:
            objects = _page_objects(page.raw, max_objects=MAX_PAGE_OBJECTS)
        except WalkBoundHit as exc:
            page.close()
            self._page_index = loader.page_index
            self._page_number = page_number
            self._walk_error = str(exc)
            raise loader._changed(self._walk_error) from exc
        except BaseException:
            page.close()
            raise
        self._page = page
        self._page_index = loader.page_index
        self._page_number = page_number
        self._objects = objects
        return page, objects

    def read(self, loader: ImageLoader, kind: Literal["png", "raw"]) -> bytes:
        """Read ``loader``'s verified ``"png"`` or ``"raw"`` bytes, reusing the loaded page and object walk."""
        if not isinstance(loader, ImageLoader):
            raise TypeError(f"loader must be an ImageLoader, got {type(loader).__name__}")
        choice_str("kind", kind, ("png", "raw"))
        page_number = loader.page_index + 1
        encoder: Callable[[], bytes] | None = None
        with _PDFIUM_LOCK:
            try:
                page, objects = self._ensure_page(loader)
                page_number = self._page_number
                image, raw, facts = loader._verified_on_objects(page.raw, objects)
                if kind == "raw":
                    return raw
                encoder = decoded_png_detached(image, facts, f"object {loader.object_index}")
            except PdfiumFailure as exc:
                message = f"{loader.source}: page {page_number}: pdfium cannot {exc}"
                raise PDFCorruptError(message, page_number=page_number) from exc
            except (OversizedStream, DecodeRefused) as exc:
                raise DatagruntPDFError(f"{loader.source}: page {page_number}: {exc}") from exc
        return encoder()


def _uncharged(size: int) -> bool:
    """A loader reads one image: there is no page stream budget to charge ``size`` to, so it always fits."""
    return True


def _described(
    filters: tuple[str, ...],
    width: int,
    height: int,
    declared: tuple[int, int],
    metadata: RawImage | PixelFacts,
    with_metadata: bool,
) -> str:
    """An image's pixel facts in words, its bits per pixel and colour space only ``with_metadata``."""
    words = f"{'/'.join(filters) or 'no filter'}, {width} x {height} px (declared {declared[0]} x {declared[1]})"
    if not with_metadata:
        return words
    return f"{words}, {metadata.bits_per_pixel} bits per pixel, colour space {metadata.colorspace}"


# pdfium's page object types, named for error messages.
_OBJECT_KIND_NAMES = MappingProxyType(
    {
        pdfium_c.FPDF_PAGEOBJ_TEXT: "text",
        pdfium_c.FPDF_PAGEOBJ_PATH: "path",
        pdfium_c.FPDF_PAGEOBJ_IMAGE: "image",
        pdfium_c.FPDF_PAGEOBJ_SHADING: "shading",
        pdfium_c.FPDF_PAGEOBJ_FORM: "form",
    }
)
