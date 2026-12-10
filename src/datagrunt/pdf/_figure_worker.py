"""The figure worker (#369 A5a): a batch of one PDF's figure reads, in a worker process whose memory is capped.

Internal: not exported from ``datagrunt`` or ``datagrunt.pdf``. Only a
figure worker imports this module (the launcher's key ``"figures"``,
:mod:`datagrunt.pdf._process`); its caller's side is
:mod:`datagrunt.pdf._loaders`. The worker caps its own memory
(:func:`~datagrunt.pdf._memory_cap.apply_memory_cap`) before it opens the
PDF, then reads each figure in order with the engine's
:class:`~datagrunt.pdf.pdfium_engine.ImageLoader` (which reopens the PDF
and verifies the image before it returns anything) and replies for each:
the bytes (``B``, then the bytes as a second message), or the error the
read raised (``E`` and the exception, :func:`~datagrunt.pdf._process.error_reply`).
Reaching the cap (a ``MemoryError`` under a backstop, or the watchdog) ends
it with :data:`~datagrunt.pdf._memory_cap.CAP_EXIT`: its caller fails the
figure it was reading, saying why.
"""

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, Literal

from datagrunt.pdf._image_facts import RawImage
from datagrunt.pdf._memory_cap import CAP_EXIT, apply_memory_cap
from datagrunt.pdf._process import error_reply, send_message
from datagrunt.pdf._validate import checked_password, checked_path, choice_str, int_at_least, positive_float, sha256_hex
from datagrunt.pdf.pdfium_engine import FigureSession, ImageLoader, open_document

__all__: list[str] = []

_BYTES, _DEDUP, _ERROR = b"B", b"D", b"E"
_REQUEST_KEYS = ("figures", "kind", "memory_cap_bytes", "password", "source", "timeout_s")
_DEDUP_REQUEST_KEYS = ("candidate_shas", "memory_cap_bytes", "source", "timeout_s")
_KINDS = ("png", "raw")
_Kind = Literal["png", "raw"]


@dataclass(frozen=True, slots=True, kw_only=True)
class _Request:
    """A figure worker's request, checked: one PDF's figures (page index, image facts), its kind, its cap."""

    source: str
    password: str | None = field(repr=False)
    kind: _Kind
    memory_cap_bytes: int
    timeout_s: float
    figures: tuple[tuple[int, RawImage], ...]


def _dedup_worker_main(message: dict[str, object], replies: IO[bytes]) -> None:
    """Run raw-PDF image-dictionary deduplication inside this memory-capped worker process."""
    from datagrunt.pdf._loaders import _dedupable_streams

    try:
        if set(message) != set(_DEDUP_REQUEST_KEYS):
            raise ValueError(f"dedup request must hold exactly {_DEDUP_REQUEST_KEYS}, got {sorted(message)}")
        source = checked_path(message["source"], "source")
        memory_cap_bytes = int_at_least("memory_cap_bytes", message["memory_cap_bytes"], 1)
        timeout_s = positive_float("timeout_s", message["timeout_s"])
        raw_shas = message["candidate_shas"]
        if not isinstance(raw_shas, list):
            raise TypeError(f"candidate_shas must be a list, got {type(raw_shas).__name__}")
        shas = frozenset(sha256_hex(f"candidate_shas[{i}]", item) for i, item in enumerate(raw_shas))
        apply_memory_cap(memory_cap_bytes, timeout_s)
        dedupable = _dedupable_streams(source, shas)
    except MemoryError:
        os._exit(CAP_EXIT)
    except Exception as exc:
        send_message(replies, _ERROR + error_reply(exc))
        return
    send_message(replies, _DEDUP + json.dumps(sorted(dedupable), ensure_ascii=True).encode("ascii"))


def _worker_main(message: object, replies: IO[bytes]) -> None:
    """The figure worker, run by the launcher's bootstrap (key ``"figures"``): a batch in, a reply a figure out.

    A request holding ``candidate_shas`` runs sandboxed stream deduplication.
    A request it cannot read, or a cap it cannot set, is the error of every
    figure it holds (or one error, when it cannot be read at all): nothing
    is swallowed, and nothing is read uncapped.
    """
    if isinstance(message, dict) and "candidate_shas" in message:
        _dedup_worker_main(message, replies)
        return
    try:
        request = _request_from(message)
    except Exception as exc:  # sent, never swallowed: the caller fails the figure it waits for
        send_message(replies, _ERROR + error_reply(exc))
        return
    try:
        apply_memory_cap(request.memory_cap_bytes, request.timeout_s)
    except Exception as exc:  # no figure is read uncapped: each fails with why
        _send_error_all(replies, len(request.figures), exc)
        return
    _serve_batch(replies, request)


def _send_error_all(replies: IO[bytes], count: int, exc: Exception) -> None:
    """Send ``exc`` as the error reply for each of ``count`` figures."""
    payload = _ERROR + error_reply(exc)
    for _ in range(count):
        send_message(replies, payload)


def _serve_batch(replies: IO[bytes], request: _Request) -> None:
    """Open the PDF once for ``request`` and read every figure in order through one ``FigureSession``."""
    try:
        handle_ctx = open_document(request.source, password=request.password)
    except MemoryError:
        os._exit(CAP_EXIT)
    except Exception as exc:  # open failed: every figure in the batch receives this error
        _send_error_all(replies, len(request.figures), exc)
        return
    with handle_ctx as handle, FigureSession(handle) as session:
        for page_index, image in request.figures:  # bounded: the batch's figures
            _send_read(replies, session, request, page_index, image)


def _send_read(replies: IO[bytes], session: FigureSession, request: _Request, page_index: int, image: RawImage) -> None:
    """Read one figure through ``session`` and send its bytes, or its error; reaching the cap ends the worker."""
    try:
        loader = ImageLoader(source=Path(request.source), page_index=page_index, image=image, password=request.password)
        data = session.read(loader, request.kind)
    except MemoryError:
        os._exit(CAP_EXIT)
    except Exception as exc:  # this figure's error, sent to the caller, who raises it as it was
        send_message(replies, _ERROR + error_reply(exc))
        return
    send_message(replies, _BYTES)
    send_message(replies, data)


def _checked_kind(value: object) -> _Kind:
    """Return ``value`` narrowed to ``Literal['png', 'raw']``."""
    kind = choice_str("kind", value, _KINDS)
    return "png" if kind == "png" else "raw"


def _request_from(message: object) -> _Request:
    """The request a worker reads (JSON from its caller), each field checked."""
    if not isinstance(message, dict) or set(message) != set(_REQUEST_KEYS):
        found = sorted(message) if isinstance(message, dict) else type(message).__name__
        raise ValueError(f"the figure worker's request must hold exactly {_REQUEST_KEYS}, got {found}")
    figures = message["figures"]
    if not isinstance(figures, list) or not figures:
        raise ValueError("figures must be a non-empty list of [page index, image] pairs")
    return _Request(
        source=str(checked_path(message["source"], "source")),
        password=checked_password(message["password"]),
        kind=_checked_kind(message["kind"]),
        memory_cap_bytes=int_at_least("memory_cap_bytes", message["memory_cap_bytes"], 1),
        timeout_s=positive_float("timeout_s", message["timeout_s"]),
        figures=tuple(_figure_from(position, item) for position, item in enumerate(figures)),
    )


def _figure_from(position: int, item: object) -> tuple[int, RawImage]:
    """One ``[page index, image facts]`` pair of the request, as RawImage checks it (JSON's lists made tuples)."""
    if not isinstance(item, list) or len(item) != 2 or not isinstance(item[1], dict):
        raise ValueError(f"figures[{position}] must be a [page index, image] pair")
    facts: dict[str, Any] = {key: tuple(value) if isinstance(value, list) else value for key, value in item[1].items()}
    return int_at_least(f"figures[{position}] page index", item[0], 0), RawImage(**facts)
