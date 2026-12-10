"""Helpers for the child processes the v5 PDF package starts (#369 A5a, #372 A8a): Python workers and tesseract.

Internal except for :func:`freeze_support` (exported from ``datagrunt.pdf``
for frozen executables, #440). Each wait is bounded, and each read of a
child's stderr too.

The Python worker launcher, shared by the render worker (``render.py``), the
page workers (``pipeline.py``) and the figure workers (``_loaders.py``).
Every pdfium call on a PDF is a worker's: the caller starts workers and
reads their replies, and never imports pypdfium2.

- The worker is a plain subprocess, ``python -I -c BOOTSTRAP``
  (:func:`worker_command`): it never imports the caller's main module, so a
  caller's script runs once, however it is written. ``-I`` (isolated mode)
  keeps the caller's working directory and the ``PYTHON*`` environment
  (``PYTHONPATH``, ``PYTHONSTARTUP``, ...) out of the worker, so nothing
  from either runs before the request is read.
- The request is one JSON message on the worker's stdin
  (:func:`request_payload`), never in its argv or environment, within
  :data:`MAX_REQUEST_BYTES`: the caller's exact ``sys.path`` (installed by the
  bootstrap, so the worker imports the same datagrunt and pdfium the caller
  has, wherever they were found), the worker's key and its request.
- The key picks the worker from :data:`WORKERS`, a fixed allowlist written
  into the bootstrap's text: a request never names a module or a function.
  An unknown key is refused before anything of the caller's ``sys.path`` is
  imported.
- The worker keeps its real stdout for replies and points file descriptor
  1 at its stderr first, so a stray print cannot corrupt a reply. Replies are
  length-prefixed messages (:func:`send_message`, :func:`read_message`),
  each read within a bound its reader sets.
- The parent starts the worker with stdin, stdout and stderr piped
  (:func:`start_worker`). Its stderr is drained by a thread of its own into
  a ring that keeps the last 4 KiB (:class:`StderrTail`), which ends any
  failure without a reply.
- A page worker (``own_group``) leads a process group of its own on POSIX,
  and :func:`kill_group` ends it with every process it started that stayed
  in the group (its render workers and tesseract runs, or any process that
  inherited its pipes): a killed worker's replies end even when a
  descendant held its stdout, so a reply's bound holds. Being in a session
  of its own, it does not get the terminal's interrupt: its caller ends it.
  On Windows only the worker itself is killed.

The stderr ring writes nothing to disk (no temporary file: the reader reads
a PDF with zero filesystem writes, #372) and holds at most
:data:`_MAX_STDERR_TAIL` bytes, however much the child writes. tesseract's
calls (:mod:`datagrunt.pdf.ocr`) drain their stderr the same way
(:func:`drained`). The drain thread reads the pipe until its end, which comes
when the child has exited (each caller bounds its child's life by a timer
that kills it); :meth:`StderrTail.finish` joins it within the bound it is
given, on every path (a reply, a failure, a kill, a timeout). A drain still
running then (something else holds the pipe open) is left to end on its own
and close the pipe itself, and the tail says so: the parent never closes a
pipe another thread is reading.
"""

import importlib
import json
import mmap
import os
import signal
import struct
import subprocess
import sys
import threading
from collections.abc import Callable, Sequence
from types import MappingProxyType
from typing import IO, Any

from datagrunt.pdf._extra import EXTRA_IMPORTS, missing_in_worker
from datagrunt.pdf.exceptions import (
    BundleCorruptError,
    DatagruntPDFError,
    PDFCorruptError,
    PDFEncryptedError,
    PDFSourceChangedError,
)

__all__ = [
    "BOOTSTRAP",
    "ERROR",
    "LENGTH",
    "MAX_REQUEST_BYTES",
    "REAP_TIMEOUT_S",
    "STDERR_THREAD",
    "WORKER_FLAG",
    "WORKERS",
    "MessageTooLong",
    "NoInterpreter",
    "StderrTail",
    "close_pipes",
    "drained",
    "error_reply",
    "freeze_support",
    "kill_group",
    "missing_extra_reply",
    "next_reply",
    "read_error",
    "read_message",
    "reaped",
    "request_payload",
    "sanitized_sys_path",
    "send_message",
    "start_worker",
    "worker_command",
    "worker_env",
    "write_with_timeout",
]

_WORKER_PGID_ENV = "_DATAGRUNT_PDF_WORKER_PGID"
_BASE_ENV_KEYS = frozenset(
    {
        "PATH",
        "LANG",
        "LANGUAGE",
        "TMPDIR",
        "TEMP",
        "TMP",
        "TZ",
        "HOME",
        "USER",
        "LOGNAME",
        "XDG_RUNTIME_DIR",
        "SYSTEMROOT",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
        "PROCESSOR_ARCHITECTURE",
        "LOCALAPPDATA",
        "APPDATA",
        "USERPROFILE",
        "PROGRAMFILES",
        "PROGRAMFILES(X86)",
        "COMMONPROGRAMFILES",
    }
)

REAP_TIMEOUT_S = 5.0  # a child that finished, or was killed, is reaped within this
_MAX_STDERR_TAIL = 4096  # the bytes of a child's stderr kept: its last
_STDERR_READ_BYTES = 4096  # each read of a child's stderr
STDERR_THREAD = "datagrunt-stderr"  # the name of each stderr drain thread

# The workers a request may name, by key: (module, function). The function takes the request and the replies stream.
WORKERS = MappingProxyType(
    {
        "figures": ("datagrunt.pdf._figure_worker", "_worker_main"),
        "pages": ("datagrunt.pdf._page_worker", "_worker_main"),
        "render": ("datagrunt.pdf._render_worker", "_worker_main"),
    }
)
MAX_REQUEST_BYTES = 1 << 20  # the JSON request on a worker's stdin
LENGTH = struct.Struct("<Q")  # each reply's length, before it
# Every worker's reply kind for an exception its caller raises (error_reply's strict JSON after it). A worker that
# cannot import the [pdf] extra sends one as its first reply, whichever worker it is (see BOOTSTRAP).
ERROR = b"E"

# The worker's program: ``python -I -c BOOTSTRAP``. It keeps the real stdout
# for replies and points file descriptor 1 at stderr, reads one bounded JSON
# message from stdin, refuses a worker key outside the allowlist written here,
# installs the caller's sys.path, and hands the request to the named worker.
# A worker module that cannot be imported because the [pdf] extra is missing
# where the worker runs (pypdfium2 or PIL, by the ImportError's name, written
# here) is reported rather than ending the worker: its first reply is the install hint as an
# ERROR (missing_extra_reply), which every worker's caller raises. Any other
# import failure ends the worker as before, its traceback on stderr.
# Fixed text: nothing from the caller or the PDF is in it.
BOOTSTRAP = f"""
import importlib, json, os, sys
replies = os.fdopen(os.dup(1), "wb")
os.dup2(2, 1)
data = sys.stdin.buffer.read({MAX_REQUEST_BYTES} + 1)
if len(data) > {MAX_REQUEST_BYTES}:
    raise SystemExit("the worker request is over {MAX_REQUEST_BYTES} bytes")
message = json.loads(data)
path = message["sys_path"]
if not isinstance(path, list) or not all(isinstance(entry, str) for entry in path):
    raise SystemExit("the worker request's sys_path is not a list of str")
if not all(entry and os.path.isabs(entry) for entry in path):
    raise SystemExit("the worker request's sys_path entries must be absolute paths")
workers = {dict(WORKERS)!r}
name = message.get("worker")
if not isinstance(name, str) or name not in workers:
    raise SystemExit("the worker request names no worker of {tuple(WORKERS)!r}")
sys.path[:] = path
module, function = workers[name]
try:
    entry = getattr(importlib.import_module(module), function)
except ImportError as exc:
    if (exc.name or "").partition(".")[0] not in {EXTRA_IMPORTS!r}:
        raise
    process = importlib.import_module("datagrunt.pdf._process")
    process.send_message(replies, process.missing_extra_reply(exc))
    raise SystemExit(0)
entry(message.get("request"), replies)
"""


_NO_WORKER = "datagrunt reads PDFs in worker processes and cannot start one here"
WORKER_FLAG = "--datagrunt-pdf-worker"
_FROZEN_SUPPORT = threading.Event()


class NoInterpreter(Exception):
    """There is no Python interpreter to start a worker with: nothing is started."""


class MessageTooLong(Exception):
    """A reply's length is over its reader's bound: it is not read."""


def freeze_support() -> None:
    """Enable PDF worker processes in frozen applications (PyInstaller, cx_Freeze, Nuitka).

    Call this once near the entry point of a frozen application, inside
    ``if __name__ == "__main__":``, mirroring :func:`multiprocessing.freeze_support`.
    In a non-frozen process this is a no-op. In a frozen worker process invoked
    with :data:`WORKER_FLAG`, this runs the allowlisted worker from stdin and
    exits with status 0 so the application's main code never re-executes.
    """
    if not getattr(sys, "frozen", False):
        return
    _FROZEN_SUPPORT.set()
    if len(sys.argv) == 2 and sys.argv[1] == WORKER_FLAG:
        _run_frozen_worker()
        sys.exit(0)


def _run_frozen_worker() -> None:
    """Run one allowlisted worker request from stdin and write length-prefixed replies to real stdout."""
    stdin = getattr(sys.stdin, "buffer", None)
    if stdin is None:
        raise SystemExit("the worker has no binary stdin stream")
    with _redirect_stdout_to_stderr() as replies:
        _path, name, request = _read_worker_request(stdin, MAX_REQUEST_BYTES)
        # Frozen binaries bundle their own modules; ignore untrusted stdin sys_path.
        entry = _load_worker_entry(name, replies)
        if entry is None:
            return
        entry(request, replies)


def _redirect_stdout_to_stderr() -> IO[bytes]:
    """Duplicate fd 1 for length-prefixed replies and point fd 1 at stderr so prints never corrupt replies."""
    replies_fd = os.dup(1)
    try:
        os.dup2(2, 1)
    except BaseException:
        os.close(replies_fd)
        raise
    return os.fdopen(replies_fd, "wb")


def _read_worker_request(stream: IO[bytes], bound: int) -> tuple[list[str], str, object]:
    """Read and validate one bounded JSON worker request from ``stream``."""
    if bound < 1:
        raise ValueError(f"bound must be at least 1, got {bound}")
    data = stream.read(bound + 1)
    if len(data) > bound:
        raise SystemExit(f"the worker request is over {bound} bytes")
    try:
        message = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SystemExit(f"the worker request is not valid JSON: {exc}") from exc
    if not isinstance(message, dict):
        raise SystemExit(f"the worker request must be a JSON object, got {type(message).__name__}")
    path = message.get("sys_path")
    if not isinstance(path, list) or not all(isinstance(entry, str) for entry in path):
        raise SystemExit("the worker request's sys_path is not a list of str")
    name = message.get("worker")
    if not isinstance(name, str) or name not in WORKERS:
        raise SystemExit(f"the worker request names no worker of {tuple(WORKERS)!r}")
    return path, name, message.get("request")


def _install_sys_path(path: list[str]) -> None:
    """Install sanitized absolute ``sys.path`` entries; in frozen mode ignore untrusted stdin ``sys_path``."""
    if getattr(sys, "frozen", False):
        return
    clean = sanitized_sys_path(path)
    meipass = getattr(sys, "_MEIPASS", None)
    if isinstance(meipass, str) and meipass:
        prefix = meipass + os.sep
        own = [entry for entry in sys.path if entry == meipass or entry.startswith(prefix)]
        extra = [entry for entry in clean if entry not in own]
        sys.path[:] = [*own, *extra]
        return
    sys.path[:] = clean


def sanitized_sys_path(paths: Sequence[str] | None = None) -> list[str]:
    """Return only non-empty absolute directory entries from ``paths`` (default ``sys.path``)."""
    source = sys.path if paths is None else paths
    return [entry for entry in source if isinstance(entry, str) and entry and os.path.isabs(entry)]


def _validated_tessdata_prefix(raw: str | None) -> str | None:
    """Return ``raw`` if it is a safe, existing absolute directory path for ``TESSDATA_PREFIX``, else None."""
    if not raw or "\x00" in raw or not os.path.isabs(raw):
        return None
    try:
        return raw if os.path.isdir(raw) else None
    except OSError:
        return None


def worker_env(*, own_group: bool = False, for_ocr: bool = False) -> dict[str, str]:
    """Build a minimal allowlisted environment for PDF workers and ``tesseract`` (no ambient secrets/loaders)."""
    env: dict[str, str] = {}
    for key, value in os.environ.items():
        if key in _BASE_ENV_KEYS or key.startswith("LC_"):
            env[key] = value
    tessdata = _validated_tessdata_prefix(os.environ.get("TESSDATA_PREFIX"))
    if tessdata is not None:
        env["TESSDATA_PREFIX"] = tessdata
    if for_ocr:
        env["OMP_THREAD_LIMIT"] = "1"
        env.pop(_WORKER_PGID_ENV, None)
    elif own_group or os.environ.get(_WORKER_PGID_ENV) == "1":
        env[_WORKER_PGID_ENV] = "1"
    return env


def _load_worker_entry(name: str, replies: IO[bytes]) -> Callable[[object, IO[bytes]], None] | None:
    """Import and return the allowlisted worker entry, or send the missing-extra reply and return None."""
    if name not in WORKERS:
        raise SystemExit(f"the worker request names no worker of {tuple(WORKERS)!r}")
    module, function = WORKERS[name]
    try:
        entry = getattr(importlib.import_module(module), function)
    except ImportError as exc:
        if (exc.name or "").partition(".")[0] not in EXTRA_IMPORTS:
            raise
        send_message(replies, missing_extra_reply(exc))
        return None
    if not callable(entry):
        raise TypeError(f"{module}.{function} is not callable")
    return entry


def worker_command() -> list[str]:
    """The worker's command line, which holds nothing of the request.

    Reads :data:`BOOTSTRAP` when called. In a frozen application where
    :func:`freeze_support` has been called, launches the frozen executable
    with :data:`WORKER_FLAG` instead of ``python -I -c BOOTSTRAP``.

    Raises:
        NoInterpreter: In a frozen application without :func:`freeze_support`,
            or when ``sys.executable`` is empty, naming the cause plainly:
            datagrunt reads PDFs in worker processes only, so nothing is read.
    """
    if getattr(sys, "frozen", False) and not _FROZEN_SUPPORT.is_set():
        raise NoInterpreter(f"this application is frozen (sys.frozen): {_NO_WORKER}")
    if not sys.executable:
        raise NoInterpreter(f"sys.executable is empty: {_NO_WORKER}")
    if getattr(sys, "frozen", False):
        return [sys.executable, WORKER_FLAG]
    return [sys.executable, "-I", "-c", BOOTSTRAP]


def request_payload(worker: str, request: object, bound: int) -> bytes:
    """The JSON a worker reads from its stdin: the caller's exact sys.path, the worker's key and its request.

    Raises:
        ValueError: If ``worker`` is not a key of :data:`WORKERS`, or the
            payload is over ``bound`` bytes.
    """
    if worker not in WORKERS:
        raise ValueError(f"worker must be one of {tuple(WORKERS)!r}, got {worker!r}")
    payload = json.dumps({"sys_path": sanitized_sys_path(), "worker": worker, "request": request}).encode("ascii")
    if len(payload) > bound:
        raise ValueError(f"the {worker} request is {len(payload)} bytes, over the {bound}-byte bound")
    return payload


def start_worker(command: list[str], *, own_group: bool = False) -> tuple["subprocess.Popen[bytes]", "StderrTail"]:
    """Start the worker, its stdin, stdout and stderr piped to this process; it and its stderr's drain.

    With ``own_group`` (POSIX), the worker leads a session and process group
    of its own, for :func:`kill_group` (see the module notes).

    Raises:
        OSError: If the OS refuses to start it.
        RuntimeError: If its stderr's drain thread cannot start (it is then killed and reaped).
    """
    child = subprocess.Popen(
        command,
        start_new_session=own_group and os.name == "posix",
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=worker_env(own_group=own_group),
    )
    return child, drained(child)


def kill_group(child: "subprocess.Popen[bytes]") -> None:
    """Kill ``child`` with the process group it leads (started with ``own_group``): on POSIX, its descendants too.

    Only an unreaped child is signalled: its pid, the group's id, is not
    reused before it is reaped. A group whose every process has ended is
    nothing to kill. macOS refuses (EPERM) to signal a group whose only
    process is the exited, unreaped child; the child alone is then
    signalled, as it is elsewhere (Windows).
    """
    if child.returncode is not None:  # reaped: never signal a pid the OS may reuse
        return
    if os.name != "posix":
        child.kill()
        return
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:  # every process of the group has ended: nothing is left to kill
        return
    except PermissionError:  # macOS, a group of only the exited child (see above): signal the child itself
        child.kill()


def drained(child: "subprocess.Popen[bytes]") -> "StderrTail":
    """A :class:`StderrTail` draining ``child``'s stderr pipe.

    Raises:
        ValueError: If ``child``'s stderr is not a pipe.
        RuntimeError: If the drain thread cannot start: ``child`` is then
            killed and reaped, and its pipes closed, before this raises.
    """
    stream = child.stderr
    if stream is None:
        raise ValueError("the child's stderr must be a pipe")
    try:
        return StderrTail(stream)
    except BaseException:  # no drain runs: this process kills and reaps the child, and closes its pipes
        child.kill()
        reaped(child, REAP_TIMEOUT_S)
        close_pipes(child)
        stream.close()
        raise


def send_message(replies: IO[bytes], message: bytes | mmap.mmap) -> None:
    """Write one message after its 8-byte length, and flush it."""
    replies.write(LENGTH.pack(len(message)))
    replies.write(message)
    replies.flush()


def read_message(stream: IO[bytes], bound: int) -> bytes | None:
    """One length-prefixed message from ``stream``; None at its end or cut short.

    Raises:
        MessageTooLong: If its length is over ``bound``; the message is not read.
    """
    header = stream.read(LENGTH.size)
    if len(header) != LENGTH.size:
        return None
    (length,) = LENGTH.unpack(header)
    if length > bound:
        raise MessageTooLong(f"a {length}-byte message, over the {bound}-byte bound")
    message = stream.read(length)
    return message if len(message) == length else None


def _kill(child: "subprocess.Popen[bytes]") -> None:
    """Kill ``child`` alone (a worker in its caller's process group)."""
    child.kill()


def next_reply(
    child: "subprocess.Popen[bytes]",
    stream: IO[bytes],
    bound_s: float,
    max_bytes: int,
    *,
    kill: Callable[["subprocess.Popen[bytes]"], None] = _kill,
) -> tuple[bytes | None, bool]:
    """``child``'s next reply on ``stream`` within ``bound_s``, or None when its replies end; and whether it was killed.

    A timer calls ``kill`` on ``child`` at the bound (:func:`kill_group` for a
    worker that leads its own group, so a descendant holding the pipe ends
    with it), which ends ``stream``: no read outlives it. The timer is
    stopped before this returns, so a kill never reaches a reaped
    (reusable) pid.

    Raises:
        MessageTooLong: If the reply's length is over ``max_bytes`` (unread).
    """
    expired = threading.Event()
    killer = threading.Timer(max(0.0, bound_s), _expire, args=(child, expired, kill))
    killer.daemon = True
    killer.start()
    try:
        return read_message(stream, max_bytes), expired.is_set()
    finally:
        killer.cancel()
        killer.join(REAP_TIMEOUT_S)


def _expire(
    child: "subprocess.Popen[bytes]", expired: threading.Event, kill: Callable[["subprocess.Popen[bytes]"], None]
) -> None:
    """The timer's: the child's reply is past its bound; ``kill`` it."""
    expired.set()
    kill(child)


def write_with_timeout(
    child: "subprocess.Popen[bytes]",
    stream: IO[bytes],
    data: bytes,
    bound_s: float,
    *,
    close: bool = False,
    framed: bool = False,
    kill: Callable[["subprocess.Popen[bytes]"], None] = _kill,
) -> bool:
    """Write ``data`` to ``stream`` with a watchdog timer that kills ``child`` after ``bound_s`` seconds."""
    expired = threading.Event()
    killer = threading.Timer(max(0.0, bound_s), _expire, args=(child, expired, kill))
    killer.daemon = True
    killer.start()
    try:
        if framed:
            send_message(stream, data)
        else:
            stream.write(data)
            if close:
                stream.close()
            else:
                stream.flush()
        return not expired.is_set()
    except OSError:
        return False
    finally:
        killer.cancel()
        killer.join(REAP_TIMEOUT_S)


# Explicit allowlist of exception classes that may cross worker IPC as JSON (zero pickle).
_PDF_ERROR_TYPES: MappingProxyType[str, type[DatagruntPDFError]] = MappingProxyType(
    {
        "DatagruntPDFError": DatagruntPDFError,
        "PDFEncryptedError": PDFEncryptedError,
        "PDFCorruptError": PDFCorruptError,
        "PDFSourceChangedError": PDFSourceChangedError,
        "BundleCorruptError": BundleCorruptError,
    }
)
_BUILTIN_ERROR_TYPES: MappingProxyType[str, type[Exception]] = MappingProxyType(
    {
        "FileNotFoundError": FileNotFoundError,
        "PermissionError": PermissionError,
        "NotADirectoryError": NotADirectoryError,
        "IsADirectoryError": IsADirectoryError,
        "OSError": OSError,
        "ModuleNotFoundError": ModuleNotFoundError,
        "ImportError": ImportError,
        "ValueError": ValueError,
        "TypeError": TypeError,
        "IndexError": IndexError,
        "KeyError": KeyError,
        "RuntimeError": RuntimeError,
        "TimeoutError": TimeoutError,
    }
)
_ERROR_MODULES: MappingProxyType[str, MappingProxyType[str, type[Exception]]] = MappingProxyType(
    {
        "datagrunt.pdf.exceptions": _PDF_ERROR_TYPES,
        "builtins": _BUILTIN_ERROR_TYPES,
    }
)
_ERROR_BASE_KEYS = frozenset({"module", "type", "message"})
_ERROR_OPTIONAL_KEYS = frozenset({"page_number", "errno", "strerror", "filename", "name"})
_ERROR_ALL_KEYS = _ERROR_BASE_KEYS | _ERROR_OPTIONAL_KEYS


def _unique_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"duplicate JSON key {key!r}")
        out[key] = value
    return out


def _no_json_constant(name: str) -> object:
    raise ValueError(f"disallowed JSON constant {name!r}")


def error_reply(exc: Exception) -> bytes:
    """``exc`` serialized as strict ASCII JSON for its caller (zero pickle).

    An allowlisted exception in ``datagrunt.pdf.exceptions`` or ``builtins``
    crosses with its type and structured attributes; any other exception crosses
    as a ``DatagruntPDFError`` saying ``"<type>: <message>"``.
    """
    cls = type(exc)
    module = cls.__module__
    name = cls.__name__
    allowed = _ERROR_MODULES.get(module)
    if allowed is None or allowed.get(name) is not cls:
        payload: dict[str, Any] = {
            "module": "datagrunt.pdf.exceptions",
            "type": "DatagruntPDFError",
            "message": f"{name}: {exc}",
        }
        return json.dumps(payload, ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode("ascii")

    payload = {"module": module, "type": name, "message": str(exc)}
    if isinstance(exc, PDFCorruptError):
        payload["page_number"] = exc.page_number
    elif isinstance(exc, OSError):
        if isinstance(exc.errno, int) and not isinstance(exc.errno, bool):
            payload["errno"] = exc.errno
        if isinstance(exc.strerror, str):
            payload["strerror"] = exc.strerror
        if isinstance(exc.filename, (str, os.PathLike)):
            payload["filename"] = os.fspath(exc.filename)
    elif isinstance(exc, ImportError):
        if isinstance(exc.name, str):
            payload["name"] = exc.name
    return json.dumps(payload, ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode("ascii")


def missing_extra_reply(exc: ImportError) -> bytes:
    """The ERROR reply of a worker that cannot import the [pdf] extra (``exc``): the install hint, for its caller.

    Raises:
        ValueError: If ``exc`` is not a failure to import the extra (the bootstrap checks first).
    """
    error = missing_in_worker(exc)
    if error is None:
        raise ValueError(f"not a missing [pdf] extra: {exc!r}")
    return ERROR + error_reply(error)


def _rebuild_allowlisted_error(data: dict[str, Any], who: str) -> Exception:
    """Reconstruct one allowlisted exception from validated JSON ``data``."""
    keys = set(data)
    if not _ERROR_BASE_KEYS.issubset(keys) or not keys.issubset(_ERROR_ALL_KEYS):
        return DatagruntPDFError(f"{who} sent a malformed error payload")
    module, err_type, message = data["module"], data["type"], data["message"]
    if not (isinstance(module, str) and isinstance(err_type, str) and isinstance(message, str)):
        return DatagruntPDFError(f"{who} sent an error with non-text metadata")
    allowed = _ERROR_MODULES.get(module)
    cls = None if allowed is None else allowed.get(err_type)
    if cls is None:
        return DatagruntPDFError(f"{who} sent an unallowlisted error type {module}.{err_type}")

    extra_keys = keys - _ERROR_BASE_KEYS
    if cls is PDFCorruptError:
        if not extra_keys.issubset({"page_number"}):
            return DatagruntPDFError(f"{who} sent unexpected fields for PDFCorruptError")
        page_number = data.get("page_number")
        if page_number is not None and (type(page_number) is not int or page_number < 1):
            return DatagruntPDFError(f"{who} sent an invalid page_number {page_number!r}")
        return PDFCorruptError(message, page_number=page_number)
    if issubclass(cls, OSError):
        if not extra_keys.issubset({"errno", "strerror", "filename"}):
            return DatagruntPDFError(f"{who} sent unexpected fields for {err_type}")
        err_no = data.get("errno")
        strerror = data.get("strerror")
        filename = data.get("filename")
        if err_no is not None and type(err_no) is not int:
            return DatagruntPDFError(f"{who} sent an invalid errno {err_no!r}")
        if strerror is not None and not isinstance(strerror, str):
            return DatagruntPDFError(f"{who} sent an invalid strerror")
        if filename is not None and not isinstance(filename, str):
            return DatagruntPDFError(f"{who} sent an invalid filename")
        if err_no is not None and strerror is not None:
            return cls(err_no, strerror) if filename is None else cls(err_no, strerror, filename)
        return cls(message)
    if issubclass(cls, ImportError):
        if not extra_keys.issubset({"name"}):
            return DatagruntPDFError(f"{who} sent unexpected fields for {err_type}")
        mod_name = data.get("name")
        if mod_name is not None and not isinstance(mod_name, str):
            return DatagruntPDFError(f"{who} sent an invalid module name")
        return cls(message, name=mod_name)
    if extra_keys:
        return DatagruntPDFError(f"{who} sent unexpected fields for {err_type}")
    return cls(message)


def read_error(body: bytes, who: str) -> Exception:
    """The exception a worker (``who``) sent (:func:`error_reply`); anything else is a DatagruntPDFError saying so.

    Decodes strict JSON against an explicit exception allowlist — never uses ``pickle``.
    """
    try:
        raw = json.loads(
            body.decode("utf-8"),
            object_pairs_hook=_unique_json_keys,
            parse_constant=_no_json_constant,
        )
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        return DatagruntPDFError(f"{who} sent an error that cannot be read: {type(exc).__name__}: {exc}")
    if not isinstance(raw, dict):
        return DatagruntPDFError(f"{who} sent a {type(raw).__name__} as its error")
    return _rebuild_allowlisted_error(raw, who)


def close_pipes(child: "subprocess.Popen[bytes]") -> None:
    """Close the parent's ends of the child's stdin and stdout."""
    for pipe in (child.stdin, child.stdout):
        if pipe is not None:
            pipe.close()


def reaped(child: "subprocess.Popen[bytes]", wait_s: float) -> int | None:
    """Give the child ``wait_s`` seconds to exit, kill it if it has not, reap it; its exit code (None: unreaped)."""
    try:
        return child.wait(wait_s)
    except subprocess.TimeoutExpired:
        child.kill()
    try:
        return child.wait(REAP_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return None


class StderrTail:
    """A child's stderr, drained from its pipe by a thread of its own that keeps the last 4 KiB (see the module notes).

    The thread starts at construction. It reads the pipe until its end, keeps
    at most :data:`_MAX_STDERR_TAIL` bytes (the last), and closes the pipe
    when it ends: nothing else closes it.
    """

    __slots__ = ("_error", "_kept", "_lock", "_thread")

    def __init__(self, stream: IO[bytes]) -> None:
        self._kept = bytearray()
        self._lock = threading.Lock()
        self._error: OSError | None = None
        self._thread = threading.Thread(target=self._drain, args=(stream,), name=STDERR_THREAD, daemon=True)
        self._thread.start()

    def _drain(self, stream: IO[bytes]) -> None:
        """The thread: read ``stream`` to its end, keeping its last bytes; a read that fails is recorded; then close it.

        Each read returns as soon as the child has written anything, up to
        :data:`_STDERR_READ_BYTES`; the loop ends at the pipe's end, which
        comes once the child has exited (its caller bounds its life).
        """
        try:
            for chunk in iter(lambda: os.read(stream.fileno(), _STDERR_READ_BYTES), b""):
                self._keep(chunk)
        except OSError as exc:  # recorded, and said by finish: never swallowed
            self._error = exc
        finally:
            stream.close()

    def _keep(self, chunk: bytes) -> None:
        """Append ``chunk``, then drop what is before the last :data:`_MAX_STDERR_TAIL` bytes."""
        with self._lock:
            self._kept += chunk
            del self._kept[: max(0, len(self._kept) - _MAX_STDERR_TAIL)]

    def finish(self, wait_s: float) -> str:
        """Wait up to ``wait_s`` seconds for the drain to end, then the last 4 KiB the child wrote, as text.

        Called on every path that ends the child, once it is reaped; it may
        be called again. A drain that has not ended within ``wait_s`` (the
        pipe is still open) is left to end on its own, and a read that
        failed is said: either is noted after the text, in parentheses.
        """
        self._thread.join(wait_s)
        with self._lock:
            text = bytes(self._kept).decode("utf-8", errors="backslashreplace").strip()
        if self._thread.is_alive():
            return _noted(text, f"its stderr was still open after {wait_s:g} s")
        if self._error is not None:
            return _noted(text, f"its stderr could not be read to its end: {self._error}")
        return text


def _noted(text: str, note: str) -> str:
    """``text``, then ``note`` in parentheses."""
    return f"{text} ({note})" if text else f"({note})"
