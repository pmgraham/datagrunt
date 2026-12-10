"""Shared Google Cloud ADC / Vertex Express credential resolver for CLI subcommands (#529).

Zero vendor SDKs required: uses ``google.auth`` when installed in the user's
environment, otherwise falls back to the ``gcloud`` CLI found on absolute
``PATH`` directories (never ``shell=True``, never current working directory),
with in-memory token caching so subprocesses are not spawned per turn.
"""

from __future__ import annotations

import importlib
import inspect
import os
import stat
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

from datagrunt._llm import GoogleCloudAuth, GoogleCloudTarget, api_key_from_env

__all__ = [
    "build_vertex_auth",
    "build_vertex_target",
    "find_trusted_gcloud",
]

_VERTEX_EXPRESS_KEY_ENVS = ("GOOGLE_CLOUD_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY")
# Cap gcloud CLI token caching at 5 minutes so near-expiry cached tokens never linger.
_GCLOUD_TOKEN_TTL_S = 5 * 60.0
_GCLOUD_TIMEOUT_S = 15.0
_GOOGLE_AUTH_TIMEOUT_S = 15.0

_GCLOUD_ENV_ALLOWLIST = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "TEMP",
        "TMP",
        "LANG",
        "SYSTEMROOT",
        "COMSPEC",
        "APPDATA",
        "LOCALAPPDATA",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "CLOUDSDK_CONFIG",
        "CLOUDSDK_CORE_PROJECT",
        "CLOUDSDK_CORE_ACCOUNT",
        "CLOUDSDK_AUTH_ACCESS_TOKEN_FILE",
        "GCE_METADATA_HOST",
        "GCE_METADATA_ROOT",
        "NO_PROXY",
        "no_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
    }
)


def _is_world_writable(path: Path) -> bool:
    """Whether ``path`` is world-writable on POSIX (fail closed on stat error)."""
    if os.name != "posix":
        return False
    try:
        st = os.stat(path)
    except OSError:
        return True
    return bool(stat.S_IMODE(st.st_mode) & stat.S_IWOTH)


def _gcloud_env() -> dict[str, str]:
    """Return a minimal allowlisted environment for ``gcloud`` (strips code-injection and secret vars)."""
    return {k: v for k, v in os.environ.items() if k in _GCLOUD_ENV_ALLOWLIST or k.startswith("LC_")}


def find_trusted_gcloud() -> str | None:
    """Locate ``gcloud`` only in absolute, non-world-writable directories on ``PATH`` (never cwd)."""
    raw_path = os.environ.get("PATH", "")
    names = ("gcloud.cmd", "gcloud.exe", "gcloud") if os.name == "nt" else ("gcloud",)
    for entry in raw_path.split(os.pathsep):
        if not entry:
            continue
        dir_path = Path(entry)
        if not dir_path.is_absolute() or _is_world_writable(dir_path):
            continue
        for name in names:
            candidate = dir_path / name
            if not candidate.is_file() or not os.access(candidate, os.X_OK):
                continue
            if _is_world_writable(candidate):
                continue
            if os.name == "posix" and candidate.is_symlink():
                try:
                    resolved = candidate.resolve(strict=True)
                except OSError:
                    continue
                if _is_world_writable(resolved) or _is_world_writable(resolved.parent):
                    continue
            return str(candidate)
    return None


def _build_bounded_google_auth_request(google_auth_requests: Any) -> Any:
    """Build a ``google.auth.transport.requests.Request`` backed by a timeout-bounded ``requests.Session``."""
    request_cls = google_auth_requests.Request
    accepts_session = False
    try:
        params = inspect.signature(request_cls).parameters
        accepts_session = "session" in params or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    except (TypeError, ValueError):
        accepts_session = False
    if accepts_session:
        try:
            requests_mod = importlib.import_module("requests")
        except ImportError:
            requests_mod = None
        if requests_mod is not None and hasattr(requests_mod, "Session"):
            base_session = requests_mod.Session

            class _BoundedSession(base_session):  # type: ignore[valid-type, misc]
                def request(self, method: Any, url: Any, *args: Any, **kwargs: Any) -> Any:
                    if kwargs.get("timeout") is None:
                        kwargs["timeout"] = _GOOGLE_AUTH_TIMEOUT_S
                    return super().request(method, url, *args, **kwargs)

            return request_cls(session=_BoundedSession())
    return request_cls()


def _build_google_auth_token_source() -> Any | None:
    """Return a refreshing token callable backed by ``google.auth`` if installed and ADC is configured."""
    try:
        google_auth = importlib.import_module("google.auth")
        google_auth_requests = importlib.import_module("google.auth.transport.requests")
    except ImportError:
        return None

    try:
        creds, _proj = google_auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    except Exception:  # noqa: BLE001 - fall through to gcloud when google-auth ADC is unconfigured
        return None

    lock = threading.Lock()

    def _token() -> str:
        with lock:
            if not creds.valid or not creds.token:
                creds.refresh(_build_bounded_google_auth_request(google_auth_requests))
            if not creds.token:
                raise RuntimeError("google.auth returned an empty access token")
            return str(creds.token)

    return _token


def _build_gcloud_cli_token_source(gcloud_bin: str) -> Any:
    """Return a short-TTL cached token callable backed by ``gcloud auth ... print-access-token``."""
    lock = threading.Lock()
    cached_token: str | None = None
    cached_until = 0.0

    def _fetch() -> str:
        env = _gcloud_env()
        for subcmd in (
            [gcloud_bin, "auth", "application-default", "print-access-token"],
            [gcloud_bin, "auth", "print-access-token"],
        ):
            try:
                proc = subprocess.run(
                    subcmd,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=_GCLOUD_TIMEOUT_S,
                    env=env,
                    check=False,
                )
            except (subprocess.TimeoutExpired, OSError):
                continue
            tok = proc.stdout.strip()
            if proc.returncode == 0 and tok:
                return tok
        raise RuntimeError(
            "Could not obtain a Google Cloud access token via gcloud. "
            "Run 'gcloud auth application-default login' or install 'google-auth'."
        )

    def _token() -> str:
        nonlocal cached_token, cached_until
        with lock:
            now = time.monotonic()
            if cached_token is not None and now < cached_until:
                return cached_token
            tok = _fetch()
            cached_token = tok
            cached_until = time.monotonic() + _GCLOUD_TOKEN_TTL_S
            return tok

    return _token


def build_vertex_target(*, project: str | None, location: str | None, express: bool) -> GoogleCloudTarget:
    """Build a :class:`GoogleCloudTarget` from CLI flags."""
    if express:
        if project:
            raise ValueError("Specify either --vertex-project or --vertex-express, not both.")
        return GoogleCloudTarget.express()
    if not project or not project.strip():
        raise ValueError("--vertex-project is required for Vertex AI unless --vertex-express is set.")
    loc = (location or "global").strip() or "global"
    return GoogleCloudTarget(project=project.strip(), location=loc)


def build_vertex_auth(*, express: bool) -> GoogleCloudAuth:
    """Resolve Vertex AI credentials without requiring any vendor SDK."""
    if express:
        for var in _VERTEX_EXPRESS_KEY_ENVS:
            secret = api_key_from_env(var)
            if secret is not None:
                return GoogleCloudAuth(api_key=secret)
        raise ValueError(
            "Vertex Express requires an API key in GOOGLE_CLOUD_API_KEY, GEMINI_API_KEY, or GOOGLE_API_KEY."
        )

    token_source = _build_google_auth_token_source()
    if token_source is not None:
        return GoogleCloudAuth(token=token_source)

    gcloud_bin = find_trusted_gcloud()
    if gcloud_bin is None:
        raise ValueError(
            "Vertex AI OAuth credentials require either the 'google-auth' library or 'gcloud' on PATH. "
            "Alternatively, pass --vertex-express with GOOGLE_CLOUD_API_KEY."
        )
    return GoogleCloudAuth(token=_build_gcloud_cli_token_source(gcloud_bin))
