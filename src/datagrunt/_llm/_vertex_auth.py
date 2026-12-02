"""Shared Google Cloud ADC / Vertex Express credential resolver for CLI subcommands (#529).

Zero vendor SDKs required: uses ``google.auth`` when installed in the user's
environment, otherwise falls back to the ``gcloud`` CLI found on absolute
``PATH`` directories (never ``shell=True``, never current working directory),
with in-memory token caching so subprocesses are not spawned per turn.
"""

from __future__ import annotations

import importlib
import os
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


def find_trusted_gcloud() -> str | None:
    """Locate ``gcloud`` only in absolute directories on ``PATH`` (never cwd)."""
    raw_path = os.environ.get("PATH", "")
    names = ("gcloud.cmd", "gcloud.exe", "gcloud") if os.name == "nt" else ("gcloud",)
    for entry in raw_path.split(os.pathsep):
        if not entry:
            continue
        dir_path = Path(entry)
        if not dir_path.is_absolute():
            continue
        for name in names:
            candidate = dir_path / name
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return str(candidate)
    return None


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
                creds.refresh(google_auth_requests.Request())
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
        for subcmd in (
            [gcloud_bin, "auth", "application-default", "print-access-token"],
            [gcloud_bin, "auth", "print-access-token"],
        ):
            try:
                proc = subprocess.run(
                    subcmd,
                    capture_output=True,
                    text=True,
                    timeout=_GCLOUD_TIMEOUT_S,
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
        now = time.monotonic()
        with lock:
            if cached_token is not None and now < cached_until:
                return cached_token
            tok = _fetch()
            cached_token = tok
            cached_until = now + _GCLOUD_TOKEN_TTL_S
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
