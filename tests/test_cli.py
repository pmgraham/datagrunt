"""Tests for the unified top-level ``datagrunt`` CLI dispatcher (#528)."""

from __future__ import annotations

import io
import subprocess
import sys

import pytest

from datagrunt import __version__
from datagrunt.cli import main


def test_top_level_cli_help_version_and_unknown_command() -> None:
    out = io.StringIO()
    err = io.StringIO()
    assert main(["--help"], stdout=out, stderr=err) == 0
    help_text = out.getvalue()
    for cmd in ("inspect", "sample", "query", "convert", "pdf", "rationalize", "mcp", "agent"):
        assert cmd in help_text

    out2 = io.StringIO()
    assert main(["--version"], stdout=out2, stderr=err) == 0
    assert __version__ in out2.getvalue()

    out3 = io.StringIO()
    assert main([], stdout=out3, stderr=err) == 0
    assert "usage: datagrunt" in out3.getvalue()

    err2 = io.StringIO()
    assert main(["bogus"], stdout=io.StringIO(), stderr=err2) == 2
    assert "unknown command 'bogus'" in err2.getvalue()


def test_top_level_cli_lazy_import_loads_zero_extras() -> None:
    code = (
        "import io, sys\n"
        "from datagrunt.cli import main\n"
        "rc = main(['--help'], stdout=io.StringIO(), stderr=io.StringIO())\n"
        "assert rc == 0\n"
        "forbidden = {'mcp', 'pydantic', 'httpx', 'httpx2', 'anyio', 'polars', 'duckdb', 'pypdfium2'}\n"
        "loaded = sorted(forbidden & set(sys.modules))\n"
        "assert not loaded, f'eagerly loaded: {loaded}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_top_level_cli_dispatches_agent_and_mcp_and_handles_missing_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called: list[list[str]] = []

    class _FakeMod:
        @staticmethod
        def main(argv: list[str], **_kwargs: object) -> int:
            called.append(argv)
            return 0

    import importlib

    real_import = importlib.import_module

    def _fake_import(name: str, package: str | None = None) -> object:
        if name == "datagrunt.agent.cli":
            return _FakeMod
        if name == "datagrunt.mcp.cli":
            raise ModuleNotFoundError("No module named 'mcp'", name="mcp")
        return real_import(name, package)

    monkeypatch.setattr(importlib, "import_module", _fake_import)
    assert main(["agent", "--version"], stdout=io.StringIO(), stderr=io.StringIO()) == 0
    assert called == [["--version"]]

    err = io.StringIO()
    assert main(["mcp", "--help"], stdout=io.StringIO(), stderr=err) == 2
    assert 'uv pip install "datagrunt[mcp]"' in err.getvalue()
