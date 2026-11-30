"""The [mcp] extra (#526): ``import datagrunt`` and ``import datagrunt.mcp`` never load MCP/web deps eagerly."""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap

import pytest

HINT = 'Install MCP support with: uv pip install "datagrunt[mcp]"'
HEAVY_PACKAGES = ("mcp", "starlette", "uvicorn", "duckdb", "polars", "pyarrow", "pydantic", "httpx")
LAZY_CALLABLES = ("create_server", "create_streamable_http_app", "run_server")
TIMEOUT_S = 120


def run_python(code: str) -> dict:
    completed = subprocess.run(
        [sys.executable, "-I", "-c", textwrap.dedent(code)],
        capture_output=True,
        text=True,
        timeout=TIMEOUT_S,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return json.loads(completed.stdout.strip().splitlines()[-1])


def test_import_datagrunt_and_datagrunt_mcp_load_no_heavy_or_mcp_modules() -> None:
    result = run_python(
        """
        import json, sys
        import datagrunt
        after_root = sorted(sys.modules)
        import datagrunt.mcp
        after_mcp = sorted(sys.modules)
        print(json.dumps({
            "root_has_mcp_pkg": "datagrunt.mcp" in after_root,
            "after_root": after_root,
            "after_mcp": after_mcp,
            "dir_mcp": dir(datagrunt.mcp),
            "all_mcp": datagrunt.mcp.__all__,
        }))
        """
    )

    assert result["root_has_mcp_pkg"] is False
    for mod_list in (result["after_root"], result["after_mcp"]):
        loaded_heavy = [
            name for name in mod_list if any(name == pkg or name.startswith(f"{pkg}.") for pkg in HEAVY_PACKAGES)
        ]
        assert loaded_heavy == []
    assert set(result["all_mcp"]) <= set(result["dir_mcp"])


def test_without_mcp_extra_import_succeeds_and_first_call_raises_install_hint() -> None:
    result = run_python(
        """
        import json, sys
        sys.modules["mcp"] = None
        import datagrunt.mcp
        from datagrunt.mcp import create_server, create_streamable_http_app, run_server

        outcomes = {}
        for name, fn in [
            ("create_server", create_server),
            ("create_streamable_http_app", create_streamable_http_app),
            ("run_server", run_server),
        ]:
            try:
                fn()
            except ImportError as exc:
                outcomes[name] = [str(exc), exc.name]
            else:
                outcomes[name] = None
        print(json.dumps(outcomes))
        """
    )

    for name in LAZY_CALLABLES:
        assert result[name] is not None
        message, mod_name = result[name]
        assert HINT in message
        assert name in message
        assert mod_name == "mcp"


def test_with_v1_mcp_missing_mcpserver_submodule_raises_clear_hint() -> None:
    result = run_python(
        """
        import json, sys
        sys.modules["mcp.server.mcpserver"] = None
        import datagrunt.mcp
        try:
            datagrunt.mcp.create_server()
        except ImportError as exc:
            print(json.dumps({"message": str(exc), "name": exc.name}))
        """
    )

    assert "mcp>=2.0.0" in result["message"]
    assert HINT in result["message"]
    assert result["name"] == "mcp"


def test_unknown_attribute_on_datagrunt_mcp_raises_attribute_error() -> None:
    import datagrunt.mcp

    assert "create_server" in dir(datagrunt.mcp)
    with pytest.raises(AttributeError, match="no attribute 'does_not_exist'"):
        getattr(datagrunt.mcp, "does_not_exist")


def test_extra_in_process_stand_in_and_cache_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    from datagrunt.mcp import _extra

    _extra._loaded.cache_clear()
    try:
        # Simulate missing mcp package in-process so coverage tracks stand-in generation.
        monkeypatch.setitem(sys.modules, "mcp", None)
        assert _extra.missing_extra() == ("mcp",)
        stand_in = _extra.load("create_server")
        with pytest.raises(ImportError, match="datagrunt\\[mcp\\]"):
            stand_in()

        # Simulate mcp installed, but v1 missing mcp.server.mcpserver.
        monkeypatch.delitem(sys.modules, "mcp", raising=False)
        monkeypatch.setitem(sys.modules, "mcp.server.mcpserver", None)
        stand_in_v1 = _extra.load("run_server")
        with pytest.raises(ImportError, match="mcp>=2.0.0"):
            stand_in_v1()
    finally:
        monkeypatch.undo()
        _extra._loaded.cache_clear()
