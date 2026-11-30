"""Unit and security tests for MCPServerConfig, HTTPSettings, and PathSandbox."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from datagrunt.mcp.config import HTTPSettings, MCPServerConfig, is_loopback_host
from datagrunt.mcp.exceptions import ConfigurationError, PathAccessError, WriteDisabledError
from datagrunt.mcp.sandbox import PathSandbox, detect_format


class TestHTTPSettings:
    def test_defaults_are_loopback_and_safe(self) -> None:
        settings = HTTPSettings()
        assert settings.host == "127.0.0.1"
        assert settings.port == 8000
        assert settings.path == "/mcp"
        assert settings.auth_token is None
        settings.validate_for_hosting()

    @pytest.mark.parametrize(
        ("host", "expected"),
        [
            ("127.0.0.1", True),
            ("127.0.0.2", True),
            ("localhost", True),
            ("LOCALHOST", True),
            ("::1", True),
            ("[::1]", True),
            ("0.0.0.0", False),
            ("::", False),
            ("192.168.1.10", False),
            ("mcp.example.com", False),
        ],
    )
    def test_is_loopback_host(self, host: str, expected: bool) -> None:
        assert is_loopback_host(host) is expected

    def test_non_loopback_without_auth_fails_closed(self) -> None:
        settings = HTTPSettings(host="0.0.0.0")
        with pytest.raises(ConfigurationError, match="non-loopback"):
            settings.validate_for_hosting()

    def test_non_loopback_allowed_with_token_or_explicit_opt_in(self) -> None:
        HTTPSettings(host="0.0.0.0", auth_token="secret-token-value").validate_for_hosting()
        HTTPSettings(host="0.0.0.0", allow_insecure_no_auth=True).validate_for_hosting()

    def test_auth_token_never_appears_in_repr(self, tmp_path: Path) -> None:
        secret = "super-secret-bearer-token-12345"
        http = HTTPSettings(auth_token=secret)
        cfg = MCPServerConfig(roots=(tmp_path,), http=http)
        assert secret not in repr(http)
        assert secret not in repr(cfg)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"host": "   "},
            {"host": "127.0.0.1\x00"},
            {"port": 0},
            {"port": 70000},
            {"port": True},
            {"path": "mcp"},
            {"path": "/mcp bad"},
            {"auth_token": "   "},
            {"auth_token": "short"},
            {"auth_token": "bad\ntoken-that-is-long-enough"},
            {"allow_insecure_no_auth": "yes"},
            {"stateless_http": 1},
            {"json_response": 0},
            {"rate_limit_rpm": -1},
            {"max_request_body_bytes": 100},
        ],
    )
    def test_invalid_http_settings_rejected(self, kwargs: dict) -> None:
        with pytest.raises(ConfigurationError):
            HTTPSettings(**kwargs)


class TestMCPServerConfig:
    def test_default_roots_uses_cwd_and_deduplicates(self, tmp_path: Path) -> None:
        cfg_default = MCPServerConfig()
        assert cfg_default.roots == (Path.cwd().resolve(),)
        assert cfg_default.write_roots == ()

        cfg_dup = MCPServerConfig(roots=(tmp_path, tmp_path))
        assert cfg_dup.roots == (tmp_path.resolve(),)

    def test_write_roots_respect_allow_writes_and_output_dir(self, tmp_path: Path) -> None:
        data_dir = tmp_path / "data"
        out_dir = tmp_path / "out"
        data_dir.mkdir()
        out_dir.mkdir()

        ro = MCPServerConfig(roots=(data_dir,), allow_writes=False, output_dir=out_dir)
        assert ro.write_roots == ()

        rw_same = MCPServerConfig(roots=(data_dir,), allow_writes=True)
        assert rw_same.write_roots == (data_dir.resolve(),)

        rw_out = MCPServerConfig(roots=(data_dir,), allow_writes=True, output_dir=out_dir)
        assert rw_out.write_roots == (out_dir.resolve(),)

    def test_invalid_configs_rejected(self, tmp_path: Path) -> None:
        f = tmp_path / "file.csv"
        f.write_text("a\n1\n")

        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(tmp_path / "missing",))
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(f,))
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=("bad\x00path",))  # type: ignore[arg-type]
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(123,))  # type: ignore[arg-type]
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(tmp_path,), max_rows=0)
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(tmp_path,), max_chars=50)
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(tmp_path,), max_sql_memory="unlimited")
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(tmp_path,), sql_timeout_s=0)
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(tmp_path,), max_concurrent_tools=0)
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(tmp_path,), pdf_workers=0)
        with pytest.raises(ConfigurationError):
            MCPServerConfig(roots=(tmp_path,), http="bad")  # type: ignore[arg-type]


class TestPathSandbox:
    def test_resolve_read_allows_in_root_and_blocks_escapes(self, tmp_path: Path) -> None:
        root = tmp_path / "sandbox"
        sibling = tmp_path / "sandbox-evil"
        root.mkdir()
        sibling.mkdir()

        good = root / "sales.csv"
        good.write_text("a,b\n1,2\n")
        evil = sibling / "secret.csv"
        evil.write_text("secret\n1\n")

        escape_link = root / "link_out.csv"
        escape_link.symlink_to(evil)

        sandbox = PathSandbox(MCPServerConfig(roots=(root,)))

        assert sandbox.resolve_read("sales.csv") == good.resolve()
        assert sandbox.resolve_read(str(good)) == good.resolve()
        assert sandbox.display_path(good.resolve()) == "sales.csv"
        assert sandbox.display_path(root.resolve()) == "."

        # Traversal, sibling-prefix, and symlink escape must all fail closed.
        with pytest.raises(PathAccessError):
            sandbox.resolve_read("../sandbox-evil/secret.csv")
        with pytest.raises(PathAccessError):
            sandbox.resolve_read(str(evil))
        with pytest.raises(PathAccessError):
            sandbox.resolve_read("link_out.csv")
        with pytest.raises(PathAccessError):
            sandbox.resolve_read("sales.csv\x00.txt")
        with pytest.raises(PathAccessError):
            sandbox.resolve_read("   ")
        with pytest.raises(PathAccessError):
            sandbox.resolve_read(123)  # type: ignore[arg-type]
        with pytest.raises(PathAccessError):
            sandbox.resolve_read(".")  # directory not allowed unless allow_dir=True

        assert sandbox.resolve_read(".", allow_dir=True) == root.resolve()

    def test_resolve_read_rejects_fifo_and_oversized_file(self, tmp_path: Path) -> None:
        fifo = tmp_path / "pipe.csv"
        os.mkfifo(fifo)
        big = tmp_path / "big.csv"
        big.write_bytes(b"a" * 2048)

        sandbox = PathSandbox(MCPServerConfig(roots=(tmp_path,), max_file_bytes=1024))
        with pytest.raises(PathAccessError, match="special file"):
            sandbox.resolve_read("pipe.csv")
        resolved_big = sandbox.resolve_read("big.csv")
        with pytest.raises(PathAccessError, match="max_file_bytes"):
            sandbox.check_file_size(resolved_big)

    def test_multi_root_resolution_and_ambiguity(self, tmp_path: Path) -> None:
        r1 = tmp_path / "r1"
        r2 = tmp_path / "r2"
        r1.mkdir()
        r2.mkdir()
        (r1 / "only1.csv").write_text("a\n1\n")
        (r1 / "shared.csv").write_text("a\n1\n")
        (r2 / "shared.csv").write_text("a\n2\n")

        sandbox = PathSandbox(MCPServerConfig(roots=(r1, r2)))
        assert sandbox.resolve_read("only1.csv") == (r1 / "only1.csv").resolve()
        assert sandbox.display_path((r1 / "only1.csv").resolve()) == str((r1 / "only1.csv").resolve())
        with pytest.raises(PathAccessError, match="ambiguous"):
            sandbox.resolve_read("shared.csv")
        with pytest.raises(PathAccessError, match="not found"):
            sandbox.resolve_read("nope.csv")
        assert sandbox.resolve_read(str(r2 / "shared.csv")) == (r2 / "shared.csv").resolve()

    def test_resolve_write_security_guards(self, tmp_path: Path) -> None:
        data_dir = tmp_path / "data"
        out_dir = tmp_path / "out"
        outside = tmp_path / "outside"
        data_dir.mkdir()
        out_dir.mkdir()
        outside.mkdir()

        # Disabled by default.
        ro = PathSandbox(MCPServerConfig(roots=(data_dir,)))
        with pytest.raises(WriteDisabledError):
            ro.resolve_write("export.parquet")

        # Enabled with dedicated output_dir: writes confined strictly to out_dir.
        rw = PathSandbox(MCPServerConfig(roots=(data_dir,), allow_writes=True, output_dir=out_dir))
        assert rw.resolve_write("sub/result.parquet") == (out_dir / "sub" / "result.parquet").resolve()
        with pytest.raises(PathAccessError):
            rw.resolve_write(str(data_dir / "escape.parquet"))
        with pytest.raises(PathAccessError):
            rw.resolve_write("../outside/escape.parquet")

        # Symlink target and symlinked parent directory escaping out_dir must be refused.
        evil_target = outside / "pwn.csv"
        evil_target.write_text("x\n")
        sym_file = out_dir / "sym.csv"
        sym_file.symlink_to(evil_target)
        with pytest.raises(PathAccessError, match="symlink"):
            rw.resolve_write("sym.csv")

        sym_dir = out_dir / "escape_dir"
        sym_dir.symlink_to(outside)
        with pytest.raises(PathAccessError):
            rw.resolve_write("escape_dir/new.csv")

        broken_sym = out_dir / "broken_dir"
        broken_sym.symlink_to(outside / "does_not_exist")
        with pytest.raises(PathAccessError):
            rw.resolve_write("broken_dir/new.csv")

        # Existing file vs directory collision checks & overwrite protection.
        existing_dir = out_dir / "existing_dir"
        existing_dir.mkdir()
        existing_file = out_dir / "existing_file.csv"
        existing_file.write_text("x\n")
        with pytest.raises(PathAccessError, match="existing directory"):
            rw.resolve_write("existing_dir", expect_dir=False)
        with pytest.raises(PathAccessError, match="existing file"):
            rw.resolve_write("existing_file.csv", expect_dir=True)
        with pytest.raises(PathAccessError, match="already exists"):
            rw.resolve_write("existing_file.csv", overwrite=False)
        assert rw.resolve_write("existing_file.csv", overwrite=True) == existing_file.resolve()
        assert rw.resolve_write("existing_dir", expect_dir=True, overwrite=True) == existing_dir.resolve()

        # Dot-prefixed paths, disallowed suffixes, and source-file clobbering must fail closed.
        with pytest.raises(PathAccessError, match="dot-prefixed"):
            rw.resolve_write(".envrc")
        with pytest.raises(PathAccessError, match="dot-prefixed"):
            rw.resolve_write(".github/workflows/pwn.yml")
        with pytest.raises(PathAccessError, match="must end with"):
            rw.resolve_write("conftest.py", allowed_suffixes=frozenset({".csv"}))
        with pytest.raises(PathAccessError, match="source input file"):
            rw.resolve_write("existing_file.csv", overwrite=True, forbid_same_as=existing_file)

        # Multi write roots require absolute output path.
        rw_multi = PathSandbox(MCPServerConfig(roots=(data_dir, out_dir), allow_writes=True))
        with pytest.raises(PathAccessError, match="ambiguous"):
            rw_multi.resolve_write("relative.csv")

    def test_list_files_discovery_filtering_and_symlink_isolation(self, tmp_path: Path) -> None:
        root = tmp_path / "root"
        outside = tmp_path / "outside"
        sub = root / "nested"
        bundle = root / "report_bundle"
        root.mkdir()
        outside.mkdir()
        sub.mkdir()
        bundle.mkdir()

        (root / "a.csv").write_text("k,v\n1,2\n")
        (root / "ignore.txt").write_text("nope")
        (sub / "b.parquet").write_bytes(b"PAR1")
        (bundle / "manifest.json").write_text("{}")
        (outside / "secret.csv").write_text("s\n1\n")
        (root / "escape.csv").symlink_to(outside / "secret.csv")

        sandbox = PathSandbox(MCPServerConfig(roots=(root,)))
        flat = sandbox.list_files()
        assert [f["path"] for f in flat["files"]] == ["a.csv", "report_bundle"]
        assert [f["format"] for f in flat["files"]] == ["csv", "pdf_bundle"]
        assert flat["truncated"] is False

        rec = sandbox.list_files(recursive=True)
        assert [f["path"] for f in rec["files"]] == ["a.csv", "nested/b.parquet", "report_bundle"]

        filtered = sandbox.list_files(recursive=True, glob_pattern="*.parquet")
        assert [f["path"] for f in filtered["files"]] == ["nested/b.parquet"]

        limited = sandbox.list_files(recursive=True, limit=1)
        assert limited["count"] == 1
        assert limited["truncated"] is True

        with pytest.raises(ValueError):
            sandbox.list_files(limit=0)
        with pytest.raises(ValueError):
            sandbox.list_files(recursive="yes")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            sandbox.list_files(glob_pattern="a\x00b")
        with pytest.raises(PathAccessError):
            sandbox.list_files(directory="a.csv")

    def test_detect_format_variants(self, tmp_path: Path) -> None:
        assert detect_format(tmp_path) is None
        for name, expected in [
            ("x.csv", "csv"),
            ("x.TSV", "csv"),
            ("x.xlsx", "excel"),
            ("x.parquet", "parquet"),
            ("x.pdf", "pdf"),
            ("manifest.json", None),
            ("x.txt", None),
        ]:
            p = tmp_path / name
            p.write_bytes(b"x")
            assert detect_format(p) == expected
