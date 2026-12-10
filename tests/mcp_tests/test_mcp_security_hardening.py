"""Security hardening regression tests for MCP sandbox, SQL guard, HTTP hosting, and Excel ZIP budgets."""

from __future__ import annotations

import asyncio
import logging
import struct
import zipfile
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pytest
import xlsxwriter

from datagrunt.mcp import tools
from datagrunt.mcp.cli import build_parser, config_from_args
from datagrunt.mcp.config import MAX_ALLOWED_OFFSET, HTTPSettings, MCPServerConfig
from datagrunt.mcp.exceptions import ConfigurationError, PathAccessError, UnsafeSQLError
from datagrunt.mcp.http_security import (
    RateLimitMiddleware,
    _extract_client_bucket,
    _parse_trusted_proxies,
    wrap_http_security,
)
from datagrunt.mcp.sandbox import PathSandbox
from datagrunt.mcp.server import _build_transport_security, _host_pattern_is_loopback, create_streamable_http_app
from datagrunt.mcp.sql_guard import execute_readonly_sql


def _normalize_error_without_path(err: Exception, raw_path: str) -> str:
    return str(err).replace(repr(raw_path), "<PATH>")


class TestMCPSandboxExistenceOracle:
    """MCP-M1: out-of-root paths must produce uniform errors regardless of host existence."""

    def test_single_root_out_of_root_existing_vs_missing_uniform_error(self, tmp_path: Path) -> None:
        root = tmp_path / "root"
        outside = tmp_path / "outside"
        root.mkdir()
        outside.mkdir()
        secret = outside / "exists.csv"
        secret.write_text("k\n1\n", encoding="utf-8")
        missing = outside / "does_not_exist.csv"

        # Symlinks inside root pointing outside (one valid, one broken)
        link_exists = root / "link_exists.csv"
        link_exists.symlink_to(secret)
        link_missing = root / "link_missing.csv"
        link_missing.symlink_to(missing)

        sandbox = PathSandbox(MCPServerConfig(roots=(root,)))

        cases = [
            str(secret),
            str(missing),
            "../outside/exists.csv",
            "../outside/does_not_exist.csv",
            "link_exists.csv",
            "link_missing.csv",
        ]
        normalized_messages: set[str] = set()
        for raw in cases:
            with pytest.raises(PathAccessError) as exc_info:
                sandbox.resolve_read(raw)
            normalized_messages.add(_normalize_error_without_path(exc_info.value, raw))

        assert len(normalized_messages) == 1, f"Existence oracle detected: {normalized_messages}"

    def test_multi_root_traversal_existing_vs_missing_uniform_error(self, tmp_path: Path) -> None:
        r1 = tmp_path / "r1"
        r2 = tmp_path / "r2"
        outside = tmp_path / "outside"
        r1.mkdir()
        r2.mkdir()
        outside.mkdir()
        secret = outside / "exists.csv"
        secret.write_text("k\n1\n", encoding="utf-8")

        sandbox = PathSandbox(MCPServerConfig(roots=(r1, r2)))

        with pytest.raises(PathAccessError) as exc_exists:
            sandbox.resolve_read("../outside/exists.csv")
        with pytest.raises(PathAccessError) as exc_missing:
            sandbox.resolve_read("../outside/does_not_exist.csv")

        msg_exists = _normalize_error_without_path(exc_exists.value, "../outside/exists.csv")
        msg_missing = _normalize_error_without_path(exc_missing.value, "../outside/does_not_exist.csv")
        assert msg_exists == msg_missing
        assert "ambiguous" not in msg_exists.lower()


class TestMCPSQLGuardAndOffsetHardening:
    """MCP-M2: SQL response byte cap, read_sample offset cap, and max_memory validation."""

    def test_execute_readonly_sql_rejects_oversized_single_row_amplification(self) -> None:
        table = pa.table({"x": [1]})
        with pytest.raises(UnsafeSQLError, match="max_result_bytes"):
            execute_readonly_sql(
                "tbl_x",
                table,
                "SELECT repeat('x', 50000) AS big",
                max_rows=10,
                max_result_bytes=4096,
            )

    def test_execute_readonly_sql_truncates_multi_row_result_at_byte_cap(self) -> None:
        table = pa.table({"id": list(range(50)), "payload": ["A" * 200 for _ in range(50)]})
        res = execute_readonly_sql(
            "tbl_wide",
            table,
            "SELECT id, payload FROM data ORDER BY id",
            max_rows=50,
            max_result_bytes=1024,
        )
        assert res["truncated"] is True
        assert 1 <= res["row_count"] < 50

        # Multi-row query where row 2 has a giant single cell truncates cleanly after row 1.
        mixed = pa.table({"id": [1, 2], "payload": ["small", "X" * 10_000]})
        res_mixed = execute_readonly_sql(
            "tbl_mixed",
            mixed,
            "SELECT id, payload FROM data ORDER BY id",
            max_rows=10,
            max_result_bytes=1024,
        )
        assert res_mixed["truncated"] is True
        assert res_mixed["rows"] == [{"id": 1, "payload": "small"}]

        with pytest.raises(ValueError, match="max_result_bytes"):
            execute_readonly_sql("tbl_mixed", mixed, "SELECT 1", max_rows=5, max_result_bytes=0)
        with pytest.raises(ValueError, match="timeout_s"):
            execute_readonly_sql("tbl_mixed", mixed, "SELECT 1", max_rows=5, timeout_s=0)

    @pytest.mark.parametrize(
        "bad_memory",
        [
            "512MB'; SET enable_external_access=true; --",
            "0MB",
            "unlimited",
            "512TB",
            "512MB\x00",
            123,
        ],
    )
    def test_execute_readonly_sql_validates_max_memory_directly(self, bad_memory: Any) -> None:
        table = pa.table({"x": [1]})
        with pytest.raises(ValueError, match="max_memory"):
            execute_readonly_sql("tbl_x", table, "SELECT * FROM data", max_rows=5, max_memory=bad_memory)

    def test_read_sample_caps_excessive_offset(self, tmp_path: Path) -> None:
        csv_path = tmp_path / "small.csv"
        csv_path.write_text("a\n1\n2\n", encoding="utf-8")
        cfg = MCPServerConfig(roots=(tmp_path,))
        sb = PathSandbox(cfg)

        with pytest.raises(ValueError, match="offset"):
            tools.read_sample(cfg, sb, "small.csv", n_rows=5, offset=MAX_ALLOWED_OFFSET + 1)

        with pytest.raises(ValueError, match="offset"):
            tools.read_sample(cfg, sb, "small.csv", n_rows=5, offset=10**18)

    def test_query_file_enforces_config_max_sql_result_bytes(self, tmp_path: Path) -> None:
        csv_path = tmp_path / "small.csv"
        csv_path.write_text("a\n1\n", encoding="utf-8")
        cfg = MCPServerConfig(roots=(tmp_path,), max_sql_result_bytes=2048)
        sb = PathSandbox(cfg)

        with pytest.raises(UnsafeSQLError, match="max_result_bytes"):
            tools.query_file(cfg, sb, "small.csv", "SELECT repeat('z', 20000) AS bomb")


class TestMCPHTTPSecurityHardening:
    """MCP-M3: https-only derived origins, non-loopback host check, trusted proxy rate limiting."""

    def test_non_loopback_allowed_hosts_derive_https_origins_only(self) -> None:
        http_cfg = HTTPSettings(
            host="0.0.0.0",
            auth_token="strong-secret-token-12345",
            allowed_hosts=("mcp.example.com", "127.0.0.1:*"),
        )
        sec = _build_transport_security(http_cfg)
        assert sec is not None
        assert "https://mcp.example.com" in sec.allowed_origins
        assert "http://mcp.example.com" not in sec.allowed_origins
        # Loopback host patterns still allow both http and https for local tooling
        assert "http://127.0.0.1:*" in sec.allowed_origins
        assert "https://127.0.0.1:*" in sec.allowed_origins

        assert _host_pattern_is_loopback("[::1]:*") is True
        assert _host_pattern_is_loopback("[::1") is False
        assert _host_pattern_is_loopback("localhost") is True
        assert _host_pattern_is_loopback("mcp.example.com:8443") is False

    def test_non_loopback_without_allowed_hosts_fails_closed_unless_opted_in(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        cfg_strict = MCPServerConfig(
            roots=(tmp_path,),
            http=HTTPSettings(host="0.0.0.0", auth_token="strong-secret-token-12345"),
        )
        with pytest.raises(ConfigurationError, match="allowed_hosts"):
            create_streamable_http_app(cfg_strict)

        cfg_optin = MCPServerConfig(
            roots=(tmp_path,),
            http=HTTPSettings(
                host="0.0.0.0",
                auth_token="strong-secret-token-12345",
                allow_unrestricted_hosts=True,
            ),
        )
        with caplog.at_level(logging.WARNING, logger="datagrunt.mcp.server"):
            app = create_streamable_http_app(cfg_optin)
        assert app is not None
        assert any("DNS" in rec.message or "allowed_hosts" in rec.message for rec in caplog.records)

    def test_trusted_proxy_config_validation_and_cli_parsing(self, tmp_path: Path) -> None:
        # trust_proxy_headers=True without trusted_proxies must fail closed
        with pytest.raises(ConfigurationError, match="trusted_proxies"):
            HTTPSettings(trust_proxy_headers=True)

        # Invalid CIDR/IP rejected
        with pytest.raises(ConfigurationError, match="trusted_proxies"):
            HTTPSettings(trust_proxy_headers=True, trusted_proxies=("not-an-ip",))

        env = {
            "DATAGRUNT_MCP_ROOTS": str(tmp_path),
            "DATAGRUNT_MCP_TRUST_PROXY_HEADERS": "true",
            "DATAGRUNT_MCP_TRUSTED_PROXIES": "10.0.0.0/8,127.0.0.1",
            "DATAGRUNT_MCP_ALLOW_UNRESTRICTED_HOSTS": "true",
        }
        parser = build_parser(env)
        args = parser.parse_args([])
        cfg, _, _ = config_from_args(args, env)
        assert cfg.http.trust_proxy_headers is True
        assert cfg.http.trusted_proxies == ("10.0.0.0/8", "127.0.0.1")
        assert cfg.http.allow_unrestricted_hosts is True

    def test_rate_limit_middleware_trusted_proxy_xff_isolation_and_anti_spoof(self) -> None:
        now = [100.0]

        async def ok_app(scope: Any, receive: Any, send: Any) -> None:
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        with pytest.raises(ValueError, match="trusted_proxies"):
            RateLimitMiddleware(ok_app, requests_per_minute=2, trust_proxy_headers=True)

        app = wrap_http_security(
            ok_app,
            rate_limit_rpm=2,
            clock=lambda: now[0],
            trust_proxy_headers=True,
            trusted_proxies=("10.0.0.0/8",),
        )

        async def call(client_ip: str, xff: str | None = None) -> int:
            sent: list[dict[str, Any]] = []
            headers: list[tuple[bytes, bytes]] = []
            if xff is not None:
                headers.append((b"x-forwarded-for", xff.encode("ascii")))

            async def recv() -> dict[str, Any]:
                return {"type": "http.request", "body": b""}

            async def snd(m: dict[str, Any]) -> None:
                sent.append(m)

            scope: dict[str, Any] = {
                "type": "http",
                "method": "GET",
                "path": "/mcp",
                "headers": headers,
                "client": (client_ip, 50000),
            }
            await app(scope, recv, snd)
            return int(sent[0]["status"])

        async def scenario() -> None:
            # 1. Two distinct users behind trusted proxy 10.0.0.5 get independent buckets.
            assert await call("10.0.0.5", "198.51.100.1") == 200
            assert await call("10.0.0.5", "198.51.100.1") == 200
            assert await call("10.0.0.5", "198.51.100.1") == 429
            # User 2 is unaffected!
            assert await call("10.0.0.5", "198.51.100.2") == 200

            # 2. Attacker spoofing leftmost XFF behind trusted proxy cannot evade bucket:
            # right-to-left walk picks real client 198.51.100.1 appended by trusted proxy.
            assert await call("10.0.0.5", "1.1.1.1, 198.51.100.1") == 429
            assert await call("10.0.0.5", "garbage, 198.51.100.1") == 429

            # 3. Multi-hop trusted proxies (10.0.0.1 -> 10.0.0.5) are skipped right-to-left.
            assert await call("10.0.0.5", "198.51.100.1, 10.0.0.1") == 429

            # 4. Untrusted direct peer CANNOT spoof X-Forwarded-For.
            assert await call("203.0.113.9", "1.2.3.4") == 200
            assert await call("203.0.113.9", "5.6.7.8") == 200
            assert await call("203.0.113.9", "9.9.9.9") == 429

        asyncio.run(scenario())

        # Direct edge cases for _extract_client_bucket (IPv4-mapped IPv6, missing/malformed XFF, no client).
        nets = _parse_trusted_proxies(("10.0.0.0/8", ""))
        assert _extract_client_bucket({"client": None}, trust_proxy_headers=True, trusted_networks=nets) == "unknown"
        assert (
            _extract_client_bucket({"client": ("not-an-ip", 1)}, trust_proxy_headers=True, trusted_networks=nets)
            == "not-an-ip"
        )
        assert (
            _extract_client_bucket({"client": ("::ffff:10.0.0.1", 1)}, trust_proxy_headers=True, trusted_networks=nets)
            == "10.0.0.1"
        )
        assert (
            _extract_client_bucket(
                {"client": ("10.0.0.1", 1), "headers": [(b"x-forwarded-for", b"10.0.0.2, 10.0.0.3")]},
                trust_proxy_headers=True,
                trusted_networks=nets,
            )
            == "10.0.0.2"
        )
        assert (
            _extract_client_bucket(
                {"client": ("10.0.0.1", 1), "headers": [(b"x-forwarded-for", b"bad-ip")]},
                trust_proxy_headers=True,
                trusted_networks=nets,
            )
            == "10.0.0.1"
        )
        assert (
            _extract_client_bucket(
                {"client": ("10.0.0.1", 1), "headers": [(b"x-forwarded-for", b"[2001:db8::5]")]},
                trust_proxy_headers=True,
                trusted_networks=nets,
            )
            == "2001:db8::/64"
        )


def _create_spoofed_zip(path: Path, payload: bytes, spoofed_uncompressed_size: int = 10) -> None:
    """Create a valid deflate ZIP whose Central Directory and local file header spoof file_size."""
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/worksheets/sheet1.bin", payload)

    raw = bytearray(path.read_bytes())
    real_size_bytes = struct.pack("<I", len(payload))
    spoof_bytes = struct.pack("<I", spoofed_uncompressed_size)
    # Replace the uncompressed-size field in both Local File Header (offset 22) and Central Directory.
    local_idx = raw.find(real_size_bytes, 18, 30)
    assert local_idx != -1
    raw[local_idx : local_idx + 4] = spoof_bytes

    cd_sig = raw.find(b"PK\x01\x02")
    assert cd_sig != -1
    # In Central Directory header, uncompressed size is at offset +24
    assert raw[cd_sig + 24 : cd_sig + 28] == real_size_bytes
    raw[cd_sig + 24 : cd_sig + 28] = spoof_bytes
    path.write_bytes(bytes(raw))


class TestMCPExcelZipBudgetHardening:
    """IO-H3 (MCP part): .xlsb coverage + spoofed ZIP file_size header & ratio defense."""

    def test_xlsb_included_in_uncompressed_budget_check(self, tmp_path: Path) -> None:
        xlsb = tmp_path / "bomb.xlsb"
        with zipfile.ZipFile(xlsb, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("xl/worksheets/sheet1.bin", b"A" * 50_000)

        cfg = MCPServerConfig(roots=(tmp_path,), max_file_bytes=4096)
        with pytest.raises(PathAccessError, match="Uncompressed Excel archive size"):
            tools._check_uncompressed_budget(xlsb, "excel", cfg)

    @pytest.mark.parametrize("suffix", [".xlsx", ".xlsb"])
    def test_spoofed_zip_file_size_header_blocked_by_streaming_budget(self, tmp_path: Path, suffix: str) -> None:
        bomb = tmp_path / f"spoofed{suffix}"
        _create_spoofed_zip(bomb, b"B" * 100_000, spoofed_uncompressed_size=10)

        # Verify the header really lies and claims only 10 bytes!
        with zipfile.ZipFile(bomb, "r") as zf:
            assert sum(i.file_size for i in zf.infolist()) == 10

        cfg = MCPServerConfig(roots=(tmp_path,), max_file_bytes=4096)
        with pytest.raises(PathAccessError, match="Uncompressed Excel archive size"):
            tools._check_uncompressed_budget(bomb, "excel", cfg)

    def test_extreme_compression_ratio_bomb_blocked_even_under_large_budget(self, tmp_path: Path) -> None:
        bomb = tmp_path / "ratio_bomb.xlsx"
        # 12 MiB of zeros compresses to ~12 KiB (~1000:1 ratio)
        with zipfile.ZipFile(bomb, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("xl/worksheets/sheet1.xml", b"\x00" * (12 * 1024 * 1024))

        cfg = MCPServerConfig(roots=(tmp_path,), max_file_bytes=250 * 1024 * 1024)
        with pytest.raises(PathAccessError, match="Uncompressed Excel archive"):
            tools._check_uncompressed_budget(bomb, "excel", cfg)

    def test_zip_stored_corrupt_deflate_and_overlapping_entries_handled(self, tmp_path: Path) -> None:
        # ZIP_STORED entry within budget passes cleanly
        stored = tmp_path / "stored.xlsx"
        with zipfile.ZipFile(stored, "w", compression=zipfile.ZIP_STORED) as zf:
            zf.writestr("xl/sheet1.xml", b"hello" * 20)
        cfg_ok = MCPServerConfig(roots=(tmp_path,), max_file_bytes=4096)
        tools._check_uncompressed_budget(stored, "excel", cfg_ok)

        # Corrupt deflate payload inside a valid ZIP container fails closed
        corrupt = tmp_path / "corrupt.xlsx"
        with zipfile.ZipFile(corrupt, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("xl/sheet1.xml", b"A" * 500)
        raw = bytearray(corrupt.read_bytes())
        # Corrupt compressed bytes right after the local header (30 + len("xl/sheet1.xml") = 43)
        raw[43:48] = b"\xff\xff\xff\xff\xff"
        corrupt.write_bytes(bytes(raw))
        with pytest.raises(PathAccessError, match="corrupt deflate"):
            tools._check_uncompressed_budget(corrupt, "excel", cfg_ok)

        # Non-ZIP file with .xlsx suffix returns cleanly (let reader report format error)
        not_zip = tmp_path / "notzip.xlsx"
        not_zip.write_bytes(b"plain text not a zip")
        tools._check_uncompressed_budget(not_zip, "excel", cfg_ok)

    def test_valid_xlsx_xlsb_and_parquet_pass_budget_and_preserve_exact_data_parity(self, tmp_path: Path) -> None:
        """Functional parity: legitimate CSV, XLSX, XLSB archive, and Parquet files work identically."""
        data_dir = tmp_path / "data"
        out_dir = tmp_path / "out"
        data_dir.mkdir()
        out_dir.mkdir()

        # 1. Valid CSV
        csv_path = data_dir / "orders.csv"
        csv_path.write_text("id,region,amount\n1,North,100.5\n2,South,250.0\n3,East,75.25\n", encoding="utf-8")

        # 2. Valid multi-sheet XLSX
        xlsx_path = data_dir / "ledger.xlsx"
        wb = xlsxwriter.Workbook(str(xlsx_path))
        ws = wb.add_worksheet("Ledger")
        ws.write_row(0, 0, ["Account", "Balance"])
        ws.write_row(1, 0, ["Cash", 5000])
        ws.write_row(2, 0, ["AR", 3200])
        wb.close()

        # 3. Valid Parquet
        pq_path = data_dir / "metrics.parquet"
        pl.DataFrame({"k": ["a", "b", "c"], "v": [10, 20, 30]}).write_parquet(pq_path)

        # 4. Valid well-formed ZIP-backed .xlsb archive within budget
        xlsb_path = data_dir / "valid.xlsb"
        with zipfile.ZipFile(xlsb_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("[Content_Types].xml", b"<Types/>")
            zf.writestr("xl/workbook.bin", b"\x00\x01\x02\x03" * 64)

        cfg = MCPServerConfig(roots=(data_dir,), allow_writes=True, output_dir=out_dir)
        sb = PathSandbox(cfg)

        # Budget verification passes cleanly for all valid archives and Parquet
        tools._check_uncompressed_budget(xlsx_path, "excel", cfg)
        tools._check_uncompressed_budget(xlsb_path, "excel", cfg)
        tools._check_uncompressed_budget(pq_path, "parquet", cfg)

        # list_files exact parity
        listed = tools.list_files(sb)
        assert [f["path"] for f in listed["files"]] == ["ledger.xlsx", "metrics.parquet", "orders.csv", "valid.xlsb"]
        assert [f["format"] for f in listed["files"]] == ["excel", "parquet", "csv", "excel"]

        # inspect_file exact parity
        csv_info = tools.inspect_file(cfg, sb, "orders.csv")
        assert csv_info["columns"] == ["id", "region", "amount"]
        assert csv_info["row_count"] == 3

        xlsx_info = tools.inspect_file(cfg, sb, "ledger.xlsx")
        assert xlsx_info["sheets"] == ["Ledger"]
        assert xlsx_info["columns"] == ["Account", "Balance"]
        assert xlsx_info["row_count"] == 2

        pq_info = tools.inspect_file(cfg, sb, "metrics.parquet")
        assert pq_info["columns"] == ["k", "v"]
        assert pq_info["row_count"] == 3

        # read_sample exact parity with offset & column selection
        sample = tools.read_sample(cfg, sb, "orders.csv", n_rows=2, offset=1, columns=["region", "amount"])
        assert sample["offset"] == 1
        assert sample["row_count"] == 2
        assert sample["truncated"] is False
        assert sample["rows"] == [
            {"region": "South", "amount": "250.0"},
            {"region": "East", "amount": "75.25"},
        ]

        # query_file exact parity across CSV, XLSX, and Parquet
        q_csv = tools.query_file(cfg, sb, "orders.csv", "SELECT region FROM data ORDER BY CAST(amount AS DOUBLE) DESC")
        assert q_csv["truncated"] is False
        assert q_csv["rows"] == [{"region": "South"}, {"region": "North"}, {"region": "East"}]

        q_xlsx = tools.query_file(cfg, sb, "ledger.xlsx", "SELECT SUM(Balance) AS total FROM data")
        assert q_xlsx["rows"] == [{"total": 8200}]

        q_pq = tools.query_file(cfg, sb, "metrics.parquet", "SELECT k, v FROM data WHERE v >= 20 ORDER BY k")
        assert q_pq["rows"] == [{"k": "b", "v": 20}, {"k": "c", "v": 30}]

        # convert_file exact parity (CSV -> Parquet -> read back identically)
        conv = tools.convert_file(cfg, sb, "orders.csv", "orders_out.parquet", "parquet")
        assert conv["output_format"] == "parquet"
        df_out = pl.read_parquet(out_dir / "orders_out.parquet")
        assert df_out.columns == ["id", "region", "amount"]
        assert df_out.to_dicts() == [
            {"id": "1", "region": "North", "amount": "100.5"},
            {"id": "2", "region": "South", "amount": "250.0"},
            {"id": "3", "region": "East", "amount": "75.25"},
        ]
