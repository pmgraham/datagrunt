"""End-to-end MCP protocol, Streamable HTTP security middleware, and CLI tests."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from mcp import Client
from pdf_tests.builders import PageSpec, TextRun, build_pdf

from datagrunt.mcp import (
    HTTPSettings,
    MCPServerConfig,
    create_server,
    create_streamable_http_app,
    run_server,
)
from datagrunt.mcp.cli import build_parser, config_from_args, main
from datagrunt.mcp.exceptions import ConfigurationError
from datagrunt.mcp.http_security import (
    BearerAuthMiddleware,
    RateLimitMiddleware,
    SecurityHeadersMiddleware,
    wrap_http_security,
)


def _seed_dir(tmp_path: Path) -> tuple[Path, Path]:
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    data_dir.mkdir()
    out_dir.mkdir()
    (data_dir / "items.csv").write_text("id,name,price\n1,Widget,10.5\n2,Gadget,25.0\n", encoding="utf-8")
    build_pdf(
        data_dir / "doc.pdf",
        pages=[PageSpec(items=(TextRun(text="Hello PDF", x=72, y=72, font="Helvetica-Bold", size=16),))],
    )
    return data_dir, out_dir


class TestMCPProtocolEndToEnd:
    def test_readonly_server_lists_and_calls_deterministic_tools(self, tmp_path: Path) -> None:
        data_dir, _ = _seed_dir(tmp_path)
        cfg = MCPServerConfig(roots=(data_dir,), allow_writes=False, pdf_sandbox=False)
        server = create_server(cfg)

        async def scenario() -> None:
            async with Client(server) as client:
                tools_resp = await client.list_tools()
                names = {t.name for t in tools_resp.tools}
                assert "list_files" in names
                assert "inspect_file" in names
                assert "read_sample" in names
                assert "query_file" in names
                assert "pdf_to_markdown" in names
                assert "pdf_extract_elements" in names
                assert "pdf_inspect_corpus" in names
                # Write tools must NOT be exposed when allow_writes=False.
                assert "convert_file" not in names
                assert "pdf_export" not in names

                for tool in tools_resp.tools:
                    assert tool.annotations is not None
                    assert tool.annotations.read_only_hint is True

                # Resource read returns safe capabilities metadata.
                res = await client.read_resource("datagrunt://server/info")
                info_payload = json.loads(res.contents[0].text)  # type: ignore[union-attr]
                assert info_payload["name"] == "datagrunt"
                assert info_payload["allow_writes"] is False

                listed = await client.call_tool("list_files", {})
                assert listed.is_error is False
                assert listed.structured_content is not None
                assert listed.structured_content["count"] == 2

                inspected = await client.call_tool("inspect_file", {"path": "items.csv"})
                assert inspected.is_error is False
                assert inspected.structured_content is not None
                assert inspected.structured_content["columns"] == ["id", "name", "price"]

                sampled = await client.call_tool("read_sample", {"path": "items.csv", "n_rows": 1})
                assert sampled.is_error is False
                assert sampled.structured_content is not None
                assert sampled.structured_content["truncated"] is True

                queried = await client.call_tool(
                    "query_file",
                    {"path": "items.csv", "sql": "SELECT name FROM data WHERE CAST(price AS DOUBLE) > 20"},
                )
                assert queried.is_error is False
                assert queried.structured_content is not None
                assert queried.structured_content["rows"] == [{"name": "Gadget"}]

                md = await client.call_tool("pdf_to_markdown", {"path": "doc.pdf", "ocr": "never"})
                assert md.is_error is False
                assert md.structured_content is not None
                assert "Hello PDF" in md.structured_content["markdown"]

                els = await client.call_tool("pdf_extract_elements", {"path": "doc.pdf", "ocr": "never"})
                assert els.is_error is False
                assert els.structured_content is not None
                assert els.structured_content["count"] >= 1

                # Security errors surface cleanly as ToolError (is_error=True) without crashing.
                bad_path = await client.call_tool("inspect_file", {"path": "../etc/passwd"})
                assert bad_path.is_error is True

                bad_sql = await client.call_tool(
                    "query_file",
                    {"path": "items.csv", "sql": "SELECT * FROM read_text('/etc/passwd')"},
                )
                assert bad_sql.is_error is True

                # Unexpected internal exceptions translate safely without leaking internals.
                with patch("datagrunt.mcp.tools.list_files", side_effect=RuntimeError("secret host details")):
                    boom = await client.call_tool("list_files", {})
                    assert boom.is_error is True
                    assert "Internal tool execution error" in boom.content[0].text  # type: ignore[union-attr]
                    assert "secret host details" not in boom.content[0].text  # type: ignore[union-attr]

        asyncio.run(scenario())

    def test_write_enabled_and_pdf_disabled_tool_registration(self, tmp_path: Path) -> None:
        data_dir, out_dir = _seed_dir(tmp_path)
        rw_cfg = MCPServerConfig(roots=(data_dir,), allow_writes=True, output_dir=out_dir, pdf_sandbox=False)
        rw_server = create_server(rw_cfg)

        async def scenario() -> None:
            async with Client(rw_server) as client:
                names = {t.name for t in (await client.list_tools()).tools}
                assert {"convert_file", "pdf_export"} <= names

                conv = await client.call_tool(
                    "convert_file",
                    {"path": "items.csv", "output_path": "items.parquet", "output_format": "parquet"},
                )
                assert conv.is_error is False
                assert (out_dir / "items.parquet").is_file()

                pdf_exp = await client.call_tool(
                    "pdf_export",
                    {"path": "doc.pdf", "output_path": "doc.md", "output_format": "markdown", "ocr": "never"},
                )
                assert pdf_exp.is_error is False
                assert (out_dir / "doc.md").is_file()

            no_pdf_server = create_server(MCPServerConfig(roots=(data_dir,), enable_pdf=False))
            async with Client(no_pdf_server) as client2:
                names2 = {t.name for t in (await client2.list_tools()).tools}
                assert "pdf_to_markdown" not in names2
                assert "pdf_extract_elements" not in names2
                assert "pdf_inspect_corpus" not in names2

        asyncio.run(scenario())


class TestStreamableHTTPSecurity:
    def test_healthz_security_headers_method_allowlist_and_bearer_auth(self, tmp_path: Path) -> None:
        data_dir, _ = _seed_dir(tmp_path)
        token = "test-bearer-secret-999"
        cfg = MCPServerConfig(
            roots=(data_dir,),
            http=HTTPSettings(
                host="127.0.0.1",
                port=8765,
                auth_token=token,
                stateless_http=True,
                json_response=True,
                allowed_hosts=("127.0.0.1:*", "localhost:*", "testserver"),
                rate_limit_rpm=50,
            ),
        )
        app = create_streamable_http_app(cfg)

        async def scenario() -> None:
            transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
            async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8765") as http:
                # /healthz works without auth, omits version disclosure, and carries hardened headers.
                health = await http.get("/healthz")
                assert health.status_code == 200
                assert health.json() == {"status": "ok"}
                assert health.headers["x-content-type-options"] == "nosniff"
                assert health.headers["x-frame-options"] == "DENY"
                assert health.headers["cache-control"] == "no-store"
                assert "default-src 'none'" in health.headers["content-security-policy"]
                assert "camera=()" in health.headers["permissions-policy"]

                # Disallowed HTTP methods rejected with 405.
                put_resp = await http.put("/mcp", content=b"{}")
                assert put_resp.status_code == 405
                assert "POST" in put_resp.headers["allow"]

                # Missing, wrong, non-Bearer, or query-string token all rejected with 401.
                assert (await http.post("/mcp", json={})).status_code == 401
                assert (await http.post(f"/mcp?token={token}", json={})).status_code == 401
                assert (await http.post("/mcp", json={}, headers={"Authorization": "Basic abc"})).status_code == 401
                assert (await http.post("/mcp", json={}, headers={"Authorization": "Bearer wrong"})).status_code == 401

        asyncio.run(scenario())

    def test_non_canonical_loopback_enforces_dns_rebinding_protection(self, tmp_path: Path) -> None:
        from starlette.testclient import TestClient

        cfg = MCPServerConfig(roots=(tmp_path,), http=HTTPSettings(host="127.0.0.2", port=8766, stateless_http=True))
        app = create_streamable_http_app(cfg)

        with TestClient(app, base_url="http://127.0.0.2:8766") as client:  # type: ignore[arg-type]
            # Forged Host header must be rejected (DNS rebinding protection active for 127.0.0.2).
            rebind = client.post("/mcp", json={}, headers={"Host": "evil.example"})
            assert rebind.status_code == 421

        # Partial allowed_origins derives matching allowed_hosts cleanly.
        cfg_origin_only = MCPServerConfig(
            roots=(tmp_path,),
            http=HTTPSettings(host="127.0.0.1", allowed_origins=("https://app.example.com",)),
        )
        assert create_streamable_http_app(cfg_origin_only) is not None

    def test_non_loopback_http_app_fails_closed_without_auth(self, tmp_path: Path) -> None:
        cfg = MCPServerConfig(roots=(tmp_path,), http=HTTPSettings(host="0.0.0.0"))
        with pytest.raises(ConfigurationError, match="non-loopback"):
            create_streamable_http_app(cfg)

    def test_rate_limit_and_middleware_edge_cases(self) -> None:
        now = [100.0]

        async def ok_app(scope: Any, receive: Any, send: Any) -> None:
            if scope["type"] != "http":
                return
            await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/plain")]})
            await send({"type": "http.response.body", "body": b"ok"})

        token = "strong-test-bearer-token-12345"
        app = wrap_http_security(ok_app, auth_token=token, rate_limit_rpm=2, clock=lambda: now[0])

        async def call(
            path: str = "/mcp",
            method: str = "GET",
            headers: list[tuple[bytes, bytes]] | None = None,
            client_ip: str = "127.0.0.1",
            scope_type: str = "http",
        ) -> tuple[int, dict[str, str]]:
            sent: list[dict[str, Any]] = []

            async def receive() -> dict[str, Any]:
                return {"type": "http.request", "body": b""}

            async def send(msg: dict[str, Any]) -> None:
                sent.append(msg)

            scope: dict[str, Any] = {
                "type": scope_type,
                "method": method,
                "path": path,
                "headers": headers or [],
                "client": (client_ip, 12345),
            }
            await app(scope, receive, send)
            if not sent:
                return 0, {}
            if sent[0]["type"] == "websocket.close":
                return int(sent[0]["code"]), {}
            status = sent[0]["status"]
            hdrs = {k.decode("latin1").lower(): v.decode("latin1") for k, v in sent[0].get("headers", [])}
            return status, hdrs

        async def scenario() -> None:
            # Non-http/non-websocket scope (e.g. lifespan) passes through cleanly.
            status, _ = await call(scope_type="lifespan")
            assert status == 0

            # Unauthenticated websocket scope is closed with policy violation 1008.
            ws_code, _ = await call(scope_type="websocket")
            assert ws_code == 1008

            auth = [(b"authorization", f"Bearer {token}".encode("ascii"))]
            assert (await call(headers=auth))[0] == 200
            assert (await call(headers=auth))[0] == 200
            # 3rd request within window hits rate limit 429.
            status_429, hdrs_429 = await call(headers=auth)
            assert status_429 == 429
            assert int(hdrs_429["retry-after"]) >= 1

            # IPv6 addresses in the same /64 share one rate-limit bucket.
            assert (await call(headers=auth, client_ip="2001:db8::1"))[0] == 200
            assert (await call(headers=auth, client_ip="2001:db8::2"))[0] == 200
            assert (await call(headers=auth, client_ip="2001:db8::3"))[0] == 429

            # Invalid UTF-8 authorization header rejected cleanly (new IP).
            status_bad_utf8, _ = await call(headers=[(b"authorization", b"\xff\xfe")], client_ip="127.0.0.2")
            assert status_bad_utf8 == 401

            # Advance clock past 60s window -> allowed again.
            now[0] += 61.0
            assert (await call(headers=auth))[0] == 200

        asyncio.run(scenario())

        with pytest.raises(ValueError):
            BearerAuthMiddleware(ok_app, "   ")
        with pytest.raises(ValueError):
            RateLimitMiddleware(ok_app, requests_per_minute=0)
        assert SecurityHeadersMiddleware(ok_app) is not None

        # Verify bounded client eviction when max_tracked_clients is exceeded.
        evict_app = RateLimitMiddleware(ok_app, requests_per_minute=5, max_tracked_clients=2, clock=lambda: now[0])

        async def test_eviction() -> None:
            for ip in ("10.0.0.1", "10.0.0.2", "10.0.0.3"):
                sent_msgs: list[dict[str, Any]] = []

                async def recv() -> dict[str, Any]:
                    return {"type": "http.request", "body": b""}

                async def snd(m: dict[str, Any]) -> None:
                    sent_msgs.append(m)

                await evict_app({"type": "http", "method": "GET", "path": "/mcp", "client": (ip, 1)}, recv, snd)
                assert sent_msgs[0]["status"] == 200
            assert len(evict_app._buckets) == 2

        asyncio.run(test_eviction())


class TestCLIAndRunServer:
    def test_cli_parses_flags_and_env_vars(self, tmp_path: Path) -> None:
        data_dir = tmp_path / "data"
        out_dir = tmp_path / "out"
        data_dir.mkdir()
        out_dir.mkdir()

        env = {
            "DATAGRUNT_MCP_TRANSPORT": "streamable-http",
            "DATAGRUNT_MCP_ROOTS": str(data_dir),
            "DATAGRUNT_MCP_OUTPUT_DIR": str(out_dir),
            "DATAGRUNT_MCP_ALLOW_WRITES": "true",
            "DATAGRUNT_MCP_HOST": "0.0.0.0",
            "DATAGRUNT_MCP_PORT": "9090",
            "DATAGRUNT_MCP_AUTH_TOKEN": "env-secret-token",
            "DATAGRUNT_MCP_ALLOWED_HOSTS": "mcp.example.com",
            "DATAGRUNT_MCP_ALLOWED_ORIGINS": "https://app.example.com",
            "DATAGRUNT_MCP_STATELESS_HTTP": "1",
            "DATAGRUNT_MCP_JSON_RESPONSE": "1",
            "DATAGRUNT_MCP_RATE_LIMIT_RPM": "60",
            "DATAGRUNT_MCP_MAX_ROWS": "150",
        }
        parser = build_parser(env)
        args = parser.parse_args([])
        cfg, transport, log_level = config_from_args(args, env)

        assert transport == "streamable-http"
        assert log_level == "WARNING"
        assert cfg.roots == (data_dir.resolve(),)
        assert cfg.allow_writes is True
        assert cfg.output_dir == out_dir.resolve()
        assert cfg.max_rows == 150
        assert cfg.http.host == "0.0.0.0"
        assert cfg.http.port == 9090
        assert cfg.http.auth_token == "env-secret-token"
        assert cfg.http.stateless_http is True
        assert cfg.http.json_response is True
        assert cfg.http.allowed_hosts == ("mcp.example.com",)
        assert cfg.http.allowed_origins == ("https://app.example.com",)
        assert cfg.http.rate_limit_rpm == 60

    def test_cli_main_validation_and_dispatch(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        # Invalid non-loopback without auth returns exit code 2 before starting server.
        rc = main(["--transport", "streamable-http", "--host", "0.0.0.0", "--root", str(tmp_path)], env={})
        assert rc == 2
        assert "non-loopback" in capsys.readouterr().err

        # Invalid integer env var returns exit code 2.
        rc_bad_env = main(["--root", str(tmp_path)], env={"DATAGRUNT_MCP_PORT": "notanint"})
        assert rc_bad_env == 2

        # Successful dispatch calls run_server with expected config.
        with patch("datagrunt.mcp.run_server") as mock_run:
            rc_ok = main(["--root", str(tmp_path), "--transport", "stdio"], env={})
            assert rc_ok == 0
            mock_run.assert_called_once()

        # Missing [mcp] extra returns exit code 2 with install hint on stderr.
        with patch("datagrunt.mcp.run_server", side_effect=ImportError('uv pip install "datagrunt[mcp]"')):
            rc_imp = main(["--root", str(tmp_path)], env={})
            assert rc_imp == 2
            assert "datagrunt[mcp]" in capsys.readouterr().err

    def test_run_server_dispatches_stdio_http_and_rejects_unknown(self, tmp_path: Path) -> None:
        cfg = MCPServerConfig(roots=(tmp_path,))
        with patch("datagrunt.mcp.server.create_server") as mock_create:
            run_server(cfg, transport="stdio")
            mock_create.return_value.run.assert_called_once_with(transport="stdio")

        with patch("datagrunt.mcp.server.uvicorn.run") as mock_uvicorn:
            run_server(cfg, transport="streamable-http", log_level="INFO")
            mock_uvicorn.assert_called_once()

        with pytest.raises(ValueError, match="Unsupported transport"):
            run_server(cfg, transport="sse")  # type: ignore[arg-type]
