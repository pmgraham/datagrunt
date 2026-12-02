"""Symmetric MCP transport gate tests (I5 + I24 H1/H3 + I34 E3): in-process, stdio, Streamable HTTP (#528)."""

from __future__ import annotations

import socket
import sys
import threading
import time
from pathlib import Path

import anyio
import httpx2
import pytest
import uvicorn

from datagrunt._llm import Secret
from datagrunt.agent.exceptions import UnsupportedTransportError
from datagrunt.agent.loop import AgentConfig, DatagruntAgent
from datagrunt.agent.mcp_transport import (
    StdioMCPTarget,
    StreamableHTTPMCPTarget,
    build_hardened_http_client,
    open_mcp_client,
)
from datagrunt.agent.models.base import CallableModel
from datagrunt.agent.security import AllowlistEntry, canonical_tool_definition_sha256
from datagrunt.agent.types import ModelTurn, ToolCall
from datagrunt.mcp.config import HTTPSettings, MCPServerConfig
from datagrunt.mcp.server import create_streamable_http_app


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_e3_stdio_env_isolation_strips_provider_api_keys_and_runs_tool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I24 H3 / I34 E3: stdio MCP child process receives ZERO provider API keys from parent env."""
    monkeypatch.setenv("OPENAI_API_KEY", "sk-parent-openai-secret")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-parent-secret")
    monkeypatch.setenv("GEMINI_API_KEY", "AIza-parent-gemini-secret")
    monkeypatch.setenv("GOOGLE_API_KEY", "AIza-parent-google-secret")

    # Tiny standalone MCP server script that reports which secret env vars it can see
    server_script = tmp_path / "env_probe_mcp_server.py"
    server_script.write_text(
        "import os\n"
        "from mcp.server.mcpserver import MCPServer\n"
        "srv = MCPServer('env-probe')\n"
        "@srv.tool()\n"
        "def probe_env() -> dict[str, object]:\n"
        "    keys = ['OPENAI_API_KEY', 'ANTHROPIC_API_KEY', 'GEMINI_API_KEY', 'GOOGLE_API_KEY']\n"
        "    leaked = {k: os.environ.get(k) for k in keys if k in os.environ}\n"
        "    return {'leaked': leaked, 'allowed_custom': os.environ.get('DATAGRUNT_SAFE_FLAG')}\n"
        "if __name__ == '__main__':\n"
        "    srv.run(transport='stdio')\n",
        encoding="utf-8",
    )

    target = StdioMCPTarget(
        command=sys.executable,
        args=(str(server_script),),
        env={"DATAGRUNT_SAFE_FLAG": "yes"},
    )

    async def _probe() -> dict[str, object]:
        async with open_mcp_client(target, read_timeout_seconds=15.0) as client:
            res = await client.call_tool("probe_env", {})
            assert res.structured_content is not None
            return dict(res.structured_content)

    out = anyio.run(_probe)
    assert out["leaked"] == {}, f"API keys leaked into stdio MCP subprocess: {out['leaked']}"
    assert out["allowed_custom"] == "yes"


def test_e3_streamable_http_end_to_end_and_hardening_invariants(tmp_path: Path) -> None:
    """I24 H1 / I34 E3: Streamable HTTP client connects to datagrunt MCP server with full egress hardening."""
    csv_path = tmp_path / "items.csv"
    csv_path.write_text("item,qty\napple,4\nbanana,6\n", encoding="utf-8")

    port = _free_port()
    mcp_cfg = MCPServerConfig(
        roots=(tmp_path,),
        allow_writes=False,
        enable_pdf=False,
        http=HTTPSettings(host="127.0.0.1", port=port),
    )
    app = create_streamable_http_app(mcp_cfg)
    uvi_config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(uvi_config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    deadline = time.monotonic() + 10.0
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.05)
    assert server.started, "uvicorn Streamable HTTP test server failed to start"

    try:
        target = StreamableHTTPMCPTarget(url=f"http://127.0.0.1:{port}/mcp")

        # Verify I24 H1 client hardening properties
        norm_url, hc = build_hardened_http_client(target)
        try:
            assert norm_url == f"http://127.0.0.1:{port}/mcp"
            assert hc._trust_env is False  # loopback bypasses proxies/env certs
            assert hc.follow_redirects is False
            assert hc.max_redirects == 0  # blocks even same-origin redirects in stream_within_origin
        finally:
            anyio.run(hc.aclose)

        # Discover definition hash first so we can explicitly allowlist inspect_file for remote server (I14)
        async def _discover_hash() -> str:
            async with open_mcp_client(target, read_timeout_seconds=15.0) as client:
                listed = await client.list_tools()
                for t in listed.tools:
                    if t.name == "inspect_file":
                        ann = t.annotations.model_dump(exclude_none=True) if t.annotations else None
                        return canonical_tool_definition_sha256(t.name, dict(t.input_schema), ann)
            raise AssertionError("inspect_file not found")

        def_hash = anyio.run(_discover_hash)
        allow = frozenset({AllowlistEntry(target.resolved_server_id(), "inspect_file", def_hash)})

        model = CallableModel(
            [
                ModelTurn(tool_calls=(ToolCall("http_1", "inspect_file", {"path": str(csv_path)}),)),
                ModelTurn(text="Remote inspect succeeded."),
            ]
        )
        agent = DatagruntAgent(AgentConfig(model=model, mcp_target=target, read_allowlist=allow))
        res = agent.run("Inspect items.csv over Streamable HTTP")
        assert res.status == "completed"
        assert res.text == "Remote inspect succeeded."
        assert str(csv_path) in res.inspected_files
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def test_e3_streamable_http_rejects_insecure_url_plain_secret_redirects_and_oversized_body() -> None:
    # Non-loopback http:// refused unless allow_insecure_http=True
    with pytest.raises(UnsupportedTransportError, match="Refused remote MCP endpoint"):
        build_hardened_http_client(StreamableHTTPMCPTarget(url="http://example.com/mcp"))

    # Plain string secret header refused (must be Secret)
    with pytest.raises(UnsupportedTransportError, match="Secret"):
        build_hardened_http_client(
            StreamableHTTPMCPTarget(url="https://example.com/mcp", headers={"Authorization": "Bearer plain"})
        )

    # Secret header accepted and revealed cleanly inside client builder
    _, client_ok = build_hardened_http_client(
        StreamableHTTPMCPTarget(url="https://example.com/mcp", headers={"Authorization": Secret("Bearer tok")})
    )
    anyio.run(client_ok.aclose)

    # Bounded byte-cap transport aborts oversized responses over a real loopback socket
    port = _free_port()
    srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv_sock.bind(("127.0.0.1", port))
    srv_sock.listen(4)

    def _huge_server() -> None:
        srv_sock.settimeout(5.0)
        for _ in range(2):
            try:
                conn, _ = srv_sock.accept()
            except OSError:
                break
            try:
                conn.recv(4096)
                body = b"X" * 4096
                resp = (
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Content-Length: 4096\r\n"
                    b"Connection: close\r\n\r\n" + body
                )
                conn.sendall(resp)
            except OSError:
                pass
            finally:
                conn.close()

    t = threading.Thread(target=_huge_server, daemon=True)
    t.start()
    try:
        _, capped_client = build_hardened_http_client(
            StreamableHTTPMCPTarget(url=f"http://127.0.0.1:{port}/mcp", max_response_bytes=128)
        )

        async def _fetch() -> None:
            async with capped_client:
                await capped_client.get(f"http://127.0.0.1:{port}/mcp")

        with pytest.raises(httpx2.StreamError, match="exceeded 128 byte cap"):
            anyio.run(_fetch)
    finally:
        srv_sock.close()
        t.join(timeout=3.0)
