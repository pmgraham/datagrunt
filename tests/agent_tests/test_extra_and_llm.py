"""Tests for PEP 562 lazy loading (I21), datagrunt._llm (I6), and <= 2 s cancellation (I19/I22/E6)."""

from __future__ import annotations

import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import anyio
import httpx
import pytest

from datagrunt._llm import Secret, check_endpoint, parse_model_string
from datagrunt._llm.http import CancelSignal, HttpClient
from datagrunt.agent import _extra as agent_extra
from datagrunt.agent.exceptions import AgentTimeoutError
from datagrunt.agent.loop import AgentConfig, DatagruntAgent
from datagrunt.agent.models.openai_compatible import OpenAICompatibleAgentModel
from datagrunt.agent.session import load_session
from datagrunt.rationalization.providers.base import TransientProviderError


def test_lazy_import_loads_zero_optional_dependencies_in_fresh_process() -> None:
    code = (
        "import sys, datagrunt, datagrunt.agent, datagrunt._llm\n"
        "forbidden = {'mcp', 'pydantic', 'httpx', 'httpx2', 'anyio'}\n"
        "loaded = sorted(forbidden & set(sys.modules))\n"
        "assert not loaded, f'eagerly loaded: {loaded}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_agent_extra_stand_ins_when_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    agent_extra._loaded.cache_clear()
    try:
        monkeypatch.setitem(sys.modules, "mcp", None)
        stand_in_cls = agent_extra.load("DatagruntAgent")
        with pytest.raises(ImportError, match='uv pip install "datagrunt\\[agent\\]"'):
            stand_in_cls()

        stand_in_fn = agent_extra.load("load_session")
        with pytest.raises(ImportError, match='uv pip install "datagrunt\\[agent\\]"'):
            stand_in_fn("x.json")
    finally:
        agent_extra._loaded.cache_clear()


def test_agent_extra_missing_mcp_v2_submodule_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    agent_extra._loaded.cache_clear()
    try:
        monkeypatch.setitem(sys.modules, "mcp.server.mcpserver", None)
        stand_in = agent_extra.load("DatagruntAgent")
        with pytest.raises(ImportError, match="mcp>=2.0.0 is required"):
            stand_in()
    finally:
        agent_extra._loaded.cache_clear()


def test_datagrunt_agent_unknown_attr_raises_attribute_error() -> None:
    import datagrunt.agent as agent_pkg

    with pytest.raises(AttributeError):
        getattr(agent_pkg, "NonExistentAgentSymbol")


def test_cancel_signal_semantics() -> None:
    sig = CancelSignal()
    fired: list[int] = []
    unreg1 = sig.register(lambda: fired.append(1))
    sig.register(lambda: fired.append(2))
    unreg1()
    assert not sig.is_set
    sig.cancel()
    assert sig.is_set
    assert fired == [2]
    # Idempotent cancel and late registration fires immediately
    sig.cancel()
    sig.register(lambda: fired.append(3))
    assert fired == [2, 3]


def test_http_client_rejects_bad_cancel_signal_type() -> None:
    client = HttpClient(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={})))
    with pytest.raises(TypeError, match="cancel_signal"):
        client.post_json(
            "https://api.openai.com/v1/chat/completions",
            headers={},
            body={},
            timeout_s=5.0,
            deadline=time.monotonic() + 5.0,
            cancel_signal="bad",  # type: ignore[arg-type]
        )


def test_http_client_pre_cancelled_signal_skips_request() -> None:
    called = False

    def _handler(_req: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200, json={})

    client = HttpClient(transport=httpx.MockTransport(_handler))
    sig = CancelSignal()
    sig.cancel()
    with pytest.raises(TransientProviderError, match="cancelled"):
        client.post_json(
            "https://api.openai.com/v1/chat/completions",
            headers={},
            body={},
            timeout_s=5.0,
            deadline=time.monotonic() + 5.0,
            cancel_signal=sig,
        )
    assert not called


def test_e6_arun_cancels_slow_loopback_endpoint_within_2s_and_closes_sockets(tmp_path: Path) -> None:
    """I34 E6 / I19 / I22: cancelling arun() during a stalled loopback HTTP call finishes in <= 2 s."""
    connected = threading.Event()
    release_server = threading.Event()
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind(("127.0.0.1", 0))
    port = server_sock.getsockname()[1]
    server_sock.listen(4)

    def _stalled_server() -> None:
        server_sock.settimeout(5.0)
        try:
            conn, _addr = server_sock.accept()
        except OSError:
            return
        try:
            conn.settimeout(5.0)
            try:
                conn.recv(4096)
            except OSError:
                pass
            connected.set()
            # Stall forever until test finishes (far longer than 2 s)
            release_server.wait(timeout=30.0)
        finally:
            conn.close()

    srv_thread = threading.Thread(target=_stalled_server, daemon=True)
    srv_thread.start()

    http_client = HttpClient(allow_insecure_http=True)
    model = OpenAICompatibleAgentModel(
        model="gpt-4o",
        provider_kind="openai",
        base_url=f"http://127.0.0.1:{port}/v1",
        api_key=Secret("sk-test-cancel-key"),
        allow_insecure_http=True,
        http_client=http_client,
    )
    session_file = tmp_path / "cancelled_session.json"
    agent = DatagruntAgent(
        AgentConfig(
            model=model,
            enable_tools=False,
            per_request_timeout_s=60.0,
            timeout_s=120.0,
            max_model_retries=0,
        )
    )

    cancel_elapsed: list[float] = []

    async def _run_and_cancel() -> None:
        async def _worker() -> None:
            await agent.arun("hello slow server", session_path=session_file)

        async with anyio.create_task_group() as tg:
            tg.start_soon(_worker)
            # Wait until socket is actually connected and stalled on server
            await anyio.to_thread.run_sync(lambda: connected.wait(timeout=5.0))
            assert connected.is_set(), "HTTP client never connected to stalled loopback server"
            t_cancel = time.monotonic()
            tg.cancel_scope.cancel()
        cancel_elapsed.append(time.monotonic() - t_cancel)

    try:
        anyio.run(_run_and_cancel)
        assert cancel_elapsed, "cancellation did not complete"
        assert cancel_elapsed[0] <= 2.0, f"cancellation took {cancel_elapsed[0]:.2f}s (> 2.0s)"
        # Connection pool retired & closed (no active slots holding sockets)
        assert all(slot.users == 0 for slot in http_client._slots.values())
        # Partial session state flushed on cancellation (I19)
        assert session_file.exists()
        saved = load_session(session_file)
        assert any(step.kind == "run_cancelled" for step in saved.steps)
    finally:
        release_server.set()
        server_sock.close()
        http_client.close()
        srv_thread.join(timeout=2.0)


def test_llm_primitives_smoke() -> None:
    parsed = parse_model_string("openai:gpt-4o")
    assert parsed.kind == "openai"
    assert parsed.model == "gpt-4o"
    assert check_endpoint("https://api.openai.com/v1") == "https://api.openai.com/v1"
    sec = Secret("sk-secret-value")
    assert repr(sec) == "<secret>"
    assert str(sec) == "<secret>"
    with pytest.raises(AgentTimeoutError):
        raise AgentTimeoutError("boom")
