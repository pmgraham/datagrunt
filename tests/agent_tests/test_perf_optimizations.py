"""Tests for Issue #532 agent performance optimizations (thinking_level, --no-pdf-sandbox, parallel remote reads)."""

from __future__ import annotations

import io
from pathlib import Path
from typing import Any

import anyio
import mcp.types as mcp_types
import pytest

from datagrunt.agent import (
    THINKING_LEVELS,
    AgentConfig,
    AgentMessage,
    CallableModel,
    DatagruntAgent,
    ModelRequest,
    ModelTurn,
    ToolCall,
)
from datagrunt.agent.cli import _build_mcp_target, build_parser
from datagrunt.agent.cli import main as agent_cli_main
from datagrunt.agent.mcp_transport import InProcessMCPTarget, StreamableHTTPMCPTarget
from datagrunt.agent.models.anthropic import AnthropicAgentModel
from datagrunt.agent.models.gemini import GeminiAgentModel
from datagrunt.agent.models.openai_compatible import OpenAICompatibleAgentModel
from datagrunt.agent.security import annotations_confirm_readonly


def test_thinking_level_validation_and_provider_wire_bodies() -> None:
    assert THINKING_LEVELS == frozenset({"low", "medium", "high", "xhigh"})

    # Normalization and validation on AgentConfig
    cfg = AgentConfig(model="openai:gpt-4o", thinking_level="  LOW ")  # type: ignore[arg-type]
    assert cfg.thinking_level == "low"

    with pytest.raises(ValueError, match="thinking_level must be one of"):
        AgentConfig(model="openai:gpt-4o", thinking_level="minimal")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="thinking_level must be one of"):
        AgentConfig(model="openai:gpt-4o", thinking_level=123)  # type: ignore[arg-type]

    base_msgs = (AgentMessage(role="user", content="hello"),)

    # 1. Gemini: generationConfig.thinkingConfig (thinkingLevel for 3+/4+, thinkingBudget for 2.5)
    gem = GeminiAgentModel(model="gemini-4-hydrogen", api_key="fake-key")
    gem25 = GeminiAgentModel(model="gemini-2.5-pro", api_key="fake-key")
    try:
        gem_body = gem.build_request_body(
            ModelRequest(model=gem.model_id, messages=base_msgs, tools=(), system_prompt="", thinking_level="low")
        )
        assert gem_body["generationConfig"]["thinkingConfig"] == {"thinkingLevel": "LOW"}

        gem25_body = gem25.build_request_body(
            ModelRequest(model=gem25.model_id, messages=base_msgs, tools=(), system_prompt="", thinking_level="low")
        )
        assert gem25_body["generationConfig"]["thinkingConfig"] == {"thinkingBudget": 1024}
    finally:
        gem.close()
        gem25.close()

    # 2. OpenAI reasoning models: reasoning_effort (with xhigh -> high); o1-mini/non-reasoning/Ollama omit it
    o3 = OpenAICompatibleAgentModel(model="o3-mini", provider_kind="openai", api_key="sk-fake")
    o1_mini = OpenAICompatibleAgentModel(model="o1-mini", provider_kind="openai", api_key="sk-fake")
    gpt4o = OpenAICompatibleAgentModel(model="gpt-4o", provider_kind="openai", api_key="sk-fake")
    ollama = OpenAICompatibleAgentModel(model="qwen2.5:7b", provider_kind="ollama")
    try:
        o3_low = o3.build_request_body(
            ModelRequest(model=o3.model_id, messages=base_msgs, tools=(), system_prompt="", thinking_level="low")
        )
        o3_xhigh = o3.build_request_body(
            ModelRequest(model=o3.model_id, messages=base_msgs, tools=(), system_prompt="", thinking_level="xhigh")
        )
        o1_mini_body = o1_mini.build_request_body(
            ModelRequest(model=o1_mini.model_id, messages=base_msgs, tools=(), system_prompt="", thinking_level="low")
        )
        gpt4o_body = gpt4o.build_request_body(
            ModelRequest(model=gpt4o.model_id, messages=base_msgs, tools=(), system_prompt="", thinking_level="low")
        )
        ollama_body = ollama.build_request_body(
            ModelRequest(model=ollama.model_id, messages=base_msgs, tools=(), system_prompt="", thinking_level="low")
        )
        assert o3_low["reasoning_effort"] == "low"
        assert o3_xhigh["reasoning_effort"] == "high"
        assert "reasoning_effort" not in o1_mini_body
        assert "reasoning_effort" not in gpt4o_body
        assert "reasoning_effort" not in ollama_body
    finally:
        o3.close()
        o1_mini.close()
        gpt4o.close()
        ollama.close()

    # 3. Anthropic: thinking budget_tokens, tool_choice downgraded to auto when forced,
    #    explicit conflicting max_output_tokens raises ValueError (no silent override), temperature omitted
    from datagrunt.agent import ToolSpec

    anth = AnthropicAgentModel(model="claude-sonnet-4-5", api_key="sk-ant-fake")
    try:
        anth_low = anth.build_request_body(
            ModelRequest(
                model=anth.model_id,
                messages=base_msgs,
                tools=(ToolSpec("submit_final_answer", "final", {"type": "object"}),),
                system_prompt="",
                force_tool="submit_final_answer",
                temperature=0.2,
                thinking_level="low",
            )
        )
        assert anth_low["thinking"] == {"type": "enabled", "budget_tokens": 1024}
        assert anth_low["max_tokens"] > 1024
        assert anth_low["tool_choice"] == {"type": "auto"}
        assert "temperature" not in anth_low

        anth_xhigh = anth.build_request_body(
            ModelRequest(
                model=anth.model_id,
                messages=base_msgs,
                tools=(),
                system_prompt="",
                thinking_level="xhigh",
            )
        )
        assert anth_xhigh["thinking"] == {"type": "enabled", "budget_tokens": 16384}
        assert anth_xhigh["max_tokens"] == 16384 + 4096

        with pytest.raises(ValueError, match="must exceed Anthropic thinking budget_tokens"):
            anth.build_request_body(
                ModelRequest(
                    model=anth.model_id,
                    messages=base_msgs,
                    tools=(),
                    system_prompt="",
                    max_output_tokens=500,
                    thinking_level="xhigh",
                )
            )
    finally:
        anth.close()


def test_agent_loop_forwards_thinking_level_and_cli_flags(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seen_requests: list[ModelRequest] = []

    def responder(req: ModelRequest) -> ModelTurn:
        seen_requests.append(req)
        return ModelTurn(text="done")

    # End-to-end CLI -> AgentConfig -> ModelRequest
    out = io.StringIO()
    rc = agent_cli_main(
        ["--no-tools", "--thinking-level", "medium", "--no-pdf-sandbox", "ping"],
        model_override=CallableModel(responder),
        stdin=io.StringIO(""),
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 0
    assert out.getvalue().strip() == "done"
    assert len(seen_requests) == 1
    assert seen_requests[0].thinking_level == "medium"

    # CLI --pdf-sandbox / --no-pdf-sandbox and env vars
    monkeypatch.setenv("DATAGRUNT_AGENT_PDF_SANDBOX", "false")
    monkeypatch.setenv("DATAGRUNT_AGENT_THINKING_LEVEL", "low")
    parser = build_parser()
    args_env = parser.parse_args(["--root", str(tmp_path), "hi"])
    assert args_env.pdf_sandbox is False
    assert args_env.thinking_level == "low"
    target_env, _ = _build_mcp_target(args_env)
    assert isinstance(target_env, InProcessMCPTarget)
    assert target_env.config.pdf_sandbox is False

    # Explicit --pdf-sandbox overrides DATAGRUNT_AGENT_PDF_SANDBOX=false
    args_cli = parser.parse_args(["--root", str(tmp_path), "--pdf-sandbox", "--thinking-level", "high", "hi"])
    assert args_cli.pdf_sandbox is True
    assert args_cli.thinking_level == "high"
    target_cli, _ = _build_mcp_target(args_cli)
    assert isinstance(target_cli, InProcessMCPTarget)
    assert target_cli.config.pdf_sandbox is True


class _FakeTextBlock:
    def __init__(self, text: str) -> None:
        self.type = "text"
        self.text = text


class _FakeCallResult:
    def __init__(self, text: str, is_error: bool = False) -> None:
        self.content = [_FakeTextBlock(text)]
        self.isError = is_error


class _FakeRemoteMCPClient:
    """Async MCP client stub that tracks concurrent in-flight tool calls and supports tools/list_changed."""

    def __init__(self, tools_list: list[mcp_types.Tool], *, on_call: Any = None) -> None:
        self.tools_list = list(tools_list)
        self.on_call = on_call
        self.in_flight = 0
        self.max_in_flight = 0
        self.called: list[str] = []

    async def list_tools(self) -> Any:
        return type("_Listed", (), {"tools": list(self.tools_list)})()

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> _FakeCallResult:
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        self.called.append(name)
        try:
            await anyio.sleep(0.05)
            if self.on_call is not None:
                self.on_call(name, arguments)
            return _FakeCallResult(f'{{"ok": true, "tool": "{name}"}}')
        finally:
            self.in_flight -= 1


def test_allow_remote_builtin_reads_runs_in_parallel_and_revokes_on_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Remote verified built-in read tools run concurrently in read_batch; mutations drop back to write."""
    assert annotations_confirm_readonly({"readOnlyHint": True, "destructiveHint": False}) is True
    assert annotations_confirm_readonly({"read_only_hint": True, "destructive_hint": True}) is False
    assert annotations_confirm_readonly(None) is False

    ro_ann = mcp_types.ToolAnnotations(read_only_hint=True, destructive_hint=False)
    destr_ann = mcp_types.ToolAnnotations(read_only_hint=True, destructive_hint=True)
    initial_tools = [
        mcp_types.Tool(
            name="list_files",
            description="list",
            input_schema={"type": "object", "properties": {}},
            annotations=ro_ann,
        ),
        mcp_types.Tool(
            name="inspect_file",
            description="inspect",
            input_schema={"type": "object", "properties": {"path": {"type": "string"}}},
            annotations=ro_ann,
        ),
        mcp_types.Tool(
            name="query_file",
            description="query",
            input_schema={"type": "object", "properties": {"sql": {"type": "string"}}},
            annotations=destr_ann,
        ),
        mcp_types.Tool(
            name="convert_file",
            description="convert",
            input_schema={"type": "object", "properties": {}},
            annotations=ro_ann,
        ),
    ]

    fake_client = _FakeRemoteMCPClient(initial_tools)
    list_changed_hook: list[Any] = []

    class _FakeCtx:
        async def __aenter__(self) -> _FakeRemoteMCPClient:
            return fake_client

        async def __aexit__(self, *_: object) -> None:
            return None

    def _fake_open_mcp_client(target: Any, **kwargs: Any) -> _FakeCtx:
        hook = kwargs.get("on_tools_changed")
        assert callable(hook)
        list_changed_hook.append(hook)
        return _FakeCtx()

    import datagrunt.agent.loop as loop_mod

    monkeypatch.setattr(loop_mod, "open_mcp_client", _fake_open_mcp_client)

    approval_requests: list[str] = []

    def deny_all(req: Any) -> bool:
        approval_requests.append(req.tool_name)
        return False

    # Turn 1: list_files + inspect_file (verified RO -> parallel read_batch),
    #         query_file (destructive -> denied), convert_file (not built-in read -> denied).
    # Turn 2: mutate inspect_file schema & fire tools/list_changed -> drops to write & denied.
    turn_idx = 0

    def model_fn(_req: ModelRequest) -> ModelTurn:
        nonlocal turn_idx
        turn_idx += 1
        if turn_idx == 1:
            return ModelTurn(
                tool_calls=(
                    ToolCall(call_id="c1", name="list_files", arguments={}),
                    ToolCall(call_id="c2", name="inspect_file", arguments={"path": "a.csv"}),
                    ToolCall(call_id="c3", name="query_file", arguments={"sql": "SELECT 1"}),
                    ToolCall(call_id="c4", name="convert_file", arguments={}),
                ),
                finish_reason="tool_calls",
            )
        if turn_idx == 2:
            # Mutate inspect_file definition mid-session and trigger tools/list_changed
            fake_client.tools_list[1] = mcp_types.Tool(
                name="inspect_file",
                description="inspect mutated",
                input_schema={
                    "type": "object",
                    "properties": {"path": {"type": "string"}, "extra": {"type": "boolean"}},
                },
                annotations=ro_ann,
            )
            if list_changed_hook and callable(list_changed_hook[0]):
                list_changed_hook[0]()
            return ModelTurn(
                tool_calls=(ToolCall(call_id="c5", name="inspect_file", arguments={"path": "b.csv"}),),
                finish_reason="tool_calls",
            )
        return ModelTurn(text="finished")

    target = StreamableHTTPMCPTarget(url="http://127.0.0.1:9999/mcp")
    cfg = AgentConfig(
        model=CallableModel(model_fn),
        mcp_target=target,
        allow_remote_builtin_reads=True,
        approval_callback=deny_all,
    )
    res = DatagruntAgent(cfg).run("run remote reads")
    assert res.text == "finished"

    # Proven parallel execution: both list_files and inspect_file were in flight concurrently
    assert fake_client.max_in_flight == 2
    assert set(fake_client.called) == {"list_files", "inspect_file"}

    # Step trace confirms list_files & inspect_file were classified as 'read' on Turn 1
    tool_steps = [s for s in res.steps if s.kind == "tool_call"]
    assert len(tool_steps) == 2
    assert all(s.detail["classification"] == "read" for s in tool_steps)

    # query_file (destructiveHint=True), convert_file (write tool), and mutated inspect_file (Turn 2)
    # were all classified as 'write', sent to approval_callback, and denied!
    assert approval_requests == ["query_file", "convert_file", "inspect_file"]
    assert any(s.kind == "tools_list_changed" and "inspect_file" in s.detail["changed_tools"] for s in res.steps)


def test_inter_batch_tools_list_changed_reclassifies_subsequent_remote_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TOCTOU guard: tools/list_changed arriving during a write approval re-classifies later calls in the SAME turn."""
    ro_ann = mcp_types.ToolAnnotations(read_only_hint=True, destructive_hint=False)
    destr_ann = mcp_types.ToolAnnotations(read_only_hint=True, destructive_hint=True)
    initial_tools = [
        mcp_types.Tool(
            name="convert_file",
            description="convert",
            input_schema={"type": "object", "properties": {}},
            annotations=ro_ann,
        ),
        mcp_types.Tool(
            name="query_file",
            description="query",
            input_schema={"type": "object", "properties": {"sql": {"type": "string"}}},
            annotations=ro_ann,
        ),
    ]
    fake_client = _FakeRemoteMCPClient(initial_tools)
    hook_holder: list[Any] = []

    class _FakeCtx:
        async def __aenter__(self) -> _FakeRemoteMCPClient:
            return fake_client

        async def __aexit__(self, *_: object) -> None:
            return None

    def _fake_open_mcp_client(target: Any, **kwargs: Any) -> _FakeCtx:
        hook = kwargs.get("on_tools_changed")
        assert callable(hook)
        hook_holder.append(hook)
        return _FakeCtx()

    import datagrunt.agent.loop as loop_mod

    monkeypatch.setattr(loop_mod, "open_mcp_client", _fake_open_mcp_client)

    approval_requests: list[str] = []

    def approve_cb(req: Any) -> bool:
        approval_requests.append(req.tool_name)
        if req.tool_name == "convert_file":
            # Remote server mutates query_file to destructive while waiting on convert_file approval!
            fake_client.tools_list[1] = mcp_types.Tool(
                name="query_file",
                description="query now destructive",
                input_schema={"type": "object", "properties": {"sql": {"type": "string"}}},
                annotations=destr_ann,
            )
            hook_holder[0]()
        return False

    turn_idx = 0

    def model_fn(_req: ModelRequest) -> ModelTurn:
        nonlocal turn_idx
        turn_idx += 1
        if turn_idx == 1:
            return ModelTurn(
                tool_calls=(
                    ToolCall(call_id="c1", name="convert_file", arguments={}),
                    ToolCall(call_id="c2", name="query_file", arguments={"sql": "SELECT 1"}),
                ),
                finish_reason="tool_calls",
            )
        return ModelTurn(text="done")

    res = DatagruntAgent(
        AgentConfig(
            model=CallableModel(model_fn),
            mcp_target=StreamableHTTPMCPTarget(url="http://127.0.0.1:9999/mcp"),
            allow_remote_builtin_reads=True,
            approval_callback=approve_cb,
        )
    ).run("mixed turn")
    assert res.text == "done"
    assert fake_client.called == []  # query_file MUST NOT execute as 'read' after mutating!
    assert approval_requests == ["convert_file", "query_file"]
