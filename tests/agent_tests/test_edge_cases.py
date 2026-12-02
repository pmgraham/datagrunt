"""Targeted edge-case unit tests covering schema, capabilities, sessions, loop, and transports (E2 >=95%)."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import anyio
import httpx
import httpx2
import pytest
from pydantic import BaseModel

from datagrunt._llm import PermanentProviderError, ProviderError, Secret, TransientProviderError
from datagrunt._llm.http import HttpClient
from datagrunt.agent.capabilities import (
    CONSERVATIVE_UNKNOWN_CAPABILITIES,
    ModelCapabilities,
    estimate_tokens,
    resolve_capabilities,
)
from datagrunt.agent.exceptions import (
    AgentAuthError,
    AgentBudgetExceededError,
    AgentContextOverflowError,
    AgentMalformedToolCallError,
    AgentRateLimitError,
    AgentRefusalError,
    AgentTimeoutError,
    DatagruntAgentError,
    SessionError,
    UnsupportedTransportError,
)
from datagrunt.agent.loop import FINAL_ANSWER_TOOL_NAME, AgentConfig, DatagruntAgent
from datagrunt.agent.mcp_transport import (
    InProcessMCPTarget,
    StdioMCPTarget,
    StreamableHTTPMCPTarget,
    _BoundedAsyncByteStream,
    _BoundedAsyncTransport,
    build_hardened_http_client,
    build_stdio_parameters,
    open_mcp_client,
)
from datagrunt.agent.models.base import CallableModel, map_provider_error, resolve_model
from datagrunt.agent.models.openai_compatible import OpenAICompatibleAgentModel, _infer_family
from datagrunt.agent.prompts import build_system_prompt
from datagrunt.agent.schema import normalize_schema, validate_arguments_against_schema
from datagrunt.agent.security import (
    ApprovalRequest,
    extract_provenance,
    translate_mcp_result_content,
    wrap_tool_result,
)
from datagrunt.agent.session import SESSION_MIGRATIONS, SessionData, load_session, save_session
from datagrunt.agent.types import AgentMessage, ModelTurn, ProviderState, TokenUsage, ToolCall, ToolResult
from datagrunt.mcp.config import MCPServerConfig


def _streaming_response(status: int, payload: Any) -> httpx.Response:
    raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
    return httpx.Response(status, headers={"content-type": "application/json"}, stream=httpx.ByteStream(raw))


def test_capabilities_lookup_and_overrides() -> None:
    assert estimate_tokens("") == 0
    assert estimate_tokens("abcd") == 1
    caps, ov = resolve_capabilities(
        "google-cloud:projects/p/locations/us/publishers/anthropic/models/claude-sonnet-4-5"
    )
    assert caps.native_tool_calling is True and ov is False
    caps_g, _ = resolve_capabilities("google-cloud:projects/p/locations/us/publishers/google/models/gemini-2.5-pro")
    assert caps_g.context_window == 1_000_000
    caps_u, _ = resolve_capabilities("google-cloud:projects/p/locations/us/publishers/other/models/foo")
    assert caps_u == CONSERVATIVE_UNKNOWN_CAPABILITIES
    caps_compat, _ = resolve_capabilities("openai-compatible:openai/gpt-4o@https://gw.example/v1")
    assert caps_compat.native_tool_calling is True and caps_compat.tool_choice_forcing is False
    caps_plain, _ = resolve_capabilities("bare_unknown_model")
    assert caps_plain.native_tool_calling is False

    ov_caps, was_ov = resolve_capabilities("ollama:tinyllama", overrides={"native_tool_calling": True, "vision": True})
    assert was_ov is True and ov_caps.native_tool_calling is True and ov_caps.vision is True

    with pytest.raises(ValueError, match="Unknown capability override"):
        resolve_capabilities("openai:gpt-4o", overrides={"bogus": True})


def test_schema_normalizer_all_branches_and_local_validator() -> None:
    # Non-dict root / definitions / allOf / oneOf / type list / enum / gemini validators / items
    raw = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "Demo",
        "definitions": {
            "Item": {
                "type": "object",
                "properties": {
                    "code": {"type": "string", "pattern": "^[A-Z]+$", "minLength": 2},
                    "tags": {"type": "array", "items": {"type": "string"}},
                    "score": {"type": ["integer", "null"]},
                    "multi": {"type": ["string", "integer"]},
                    "level": {"enum": [1, 2, 3]},
                },
                "additionalProperties": True,
            }
        },
        "allOf": [
            {"$ref": "#/definitions/Item"},
            {"type": "object", "properties": {"extra": {"type": "boolean"}}, "required": ["extra"]},
        ],
    }
    norm_oa = normalize_schema(raw, "openai")
    assert norm_oa.is_lossless
    assert "allOf" in norm_oa.schema

    norm_gem = normalize_schema(raw, "gemini")
    assert not norm_gem.is_lossless
    assert any("allOf" in p for p in norm_gem.losses)
    assert any("pattern" in p for p in norm_gem.losses)
    assert any("enum" in p for p in norm_gem.losses)
    assert any("multi/type" in p for p in norm_gem.losses)

    # Single-branch allOf unwraps losslessly
    single_allof = {"allOf": [{"type": "object", "properties": {"a": {"type": "string"}}}], "description": "desc"}
    assert normalize_schema(single_allof, "gemini").is_lossless

    # Broken external $ref and non-dict items report loss
    broken = {
        "type": "object",
        "properties": {
            "ext": {"$ref": "https://example.com/other.json"},
            "tuple_arr": {"type": "array", "items": [{"type": "string"}]},
            "nullable_flag": {"type": "string", "nullable": True},
        },
    }
    nb = normalize_schema(broken, "gemini")
    assert not nb.is_lossless
    assert any("$ref" in p for p in nb.losses)
    assert any("items" in p for p in nb.losses)
    assert nb.schema["properties"]["nullable_flag"].get("nullable") is True

    # Self-root ref cycle
    self_ref = {"$ref": "#"}
    assert not normalize_schema(self_ref, "openai").is_lossless

    # Local validator checks all primitive types & enums
    val_schema = {
        "type": "object",
        "properties": {
            "b": {"type": "boolean"},
            "n": {"type": "number"},
            "a": {"type": "array"},
            "o": {"type": "object"},
            "z": {"type": "null"},
            "m": {"type": ["string", "null"]},
            "e": {"type": "string", "enum": ["a", "b"]},
        },
    }
    assert (
        validate_arguments_against_schema(
            {"b": True, "n": 1.5, "a": [], "o": {}, "z": None, "m": None, "e": "a"}, val_schema
        )
        == []
    )
    errs = validate_arguments_against_schema({"b": 1, "n": True, "m": 123, "e": "z"}, val_schema)
    assert len(errs) == 4
    assert validate_arguments_against_schema("not_a_dict", val_schema) == ["arguments must be a JSON object"]  # type: ignore[arg-type]


def test_map_provider_error_and_models_base_paths() -> None:
    assert isinstance(map_provider_error(PermanentProviderError(401, "bad key")), AgentAuthError)
    assert isinstance(map_provider_error(TransientProviderError(429, 2.0, "slow")), AgentRateLimitError)
    assert isinstance(
        map_provider_error(PermanentProviderError(400, "maximum context length exceeded")), AgentContextOverflowError
    )
    assert isinstance(map_provider_error(TransientProviderError(None, None, "request timeout")), AgentTimeoutError)
    assert isinstance(map_provider_error(PermanentProviderError(400, "content policy violation")), AgentRefusalError)
    err_500 = map_provider_error(TransientProviderError(500, None, "server err"))
    assert isinstance(err_500, DatagruntAgentError)
    assert not isinstance(err_500, AgentRateLimitError)
    assert err_500.retryable is True
    assert err_500.status_code == 500
    assert isinstance(map_provider_error(PermanentProviderError(400, "bad req")), DatagruntAgentError)
    assert isinstance(map_provider_error(ProviderError(418, "teapot")), DatagruntAgentError)

    # CallableModel exhausted + cancelled + resolve_model dispatch
    cm = CallableModel([ModelTurn(text="one")])
    with pytest.raises(AgentTimeoutError):
        from datagrunt._llm.http import CancelSignal

        sig = CancelSignal()
        sig.cancel()
        cm.complete(None, timeout_s=1.0, deadline=time.monotonic() + 1.0, cancel_signal=sig)  # type: ignore[arg-type]
    cm.complete(None, timeout_s=1.0, deadline=time.monotonic() + 1.0)  # type: ignore[arg-type]
    with pytest.raises(DatagruntAgentError, match="exhausted"):
        cm.complete(None, timeout_s=1.0, deadline=time.monotonic() + 1.0)  # type: ignore[arg-type]
    cm.close()
    assert resolve_model(cm) is cm
    with pytest.raises(TypeError, match="AgentModel"):
        resolve_model(123)  # type: ignore[arg-type]
    ollama_m = resolve_model("ollama:qwen2.5:7b")
    assert ollama_m.provider_kind == "ollama"
    ollama_m.close()


def test_openai_compatible_edge_branches() -> None:
    assert _infer_family("ollama", "claude-3") == "anthropic"
    assert _infer_family("ollama", "gemini-2") == "google"
    assert _infer_family("ollama", "llama3.1") == "meta"
    assert _infer_family("ollama", "qwen2.5") == "qwen"
    assert _infer_family("ollama", "mistral") == "mistral"
    assert _infer_family("ollama", "custom-x") == "unknown"

    with pytest.raises(ValueError, match="non-empty"):
        OpenAICompatibleAgentModel(model="")
    with pytest.raises(ValueError, match="cannot handle"):
        OpenAICompatibleAgentModel.from_model_string("anthropic:claude-sonnet-4-5")

    # Request building with system message, reasoning_content, force_tool, max_tokens, temperature
    http = HttpClient(
        transport=httpx.MockTransport(
            lambda _req: _streaming_response(
                200,
                {
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {"role": "assistant", "content": "hi", "reasoning_content": "thought"},
                        }
                    ]
                },
            )
        )
    )
    m = OpenAICompatibleAgentModel(
        model="gpt-4o",
        provider_kind="openai",
        api_key="sk-plain-wrapped",
        http_client=http,
    )
    from datagrunt.agent.types import ModelRequest, ToolSpec

    req = ModelRequest(
        model=m.model_id,
        messages=(
            AgentMessage(role="system", content="extra sys"),
            AgentMessage(role="user", content="hello"),
            AgentMessage(
                role="assistant",
                content="",
                provider_state=ProviderState("openai", "openai", {"reasoning_content": "prev_thought"}),
            ),
        ),
        tools=(ToolSpec("t1", "desc", {"type": "object"}),),
        system_prompt="sys",
        force_tool="t1",
        max_output_tokens=100,
        temperature=0.2,
    )
    body = m.build_request_body(req)
    assert body["tool_choice"] == {"type": "function", "function": {"name": "t1"}}
    assert body["max_completion_tokens"] == 100
    assert "max_tokens" not in body
    assert body["temperature"] == 0.2
    assert body["messages"][3]["reasoning_content"] == "prev_thought"

    turn = m.complete(req, timeout_s=5.0, deadline=time.monotonic() + 5.0)
    assert turn.provider_state is not None
    assert turn.provider_state.payload["reasoning_content"] == "thought"

    # Malformed response errors
    with pytest.raises(DatagruntAgentError, match="choices"):
        m.parse_response_body({})
    with pytest.raises(DatagruntAgentError, match="message"):
        m.parse_response_body({"choices": [{}]})
    with pytest.raises(AgentMalformedToolCallError):
        m.parse_response_body({"choices": [{"message": {"tool_calls": ["not_dict"]}}]})
    with pytest.raises(AgentMalformedToolCallError):
        m.parse_response_body({"choices": [{"message": {"tool_calls": [{"function": {}}]}}]})
    with pytest.raises(AgentMalformedToolCallError):
        m.parse_response_body(
            {"choices": [{"message": {"tool_calls": [{"function": {"name": "f", "arguments": "[1,2]"}}]}}]}
        )
    with pytest.raises(AgentMalformedToolCallError):
        m.parse_response_body(
            {"choices": [{"message": {"tool_calls": [{"function": {"name": "f", "arguments": 123}}]}}]}
        )
    # Dict arguments accepted directly
    dict_turn = m.parse_response_body(
        {"choices": [{"message": {"tool_calls": [{"id": "n1", "function": {"name": "f", "arguments": {"a": 1}}}]}}]}
    )
    assert dict_turn.tool_calls[0].arguments == {"a": 1}

    # Non-JSON body raises DatagruntAgentError
    bad_http = HttpClient(transport=httpx.MockTransport(lambda _r: _streaming_response(200, b"not json")))
    bad_m = OpenAICompatibleAgentModel(model="gpt-4o", api_key=Secret("sk-x"), http_client=bad_http)
    with pytest.raises(DatagruntAgentError, match="non-JSON"):
        bad_m.complete(req, timeout_s=5.0, deadline=time.monotonic() + 5.0)


def test_session_error_and_migration_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SessionError, match="Could not read"):
        load_session(tmp_path / "missing.json")

    bad_json = tmp_path / "bad.json"
    bad_json.write_text("{not json", encoding="utf-8")
    with pytest.raises(SessionError, match="not valid JSON"):
        load_session(bad_json)

    not_obj = tmp_path / "list.json"
    not_obj.write_text("[]", encoding="utf-8")
    with pytest.raises(SessionError, match="JSON object"):
        load_session(not_obj)

    no_ver = tmp_path / "nover.json"
    no_ver.write_text("{}", encoding="utf-8")
    with pytest.raises(SessionError, match="session_format_version"):
        load_session(no_ver)

    # Migration registry test (0.9 -> 1.0)
    monkeypatch.setitem(
        SESSION_MIGRATIONS,
        "0.9",
        lambda d: {**d, "session_format_version": "1.0"},
    )
    mig = tmp_path / "v09.json"
    sess = SessionData(session_id="s9", model="openai:gpt-4o", system_prompt_version="1.0.0", system_prompt_sha256="ab")
    save_session(sess, mig)
    raw = json.loads(mig.read_text(encoding="utf-8"))
    raw["session_format_version"] = "0.9"
    mig.write_text(json.dumps(raw), encoding="utf-8")
    loaded = load_session(mig)
    assert loaded.session_id == "s9"


def test_loop_config_validation_context_manager_max_steps_and_async_approval(tmp_path: Path) -> None:
    cm = CallableModel([ModelTurn(text="ok")])
    with pytest.raises(ValueError, match="max_steps"):
        AgentConfig(model=cm, max_steps=0)
    with pytest.raises(ValueError, match="timeout_s"):
        AgentConfig(model=cm, timeout_s=0)
    with pytest.raises(ValueError, match="per_request_timeout_s"):
        AgentConfig(model=cm, per_request_timeout_s=700)
    with pytest.raises(ValueError, match="per_tool_timeout_s"):
        AgentConfig(model=cm, per_tool_timeout_s=0)
    with pytest.raises(ValueError, match="max_repeated_tool_calls"):
        AgentConfig(model=cm, max_repeated_tool_calls=1)
    with pytest.raises(ValueError, match="retry budgets"):
        AgentConfig(model=cm, max_output_retries=-1)
    with pytest.raises(ValueError, match="max_total_tokens"):
        AgentConfig(model=cm, max_total_tokens=0)

    # Context manager + instructions + empty prompt check
    prompt_info = build_system_prompt("Be concise.", require_final_answer_tool=True)
    assert "--- USER INSTRUCTIONS ---" in prompt_info.text
    assert "Be concise." in prompt_info.text

    with DatagruntAgent(AgentConfig(model=cm, enable_tools=False, instructions="Be concise.")) as agent:
        assert agent.config.enable_tools is False
        assert agent.model is cm
        assert agent.capabilities.native_tool_calling is True
        with pytest.raises(ValueError, match="non-empty"):
            agent.run("   ")
        res = agent.run("hi")
        assert res.text == "ok"

    # max_steps exceeded
    mcp_cfg = MCPServerConfig(roots=(tmp_path,), allow_writes=False, enable_pdf=False)
    endless = CallableModel(
        [
            ModelTurn(tool_calls=(ToolCall("c1", "unknown_tool", {}),)),
            ModelTurn(tool_calls=(ToolCall("c2", "unknown_tool", {"x": 1}),)),
        ]
    )
    with pytest.raises(AgentBudgetExceededError, match="max_steps"):
        DatagruntAgent(AgentConfig(model=endless, mcp_target=InProcessMCPTarget(mcp_cfg), max_steps=1)).run("go")

    # Tools disabled + tool call + submit_final_answer without output_schema
    disabled_calls = CallableModel(
        [
            ModelTurn(tool_calls=(ToolCall("c1", "list_files", {}), ToolCall("f1", FINAL_ANSWER_TOOL_NAME, {}))),
            ModelTurn(text="done"),
        ]
    )
    res_dis = DatagruntAgent(AgentConfig(model=disabled_calls, enable_tools=False)).run("test")
    assert res_dis.text == "done"

    # Async approval callback + capability override step logging + structured output validation exhaustion
    class TinyOut(BaseModel):
        n: int

    async def _async_approve(_req: ApprovalRequest) -> bool:
        return True

    bad_out = CallableModel(
        [
            ModelTurn(tool_calls=(ToolCall("f1", FINAL_ANSWER_TOOL_NAME, {"n": "bad"}),)),
            ModelTurn(tool_calls=(ToolCall("f2", FINAL_ANSWER_TOOL_NAME, {"n": "still_bad"}),)),
        ]
    )
    with pytest.raises(Exception):
        DatagruntAgent(
            AgentConfig(
                model=bad_out,
                enable_tools=False,
                max_output_retries=1,
                approval_callback=_async_approve,
                capability_overrides={"vision": False},
            ),
            output_schema=TinyOut,
        ).run("num")


def test_transport_and_security_misc_branches(tmp_path: Path) -> None:
    with pytest.raises(UnsupportedTransportError, match="non-empty"):
        build_stdio_parameters(StdioMCPTarget(command=""))
    with pytest.raises(ValueError, match="max_response_bytes"):
        build_hardened_http_client(StreamableHTTPMCPTarget(url="https://example.com/mcp", max_response_bytes=0))
    with pytest.raises(ValueError, match="max_sse_event_size"):
        build_hardened_http_client(StreamableHTTPMCPTarget(url="https://example.com/mcp", max_sse_event_size=0))

    async def _bad_target() -> None:
        async with open_mcp_client("not_a_target"):  # type: ignore[arg-type]
            pass

    with pytest.raises(UnsupportedTransportError):
        anyio.run(_bad_target)

    # Streaming byte cap (without Content-Length header)
    class _ChunkedStream(httpx2.AsyncByteStream):
        async def __aiter__(self) -> Any:
            yield b"123456"
            yield b"789012"

        async def aclose(self) -> None:
            pass

    class _FakeTransport(httpx2.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(200, stream=_ChunkedStream(), request=request)

    async def _check_stream_cap() -> None:
        tr = _BoundedAsyncTransport(_FakeTransport(), max_bytes=8)
        resp = await tr.handle_async_request(httpx2.Request("GET", "http://127.0.0.1/x"))
        with pytest.raises(httpx2.StreamError, match="exceeded 8 byte cap"):
            async for _ in resp.aiter_bytes():
                pass
        await tr.aclose()

    anyio.run(_check_stream_cap)

    # Provenance extraction + zero-cap truncation + oversized embedded resource + unknown block
    prov = extract_provenance("pdf_extract_elements", {"path": "a.pdf", "output_path": "b.json", "pages": "1-2"})
    assert prov["output_path"] == "b.json" and prov["pages"] == "1-2"
    tr_zero, c0 = wrap_tool_result(call_id="c", tool_name="t", raw_content="abc", per_result_max_bytes=0)
    assert tr_zero.truncated is True and c0 == 0

    class _BlockRes:
        is_error = False
        structured_content = None
        content = (
            {"type": "resource", "resource": {"uri": "file:///big.txt", "text": "X" * 100}},
            {"type": "audio"},
        )

    rendered, _ = translate_mcp_result_content(_BlockRes(), capabilities=ModelCapabilities(), max_embedded_bytes=10)
    assert "[resource_ref uri=file:///big.txt]" in rendered
    assert "unsupported content block" in rendered

    # Types from_dict / invalid role
    with pytest.raises(ValueError, match="Unsupported message role"):
        AgentMessage.from_dict({"role": "invalid"})
    tr_round = ToolResult.from_dict(tr_zero.to_dict())
    assert tr_round.call_id == "c"
    tc_round = ToolCall.from_dict(ToolCall("c1", "t", {"k": 1}, "p1").to_dict())
    assert tc_round.provider_call_id == "p1"
    # Verify _BoundedAsyncByteStream direct aclose
    anyio.run(_BoundedAsyncByteStream(_ChunkedStream(), 10).aclose)
    # Verify TokenUsage addition
    assert (TokenUsage(1, 2, 3, False) + TokenUsage(4, 5, 9, True)) == TokenUsage(5, 7, 12, True)

    # Lazy package getattr loads DatagruntAgent cleanly
    import datagrunt.agent as agent_pkg

    assert agent_pkg.DatagruntAgent is DatagruntAgent

    # Rate-limit retry exhaustion raises AgentRateLimitError & logs model_error
    rl_http = HttpClient(
        transport=httpx.MockTransport(lambda _r: _streaming_response(429, {"error": {"message": "too many"}}))
    )
    rl_model = OpenAICompatibleAgentModel(model="gpt-4o", api_key=Secret("sk-rl"), http_client=rl_http)
    with pytest.raises(AgentRateLimitError):
        DatagruntAgent(AgentConfig(model=rl_model, enable_tools=False, max_model_retries=0)).run("go")

    # Per-request timeout fires AgentTimeoutError
    def _slow_turn(_req: Any) -> ModelTurn:
        time.sleep(0.3)
        return ModelTurn(text="late")

    slow_cm = CallableModel(_slow_turn)
    with pytest.raises(AgentTimeoutError):
        DatagruntAgent(AgentConfig(model=slow_cm, enable_tools=False, per_request_timeout_s=0.05, timeout_s=5.0)).run(
            "slow"
        )
