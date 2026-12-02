"""Milestone 2 conformance tests for Anthropic (+ Vertex) and Gemini (+ Vertex) adapters (#528)."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from pydantic import BaseModel

from datagrunt._llm import ANTHROPIC_VERSION, GoogleCloudAuth, GoogleCloudTarget, Secret
from datagrunt._llm.http import HttpClient
from datagrunt.agent.exceptions import (
    AgentAuthError,
    AgentMalformedToolCallError,
    AgentRefusalError,
    DatagruntAgentError,
)
from datagrunt.agent.loop import FINAL_ANSWER_TOOL_NAME, AgentConfig, DatagruntAgent
from datagrunt.agent.mcp_transport import InProcessMCPTarget
from datagrunt.agent.models.anthropic import AnthropicAgentModel
from datagrunt.agent.models.base import resolve_model
from datagrunt.agent.models.gemini import GeminiAgentModel
from datagrunt.agent.types import AgentMessage, ModelRequest, ProviderState, TokenUsage, ToolSpec
from datagrunt.mcp.config import MCPServerConfig


def _mock_http(
    responses: list[tuple[int, Any]],
    captured: list[tuple[str, dict[str, str], dict[str, Any]]],
) -> HttpClient:
    idx = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal idx
        captured.append((str(request.url), dict(request.headers), json.loads(request.content.decode("utf-8"))))
        status, payload = responses[idx]
        idx += 1
        raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
        return httpx.Response(status, headers={"content-type": "application/json"}, stream=httpx.ByteStream(raw))

    return HttpClient(transport=httpx.MockTransport(_handler))


class RowCountAnswer(BaseModel):
    row_count: int
    note: str | None = None


@pytest.mark.parametrize("provider", ["anthropic", "anthropic_vertex", "gemini", "gemini_vertex"])
def test_multi_provider_tool_call_structured_output_and_continuity(tmp_path: Path, provider: str) -> None:
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("k,v\na,1\nb,2\n", encoding="utf-8")
    mcp_cfg = MCPServerConfig(roots=(tmp_path,), allow_writes=False, enable_pdf=False)
    captured: list[tuple[str, dict[str, str], dict[str, Any]]] = []

    if provider.startswith("anthropic"):
        http = _mock_http(
            [
                (
                    200,
                    {
                        "stop_reason": "tool_use",
                        "content": [
                            {"type": "thinking", "thinking": "Inspect the CSV first.", "signature": "sig-anth-1"},
                            {
                                "type": "tool_use",
                                "id": "toolu_1",
                                "name": "inspect_file",
                                "input": {"path": str(csv_path)},
                            },
                        ],
                        "usage": {"input_tokens": 12, "output_tokens": 8},
                    },
                ),
                (
                    200,
                    {
                        "stop_reason": "tool_use",
                        "content": [
                            {
                                "type": "tool_use",
                                "id": "toolu_2",
                                "name": FINAL_ANSWER_TOOL_NAME,
                                "input": {"row_count": 2, "note": "verified"},
                            }
                        ],
                        "usage": {"input_tokens": 25, "output_tokens": 10},
                    },
                ),
            ],
            captured,
        )
        if provider == "anthropic":
            model: Any = AnthropicAgentModel(model="claude-sonnet-4-5", api_key=Secret("sk-ant-test"), http_client=http)
        else:
            model = AnthropicAgentModel.google_cloud(
                model="claude-sonnet-4-5@20250929",
                target=GoogleCloudTarget(project="my-gcp-proj", location="us-east5"),
                auth=GoogleCloudAuth(token=lambda: "fake-gcp-oauth-token"),
                http_client=http,
            )
    else:
        http = _mock_http(
            [
                (
                    200,
                    {
                        "candidates": [
                            {
                                "finishReason": "STOP",
                                "content": {
                                    "role": "model",
                                    "parts": [
                                        {"text": "thinking...", "thought": True, "thoughtSignature": "sig-gem-1"},
                                        {"functionCall": {"name": "inspect_file", "args": {"path": str(csv_path)}}},
                                    ],
                                },
                            }
                        ],
                        "usageMetadata": {"promptTokenCount": 14, "candidatesTokenCount": 6, "totalTokenCount": 20},
                    },
                ),
                (
                    200,
                    {
                        "candidates": [
                            {
                                "finishReason": "STOP",
                                "content": {
                                    "role": "model",
                                    "parts": [
                                        {
                                            "functionCall": {
                                                "name": FINAL_ANSWER_TOOL_NAME,
                                                "args": {"row_count": 2, "note": "verified"},
                                            }
                                        }
                                    ],
                                },
                            }
                        ],
                        "usageMetadata": {"promptTokenCount": 30, "candidatesTokenCount": 10, "totalTokenCount": 40},
                    },
                ),
            ],
            captured,
        )
        if provider == "gemini":
            model = GeminiAgentModel(model="gemini-2.5-pro", api_key=Secret("fake-gemini-key"), http_client=http)
        else:
            model = GeminiAgentModel.google_cloud(
                model="gemini-2.5-pro",
                target=GoogleCloudTarget.express(),
                auth=GoogleCloudAuth(api_key=Secret("fake-express-key")),
                http_client=http,
            )

    agent = DatagruntAgent(
        AgentConfig(model=model, mcp_target=InProcessMCPTarget(mcp_cfg)),
        output_schema=RowCountAnswer,
    )
    result = agent.run("Count rows in data.csv")
    assert isinstance(result.output, RowCountAnswer)
    assert result.output.row_count == 2
    assert result.output.note == "verified"
    assert str(csv_path) in result.inspected_files
    assert result.usage.estimated is False
    assert result.usage.total_tokens > 0

    # Verify wire-level auth & continuity echo on second turn (I17)
    url1, headers1, body1 = captured[0]
    _url2, _headers2, body2 = captured[1]
    if provider == "anthropic":
        assert headers1["x-api-key"] == "sk-ant-test"
        assert body1["model"] == "claude-sonnet-4-5"
        # Thinking block echoed back on turn 2
        asst_blocks = body2["messages"][1]["content"]
        assert any(b.get("type") == "thinking" and b.get("signature") == "sig-anth-1" for b in asst_blocks)
    elif provider == "anthropic_vertex":
        parsed_url = urlsplit(url1)
        assert parsed_url.scheme == "https"
        assert parsed_url.hostname == "us-east5-aiplatform.googleapis.com"
        assert parsed_url.path.endswith(":rawPredict")
        assert headers1["authorization"] == "Bearer fake-gcp-oauth-token"
        assert body1["anthropic_version"] == ANTHROPIC_VERSION
        assert "model" not in body1
    elif provider == "gemini":
        assert headers1["x-goog-api-key"] == "fake-gemini-key"
        assert urlsplit(url1).path.endswith(":generateContent")
        # Thought signature echoed back on turn 2
        model_parts = body2["contents"][1]["parts"]
        assert any(p.get("thoughtSignature") == "sig-gem-1" for p in model_parts)
    elif provider == "gemini_vertex":
        parsed_url = urlsplit(url1)
        assert parsed_url.scheme == "https"
        assert parsed_url.hostname == "aiplatform.googleapis.com"
        assert parsed_url.path == "/v1/publishers/google/models/gemini-2.5-pro:generateContent"
        assert headers1["x-goog-api-key"] == "fake-express-key"


def test_anthropic_adapter_errors_and_lazy_resolve(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-env-key")
    resolved = resolve_model("anthropic:claude-sonnet-4-5")
    assert resolved.provider_kind == "anthropic"
    assert resolved.dialect == "anthropic"
    resolved.close()

    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    with pytest.raises(AgentAuthError):
        AnthropicAgentModel(model="claude-sonnet-4-5")
    with pytest.raises(AgentAuthError):
        AnthropicAgentModel(model="claude-sonnet-4-5", base_url="https://gw.example/v1")
    with pytest.raises(AgentAuthError):
        AnthropicAgentModel(
            model="claude-sonnet-4-5",
            google_cloud_target=GoogleCloudTarget(project="my-gcp-proj", location="us-east5"),
            google_cloud_auth=None,
        )
    with pytest.raises(ValueError, match="non-empty"):
        AnthropicAgentModel(model="")
    with pytest.raises(ValueError, match="cannot handle"):
        AnthropicAgentModel.from_model_string("openai:gpt-4o")

    m = AnthropicAgentModel(model="claude-sonnet-4-5", api_key="sk-ant-direct")
    with pytest.raises(AgentRefusalError):
        m.parse_response_body({"stop_reason": "refusal", "content": []})
    with pytest.raises(DatagruntAgentError, match="content"):
        m.parse_response_body({"stop_reason": "end_turn"})
    with pytest.raises(AgentMalformedToolCallError):
        m.parse_response_body({"content": [{"type": "tool_use", "id": "1", "input": {}}]})
    with pytest.raises(AgentMalformedToolCallError):
        m.parse_response_body({"content": [{"type": "tool_use", "id": "1", "name": "f", "input": "bad"}]})

    # Verify force_tool, system message, empty assistant turn, temperature, and non-JSON error
    req = ModelRequest(
        model=m.model_id,
        messages=(AgentMessage(role="system", content="s2"), AgentMessage(role="assistant", content="")),
        tools=(ToolSpec("t1", "d", {"type": "object"}),),
        system_prompt="s1",
        force_tool="t1",
        max_output_tokens=200,
        temperature=0.1,
    )
    body = m.build_request_body(req)
    assert body["tool_choice"] == {"type": "tool", "name": "t1"}
    assert body["temperature"] == 0.1
    assert "s1" in body["system"] and "s2" in body["system"]
    m.close()

    bad_http = _mock_http([(200, b"not json")], [])
    m_bad = AnthropicAgentModel(model="claude-sonnet-4-5", api_key=Secret("sk-x"), http_client=bad_http)
    with pytest.raises(DatagruntAgentError, match="non-JSON"):
        m_bad.complete(req, timeout_s=5.0, deadline=time.monotonic() + 5.0)
    err_http = _mock_http([(401, {"error": {"message": "bad key"}})], [])
    m_err = AnthropicAgentModel(model="claude-sonnet-4-5", api_key=Secret("sk-x"), http_client=err_http)
    with pytest.raises(AgentAuthError):
        m_err.complete(req, timeout_s=5.0, deadline=time.monotonic() + 5.0)


def test_gemini_adapter_errors_and_lazy_resolve(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "AIza-env-key")
    resolved = resolve_model("gemini:gemini-2.5-pro")
    assert resolved.provider_kind == "gemini"
    assert resolved.dialect == "gemini"
    resolved.close()

    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    with pytest.raises(AgentAuthError):
        GeminiAgentModel(model="gemini-2.5-pro")
    with pytest.raises(AgentAuthError):
        GeminiAgentModel(model="gemini-2.5-pro", base_url="https://gw.example/v1")
    with pytest.raises(AgentAuthError):
        GeminiAgentModel(
            model="gemini-2.5-pro",
            google_cloud_target=GoogleCloudTarget.express(),
            google_cloud_auth=None,
        )
    with pytest.raises(ValueError, match="non-empty"):
        GeminiAgentModel(model="")
    with pytest.raises(ValueError, match="cannot handle"):
        GeminiAgentModel.from_model_string("openai:gpt-4o")

    m = GeminiAgentModel(model="gemini-2.5-pro", api_key="AIza-direct")
    with pytest.raises(AgentRefusalError, match="SAFETY"):
        m.parse_response_body({"promptFeedback": {"blockReason": "SAFETY"}})
    with pytest.raises(AgentRefusalError, match="SAFETY"):
        m.parse_response_body({"candidates": [{"finishReason": "SAFETY", "content": {"parts": []}}]})
    with pytest.raises(DatagruntAgentError, match="candidates"):
        m.parse_response_body({})
    with pytest.raises(AgentMalformedToolCallError):
        m.parse_response_body({"candidates": [{"content": {"parts": [{"functionCall": {}}]}}]})
    with pytest.raises(AgentMalformedToolCallError):
        m.parse_response_body(
            {"candidates": [{"content": {"parts": [{"functionCall": {"name": "f", "args": "bad"}}]}}]}
        )

    req = ModelRequest(
        model=m.model_id,
        messages=(
            AgentMessage(role="system", content="s2"),
            AgentMessage(
                role="assistant",
                content="",
                provider_state=ProviderState("other", "other", {"raw_parts": []}),
            ),
        ),
        tools=(ToolSpec("t1", "d", {"type": "object"}),),
        system_prompt="s1",
        force_tool="t1",
        max_output_tokens=200,
        temperature=0.2,
    )
    body = m.build_request_body(req)
    assert body["toolConfig"]["functionCallingConfig"]["mode"] == "ANY"
    assert body["generationConfig"] == {"maxOutputTokens": 200, "temperature": 0.2}
    m.close()

    bad_http = _mock_http([(200, b"not json")], [])
    m_bad = GeminiAgentModel(model="gemini-2.5-pro", api_key=Secret("AIza-x"), http_client=bad_http)
    with pytest.raises(DatagruntAgentError, match="non-JSON"):
        m_bad.complete(req, timeout_s=5.0, deadline=time.monotonic() + 5.0)
    err_http = _mock_http([(403, {"error": {"message": "forbidden"}})], [])
    m_err = GeminiAgentModel(model="gemini-2.5-pro", api_key=Secret("AIza-x"), http_client=err_http)
    with pytest.raises(AgentAuthError):
        m_err.complete(req, timeout_s=5.0, deadline=time.monotonic() + 5.0)
    assert TokenUsage(1, 2, 3, False).total_tokens == 3
