"""Pure-``httpx`` Anthropic Messages + Vertex AI Claude tool-calling adapter (#528).

Reuses :mod:`datagrunt._llm` (:class:`HttpClient`, :class:`CancelSignal`,
:class:`_Secret`, :class:`GoogleCloudTarget`, :class:`GoogleCloudAuth`,
:data:`ANTHROPIC_VERSION`) with zero vendor SDKs.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from typing import Any

from datagrunt._llm import (
    ANTHROPIC_VERSION,
    GoogleCloudAuth,
    GoogleCloudTarget,
    ProviderError,
    _Secret,
    api_key_from_env,
    check_access,
    check_endpoint,
    endpoint_model_id,
    model_id_for,
    parse_model_string,
)
from datagrunt._llm.http import CancelSignal, HeaderValue, HttpClient
from datagrunt.agent.exceptions import (
    AgentAuthError,
    AgentMalformedToolCallError,
    AgentRefusalError,
    DatagruntAgentError,
)
from datagrunt.agent.models.base import map_provider_error
from datagrunt.agent.schema import normalize_schema
from datagrunt.agent.types import (
    Dialect,
    ModelRequest,
    ModelTurn,
    ProviderState,
    TokenUsage,
    ToolCall,
)

__all__ = ["ANTHROPIC_BASE_URL", "AnthropicAgentModel"]

ANTHROPIC_BASE_URL = "https://api.anthropic.com/v1"
_ANTHROPIC_KEY_ENV = "ANTHROPIC_API_KEY"
_ANTHROPIC_API_VERSION = "2023-06-01"
_DEFAULT_MAX_TOKENS = 4096
_THINKING_BUDGETS: dict[str, int] = {
    "low": 1024,
    "medium": 4096,
    "high": 8192,
    "xhigh": 16384,
}


class AnthropicAgentModel:
    """Non-streaming Anthropic Messages (+ Vertex AI ``rawPredict``) tool-calling adapter."""

    def __init__(
        self,
        *,
        model: str,
        api_key: str | _Secret | None = None,
        base_url: str | None = None,
        allow_insecure_http: bool = False,
        extra_headers: Mapping[str, str] | None = None,
        http_client: HttpClient | None = None,
        google_cloud_target: GoogleCloudTarget | None = None,
        google_cloud_auth: GoogleCloudAuth | None = None,
    ) -> None:
        if not model or not isinstance(model, str):
            raise ValueError("model must be a non-empty string")
        self._model = model
        self._provider_kind = "anthropic"
        self._model_family = "anthropic"
        self._gc_target = google_cloud_target
        self._gc_auth = google_cloud_auth
        self._extra_headers = dict(extra_headers or {})
        self._owns_client = http_client is None
        self._http = http_client or HttpClient(allow_insecure_http=allow_insecure_http)

        if google_cloud_target is not None:
            if google_cloud_auth is None:
                raise AgentAuthError("Vertex AI Claude requires GoogleCloudAuth(token=...) credentials.")
            check_access(google_cloud_target, google_cloud_auth, interface="rawPredict")
            self._endpoint_url = google_cloud_target.publisher_model_url("anthropic", model, "rawPredict")
            self._model_id = model_id_for(google_cloud_target, "anthropic", model)
            self._secret: _Secret | None = None
        else:
            resolved_base = check_endpoint(
                base_url if base_url is not None else ANTHROPIC_BASE_URL,
                allow_insecure_http=allow_insecure_http,
            )
            self._endpoint_url = f"{resolved_base}/messages"
            self._model_id = endpoint_model_id("anthropic", model, resolved_base)
            if isinstance(api_key, _Secret):
                self._secret = api_key
            elif isinstance(api_key, str) and api_key:
                self._secret = _Secret(api_key)
            elif resolved_base == check_endpoint(ANTHROPIC_BASE_URL):
                env_key = api_key_from_env(_ANTHROPIC_KEY_ENV)
                if env_key is None:
                    raise AgentAuthError(
                        f"Missing Anthropic API key: set {_ANTHROPIC_KEY_ENV} or pass api_key explicitly."
                    )
                self._secret = env_key
            else:
                raise AgentAuthError("Custom Anthropic gateway requires an explicit api_key.")

    @classmethod
    def from_model_string(
        cls,
        spec: str,
        *,
        api_key: str | _Secret | None = None,
        base_url: str | None = None,
        allow_insecure_http: bool = False,
        extra_headers: Mapping[str, str] | None = None,
        http_client: HttpClient | None = None,
    ) -> AnthropicAgentModel:
        parsed = parse_model_string(spec)
        if parsed.kind != "anthropic":
            raise ValueError(f"AnthropicAgentModel cannot handle provider kind {parsed.kind!r}")
        return cls(
            model=parsed.model,
            api_key=api_key,
            base_url=base_url,
            allow_insecure_http=allow_insecure_http,
            extra_headers=extra_headers,
            http_client=http_client,
        )

    @classmethod
    def google_cloud(
        cls,
        *,
        model: str,
        target: GoogleCloudTarget,
        auth: GoogleCloudAuth,
        extra_headers: Mapping[str, str] | None = None,
        http_client: HttpClient | None = None,
    ) -> AnthropicAgentModel:
        """Construct an Anthropic Claude adapter targeting Vertex AI ``rawPredict``."""
        return cls(
            model=model,
            google_cloud_target=target,
            google_cloud_auth=auth,
            extra_headers=extra_headers,
            http_client=http_client,
        )

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def provider_kind(self) -> str:
        return self._provider_kind

    @property
    def model_family(self) -> str:
        return self._model_family

    @property
    def dialect(self) -> Dialect:
        return "anthropic"

    def _headers(self) -> dict[str, HeaderValue]:
        headers: dict[str, HeaderValue] = dict(self._extra_headers)
        if self._gc_auth is not None:
            headers.update(self._gc_auth.headers())
        else:
            headers["anthropic-version"] = _ANTHROPIC_API_VERSION
            if self._secret is not None:
                headers["x-api-key"] = self._secret
        return headers

    def build_request_body(self, request: ModelRequest) -> dict[str, Any]:
        """Translate canonical ``ModelRequest`` into Anthropic Messages / Vertex ``rawPredict`` JSON."""
        wire_messages: list[dict[str, Any]] = []
        call_id_to_wire: dict[str, str] = {}
        system_parts: list[str] = []
        if request.system_prompt:
            system_parts.append(request.system_prompt)

        pending_tool_results: list[dict[str, Any]] = []

        def _flush_tool_results() -> None:
            if pending_tool_results:
                wire_messages.append({"role": "user", "content": list(pending_tool_results)})
                pending_tool_results.clear()

        for msg in request.messages:
            if msg.role == "system":
                if msg.content:
                    system_parts.append(msg.content)
                continue
            if msg.role == "tool" and msg.tool_result is not None:
                wire_id = call_id_to_wire.get(msg.tool_result.call_id, msg.tool_result.call_id)
                pending_tool_results.append(
                    {
                        "type": "tool_result",
                        "tool_use_id": wire_id,
                        "content": msg.tool_result.content,
                        "is_error": msg.tool_result.is_error,
                    }
                )
                continue

            _flush_tool_results()
            if msg.role == "user":
                wire_messages.append({"role": "user", "content": msg.content})
            elif msg.role == "assistant":
                blocks: list[dict[str, Any]] = []
                # I17: Echo opaque thinking/redacted_thinking blocks verbatim on same-provider resume
                if (
                    msg.provider_state is not None
                    and msg.provider_state.matches(self._provider_kind, self._model_family)
                    and isinstance(msg.provider_state.payload.get("thinking_blocks"), list)
                ):
                    for tb in msg.provider_state.payload["thinking_blocks"]:
                        if isinstance(tb, dict):
                            blocks.append(dict(tb))
                if msg.content:
                    blocks.append({"type": "text", "text": msg.content})
                for tc in msg.tool_calls:
                    wire_id = tc.provider_call_id or tc.call_id
                    call_id_to_wire[tc.call_id] = wire_id
                    blocks.append(
                        {
                            "type": "tool_use",
                            "id": wire_id,
                            "name": tc.name,
                            "input": dict(tc.arguments),
                        }
                    )
                if blocks:
                    wire_messages.append({"role": "assistant", "content": blocks})

        _flush_tool_results()

        body: dict[str, Any] = {
            "max_tokens": request.max_output_tokens or _DEFAULT_MAX_TOKENS,
            "messages": wire_messages,
        }
        if self._gc_target is not None:
            body["anthropic_version"] = ANTHROPIC_VERSION
        else:
            body["model"] = self._model

        if system_parts:
            body["system"] = "\n\n".join(system_parts)

        thinking_enabled = False
        if request.thinking_level is not None:
            budget = _THINKING_BUDGETS.get(request.thinking_level.lower())
            if budget is not None:
                if request.max_output_tokens is not None and request.max_output_tokens <= budget:
                    raise ValueError(
                        f"max_output_tokens ({request.max_output_tokens}) must exceed Anthropic thinking "
                        f"budget_tokens ({budget}) for thinking_level={request.thinking_level!r}"
                    )
                body["thinking"] = {"type": "enabled", "budget_tokens": budget}
                thinking_enabled = True
                if body["max_tokens"] <= budget:
                    body["max_tokens"] = budget + _DEFAULT_MAX_TOKENS

        if request.tools:
            body["tools"] = [
                {
                    "name": tool.name,
                    "description": tool.description,
                    "input_schema": normalize_schema(tool.input_schema, "anthropic").schema,
                }
                for tool in request.tools
            ]
            if request.force_tool and not thinking_enabled:
                body["tool_choice"] = {"type": "tool", "name": request.force_tool}
            else:
                # Anthropic rejects forced tool_choice ("type": "tool") when extended thinking is enabled;
                # use "auto" and rely on the agent loop's structured-output prompt + retry contract.
                body["tool_choice"] = {"type": "auto"}

        if request.temperature is not None and not thinking_enabled:
            body["temperature"] = request.temperature
        return body

    def parse_response_body(self, payload: Mapping[str, Any]) -> ModelTurn:
        """Translate Anthropic Messages JSON into a canonical ``ModelTurn``."""
        stop_reason = str(payload.get("stop_reason") or "end_turn")
        if stop_reason == "refusal":
            raise AgentRefusalError("Anthropic model refused request (stop_reason=refusal)")

        content = payload.get("content")
        if not isinstance(content, list):
            raise DatagruntAgentError("Anthropic response missing 'content' list")

        text_parts: list[str] = []
        calls: list[ToolCall] = []
        thinking_blocks: list[dict[str, Any]] = []

        for idx, block in enumerate(content):
            if not isinstance(block, dict):
                continue
            btype = block.get("type")
            if btype == "text":
                text_parts.append(str(block.get("text") or ""))
            elif btype in ("thinking", "redacted_thinking"):
                thinking_blocks.append(dict(block))
            elif btype == "tool_use":
                name = block.get("name")
                if not isinstance(name, str) or not name:
                    raise AgentMalformedToolCallError(f"Anthropic tool_use[{idx}] missing name")
                raw_input = block.get("input", {})
                if not isinstance(raw_input, dict):
                    raise AgentMalformedToolCallError(f"Anthropic tool_use {name!r} input must be an object")
                native_id = block.get("id")
                calls.append(
                    ToolCall(
                        call_id=f"call_{uuid.uuid4().hex[:12]}",
                        name=name,
                        arguments=dict(raw_input),
                        provider_call_id=str(native_id) if isinstance(native_id, str) and native_id else None,
                    )
                )

        usage: TokenUsage | None = None
        raw_usage = payload.get("usage")
        if isinstance(raw_usage, dict):
            inp = int(raw_usage.get("input_tokens") or 0)
            out = int(raw_usage.get("output_tokens") or 0)
            usage = TokenUsage(input_tokens=inp, output_tokens=out, total_tokens=inp + out, estimated=False)

        provider_state = (
            ProviderState(
                provider_kind=self._provider_kind,
                model_family=self._model_family,
                payload={"thinking_blocks": thinking_blocks},
            )
            if thinking_blocks
            else None
        )

        if stop_reason == "max_tokens":
            finish = "length"
        elif stop_reason == "tool_use" or calls:
            finish = "tool_calls"
        else:
            finish = "stop"
        return ModelTurn(
            text="\n".join(p for p in text_parts if p),
            tool_calls=tuple(calls),
            usage=usage,
            finish_reason=finish,
            provider_state=provider_state,
        )

    def complete(
        self,
        request: ModelRequest,
        *,
        timeout_s: float,
        deadline: float,
        cancel_signal: CancelSignal | None = None,
    ) -> ModelTurn:
        body = self.build_request_body(request)
        try:
            reply = self._http.post_json(
                self._endpoint_url,
                headers=self._headers(),
                body=body,
                timeout_s=timeout_s,
                deadline=deadline,
                cancel_signal=cancel_signal,
            )
        except ProviderError as exc:
            raise map_provider_error(exc) from exc

        if not isinstance(reply.json, Mapping):
            raise DatagruntAgentError("Anthropic endpoint returned non-JSON body")
        return self.parse_response_body(reply.json)

    def close(self) -> None:
        if self._owns_client:
            self._http.close()
