"""Pure-``httpx`` OpenAI-compatible tool-calling adapter (OpenAI, Ollama, and custom gateways) (#528).

Reuses :mod:`datagrunt._llm` (:class:`HttpClient`, :class:`CancelSignal`,
:class:`_Secret`, :func:`check_endpoint`, :func:`parse_model_string`) with zero
vendor SDKs.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Mapping
from typing import Any

from datagrunt._llm import (
    OLLAMA_BASE_URL,
    OPENAI_BASE_URL,
    ProviderError,
    ProviderKind,
    _Secret,
    api_key_from_env,
    check_endpoint,
    endpoint_model_id,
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

__all__ = ["OpenAICompatibleAgentModel"]

_OPENAI_KEY_ENV = "OPENAI_API_KEY"
logger = logging.getLogger(__name__)


def _is_openai_reasoning_model(model_name: str) -> bool:
    lower = model_name.lower().rsplit("/", 1)[-1]
    return lower.startswith(("o1", "o3", "o4", "gpt-5"))


def _supports_openai_reasoning_effort(model_name: str) -> bool:
    """Return ``True`` for OpenAI reasoning models that accept ``reasoning_effort``."""
    lower = model_name.lower().rsplit("/", 1)[-1]
    if lower.startswith(("o1-mini", "o1-preview")):
        return False
    return _is_openai_reasoning_model(model_name)


def _infer_family(kind: str, model_name: str) -> str:
    lower = model_name.lower().rsplit("/", 1)[-1]
    if kind == "openai" or lower.startswith(("gpt-", "chatgpt-", "o1", "o3", "o4")):
        return "openai"
    if lower.startswith("claude"):
        return "anthropic"
    if lower.startswith(("gemini", "gemma")):
        return "google"
    if lower.startswith("llama"):
        return "meta"
    if lower.startswith("qwen"):
        return "qwen"
    if lower.startswith("mistral"):
        return "mistral"
    return "unknown"


class OpenAICompatibleAgentModel:
    """Non-streaming OpenAI Chat Completions tool-calling adapter over ``datagrunt._llm.http.HttpClient``."""

    def __init__(
        self,
        *,
        model: str,
        provider_kind: ProviderKind = "openai",
        base_url: str | None = None,
        api_key: str | _Secret | None = None,
        allow_insecure_http: bool = False,
        extra_headers: Mapping[str, str] | None = None,
        http_client: HttpClient | None = None,
    ) -> None:
        if not model or not isinstance(model, str):
            raise ValueError("model must be a non-empty string")
        default_url = OLLAMA_BASE_URL if provider_kind == "ollama" else OPENAI_BASE_URL
        resolved_base = base_url if base_url is not None else default_url
        self._base_url = check_endpoint(resolved_base, allow_insecure_http=allow_insecure_http)
        self._model = model
        self._provider_kind = provider_kind
        self._model_family = _infer_family(provider_kind, model)
        self._model_id = endpoint_model_id(provider_kind, model, self._base_url)

        self._secret: _Secret | None
        if isinstance(api_key, _Secret):
            self._secret = api_key
        elif isinstance(api_key, str) and api_key:
            self._secret = _Secret(api_key)
        elif provider_kind == "openai" and self._base_url == check_endpoint(OPENAI_BASE_URL):
            env_key = api_key_from_env(_OPENAI_KEY_ENV)
            if env_key is None:
                raise AgentAuthError(f"Missing OpenAI API key: set {_OPENAI_KEY_ENV} or pass api_key explicitly.")
            self._secret = env_key
        else:
            self._secret = None

        self._extra_headers = dict(extra_headers or {})
        self._owns_client = http_client is None
        self._http = http_client or HttpClient(allow_insecure_http=allow_insecure_http)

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
    ) -> OpenAICompatibleAgentModel:
        parsed = parse_model_string(spec)
        if parsed.kind not in ("openai", "ollama", "openai-compatible"):
            raise ValueError(f"OpenAICompatibleAgentModel cannot handle provider kind {parsed.kind!r}")
        resolved_url = base_url if base_url is not None else parsed.base_url
        return cls(
            model=parsed.model,
            provider_kind=parsed.kind,
            base_url=resolved_url,
            api_key=api_key,
            allow_insecure_http=allow_insecure_http,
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
        return "openai"

    def _headers(self) -> dict[str, HeaderValue]:
        headers: dict[str, HeaderValue] = dict(self._extra_headers)
        if self._secret is not None:
            headers["Authorization"] = self._secret.prefixed("Bearer ")
        return headers

    def build_request_body(self, request: ModelRequest) -> dict[str, Any]:
        """Translate canonical ``ModelRequest`` into OpenAI Chat Completions JSON."""
        wire_messages: list[dict[str, Any]] = []
        if request.system_prompt:
            wire_messages.append({"role": "system", "content": request.system_prompt})

        # Map synthetic call_id -> native provider_call_id for round-tripping
        call_id_to_wire: dict[str, str] = {}
        for msg in request.messages:
            if msg.role == "system":
                wire_messages.append({"role": "system", "content": msg.content})
            elif msg.role == "user":
                wire_messages.append({"role": "user", "content": msg.content})
            elif msg.role == "assistant":
                entry: dict[str, Any] = {"role": "assistant"}
                if msg.content:
                    entry["content"] = msg.content
                elif not msg.tool_calls:
                    entry["content"] = ""
                if msg.tool_calls:
                    wire_calls = []
                    for tc in msg.tool_calls:
                        wire_id = tc.provider_call_id or tc.call_id
                        call_id_to_wire[tc.call_id] = wire_id
                        wire_calls.append(
                            {
                                "id": wire_id,
                                "type": "function",
                                "function": {
                                    "name": tc.name,
                                    "arguments": json.dumps(tc.arguments, ensure_ascii=False, sort_keys=True),
                                },
                            }
                        )
                    entry["tool_calls"] = wire_calls
                if (
                    msg.provider_state is not None
                    and msg.provider_state.matches(self._provider_kind, self._model_family)
                    and "reasoning_content" in msg.provider_state.payload
                ):
                    entry["reasoning_content"] = msg.provider_state.payload["reasoning_content"]
                wire_messages.append(entry)
            elif msg.role == "tool" and msg.tool_result is not None:
                wire_id = call_id_to_wire.get(msg.tool_result.call_id, msg.tool_result.call_id)
                wire_messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": wire_id,
                        "content": msg.tool_result.content,
                    }
                )

        body: dict[str, Any] = {
            "model": self._model,
            "messages": wire_messages,
        }
        if request.tools:
            body["tools"] = [
                {
                    "type": "function",
                    "function": {
                        "name": tool.name,
                        "description": tool.description,
                        "parameters": normalize_schema(tool.input_schema, "openai").schema,
                    },
                }
                for tool in request.tools
            ]
            if request.force_tool:
                body["tool_choice"] = {"type": "function", "function": {"name": request.force_tool}}
            else:
                body["tool_choice"] = "auto"

        if request.max_output_tokens is not None:
            if self._provider_kind == "openai":
                body["max_completion_tokens"] = request.max_output_tokens
            else:
                body["max_tokens"] = request.max_output_tokens
        if request.temperature is not None:
            if not (self._provider_kind == "openai" and _is_openai_reasoning_model(self._model)):
                body["temperature"] = request.temperature
        if request.thinking_level is not None:
            if self._provider_kind == "openai" and _supports_openai_reasoning_effort(self._model):
                lvl = request.thinking_level.lower()
                if lvl == "xhigh":
                    logger.debug("Clamping thinking_level='xhigh' to reasoning_effort='high' for %s", self._model)
                    body["reasoning_effort"] = "high"
                else:
                    body["reasoning_effort"] = lvl
            else:
                logger.warning(
                    "Ignoring thinking_level=%r for model %s (%s): reasoning_effort is unsupported.",
                    request.thinking_level,
                    self._model,
                    self._provider_kind,
                )
        return body

    def parse_response_body(self, payload: Mapping[str, Any]) -> ModelTurn:
        """Translate OpenAI Chat Completions JSON into a canonical ``ModelTurn``."""
        choices = payload.get("choices")
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            raise DatagruntAgentError("OpenAI-compatible response missing 'choices[0]'")

        choice = choices[0]
        finish_reason = str(choice.get("finish_reason") or "stop")
        message = choice.get("message")
        if not isinstance(message, dict):
            raise DatagruntAgentError("OpenAI-compatible response missing 'choices[0].message'")

        refusal = message.get("refusal")
        if isinstance(refusal, str) and refusal.strip():
            raise AgentRefusalError(f"Model refused response: {refusal.strip()}")
        if finish_reason == "content_filter":
            raise AgentRefusalError("Model response blocked by content_filter")

        raw_content = message.get("content")
        text = raw_content if isinstance(raw_content, str) else ""

        parsed_calls: list[ToolCall] = []
        raw_tool_calls = message.get("tool_calls")
        if isinstance(raw_tool_calls, list):
            for idx, item in enumerate(raw_tool_calls):
                if not isinstance(item, dict):
                    raise AgentMalformedToolCallError(f"Malformed tool_calls[{idx}]: expected object")
                fn = item.get("function")
                if not isinstance(fn, dict) or not isinstance(fn.get("name"), str) or not fn["name"]:
                    raise AgentMalformedToolCallError(f"Malformed tool_calls[{idx}]: missing function.name")
                raw_args = fn.get("arguments", "{}")
                if isinstance(raw_args, dict):
                    args_dict = dict(raw_args)
                elif isinstance(raw_args, str):
                    stripped = raw_args.strip() or "{}"
                    try:
                        decoded = json.loads(stripped)
                    except json.JSONDecodeError as exc:
                        raise AgentMalformedToolCallError(
                            f"Tool call {fn['name']!r} emitted invalid JSON arguments: {exc}"
                        ) from exc
                    if not isinstance(decoded, dict):
                        raise AgentMalformedToolCallError(f"Tool call {fn['name']!r} arguments must be a JSON object")
                    args_dict = decoded
                else:
                    raise AgentMalformedToolCallError(f"Tool call {fn['name']!r} has invalid arguments type")

                native_id = item.get("id")
                synthetic_id = f"call_{uuid.uuid4().hex[:12]}"
                parsed_calls.append(
                    ToolCall(
                        call_id=synthetic_id,
                        name=fn["name"],
                        arguments=args_dict,
                        provider_call_id=str(native_id) if isinstance(native_id, str) and native_id else None,
                    )
                )

        usage: TokenUsage | None = None
        raw_usage = payload.get("usage")
        if isinstance(raw_usage, dict):
            inp = int(raw_usage.get("prompt_tokens") or 0)
            out = int(raw_usage.get("completion_tokens") or 0)
            tot = int(raw_usage.get("total_tokens") or (inp + out))
            usage = TokenUsage(input_tokens=inp, output_tokens=out, total_tokens=tot, estimated=False)

        provider_state: ProviderState | None = None
        if isinstance(message.get("reasoning_content"), str):
            provider_state = ProviderState(
                provider_kind=self._provider_kind,
                model_family=self._model_family,
                payload={"reasoning_content": message["reasoning_content"]},
            )

        return ModelTurn(
            text=text,
            tool_calls=tuple(parsed_calls),
            usage=usage,
            finish_reason=finish_reason,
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
        url = f"{self._base_url}/chat/completions"
        body = self.build_request_body(request)
        try:
            reply = self._http.post_json(
                url,
                headers=self._headers(),
                body=body,
                timeout_s=timeout_s,
                deadline=deadline,
                cancel_signal=cancel_signal,
            )
        except ProviderError as exc:
            raise map_provider_error(exc) from exc

        if not isinstance(reply.json, Mapping):
            raise DatagruntAgentError("OpenAI-compatible endpoint returned non-JSON body")
        return self.parse_response_body(reply.json)

    def close(self) -> None:
        if self._owns_client:
            self._http.close()
