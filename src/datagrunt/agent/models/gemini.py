"""Pure-``httpx`` Gemini + Vertex AI Gemini tool-calling adapter (#528).

Reuses :mod:`datagrunt._llm` (:class:`HttpClient`, :class:`CancelSignal`,
:class:`_Secret`, :class:`GoogleCloudTarget`, :class:`GoogleCloudAuth`,
:func:`check_path_segment`) with zero vendor SDKs.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from typing import Any

from datagrunt._llm import (
    GoogleCloudAuth,
    GoogleCloudTarget,
    ProviderError,
    _Secret,
    api_key_from_env,
    check_access,
    check_endpoint,
    check_path_segment,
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

__all__ = ["GEMINI_BASE_URL", "GeminiAgentModel"]

GEMINI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta"
_GEMINI_KEY_ENVS = ("GEMINI_API_KEY", "GOOGLE_API_KEY")
_REFUSAL_FINISH_REASONS = frozenset({"SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII"})
_GEMINI_25_THINKING_BUDGETS: dict[str, int] = {
    "low": 1024,
    "medium": 4096,
    "high": 8192,
    "xhigh": 16384,
}


def _uses_gemini_thinking_budget(model_name: str) -> bool:
    """Return ``True`` for Gemini 2.x models that take ``thinkingBudget`` instead of ``thinkingLevel``."""
    lower = model_name.lower().rsplit("/", 1)[-1]
    return lower.startswith(("gemini-2.5", "gemini-2.0"))


class GeminiAgentModel:
    """Non-streaming Gemini ``generateContent`` (+ Vertex AI / Express) tool-calling adapter."""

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
        self._provider_kind = "gemini"
        self._model_family = "google"
        self._gc_target = google_cloud_target
        self._gc_auth = google_cloud_auth
        self._extra_headers = dict(extra_headers or {})
        self._owns_client = http_client is None
        self._http = http_client or HttpClient(allow_insecure_http=allow_insecure_http)

        if google_cloud_target is not None:
            if google_cloud_auth is None:
                raise AgentAuthError("Vertex AI Gemini requires GoogleCloudAuth (API key or token_source).")
            check_access(google_cloud_target, google_cloud_auth, interface="generateContent")
            self._endpoint_url = google_cloud_target.publisher_model_url("google", model, "generateContent")
            self._model_id = model_id_for(google_cloud_target, "google", model)
            self._secret: _Secret | None = None
        else:
            safe_model = check_path_segment(model, name="model")
            resolved_base = check_endpoint(
                base_url if base_url is not None else GEMINI_BASE_URL,
                allow_insecure_http=allow_insecure_http,
            )
            self._endpoint_url = f"{resolved_base}/models/{safe_model}:generateContent"
            self._model_id = endpoint_model_id("gemini", safe_model, resolved_base)
            if isinstance(api_key, _Secret):
                self._secret = api_key
            elif isinstance(api_key, str) and api_key:
                self._secret = _Secret(api_key)
            elif resolved_base == check_endpoint(GEMINI_BASE_URL):
                env_key: _Secret | None = None
                for var in _GEMINI_KEY_ENVS:
                    env_key = api_key_from_env(var)
                    if env_key is not None:
                        break
                if env_key is None:
                    raise AgentAuthError(
                        "Missing Gemini API key: set GEMINI_API_KEY (or GOOGLE_API_KEY) or pass api_key explicitly."
                    )
                self._secret = env_key
            else:
                raise AgentAuthError("Custom Gemini gateway requires an explicit api_key.")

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
    ) -> GeminiAgentModel:
        parsed = parse_model_string(spec)
        if parsed.kind != "gemini":
            raise ValueError(f"GeminiAgentModel cannot handle provider kind {parsed.kind!r}")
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
    ) -> GeminiAgentModel:
        """Construct a Gemini adapter targeting Vertex AI (standard or Express mode)."""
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
        return "gemini"

    def _headers(self) -> dict[str, HeaderValue]:
        headers: dict[str, HeaderValue] = dict(self._extra_headers)
        if self._gc_auth is not None:
            headers.update(self._gc_auth.headers())
        elif self._secret is not None:
            headers["x-goog-api-key"] = self._secret
        return headers

    def build_request_body(self, request: ModelRequest) -> dict[str, Any]:
        """Translate canonical ``ModelRequest`` into Gemini ``generateContent`` JSON."""
        contents: list[dict[str, Any]] = []
        call_id_to_wire: dict[str, str] = {}
        system_parts: list[str] = []
        if request.system_prompt:
            system_parts.append(request.system_prompt)

        pending_fn_responses: list[dict[str, Any]] = []

        def _flush_fn_responses() -> None:
            if pending_fn_responses:
                contents.append({"role": "user", "parts": list(pending_fn_responses)})
                pending_fn_responses.clear()

        for msg in request.messages:
            if msg.role == "system":
                if msg.content:
                    system_parts.append(msg.content)
                continue
            if msg.role == "tool" and msg.tool_result is not None:
                fn_resp: dict[str, Any] = {
                    "name": msg.tool_result.name,
                    "response": {
                        "content": msg.tool_result.content,
                        "is_error": msg.tool_result.is_error,
                    },
                }
                wire_id = call_id_to_wire.get(msg.tool_result.call_id)
                if wire_id:
                    fn_resp["id"] = wire_id
                pending_fn_responses.append({"functionResponse": fn_resp})
                continue

            _flush_fn_responses()
            if msg.role == "user":
                contents.append({"role": "user", "parts": [{"text": msg.content}]})
            elif msg.role == "assistant":
                for tc in msg.tool_calls:
                    if tc.provider_call_id:
                        call_id_to_wire[tc.call_id] = tc.provider_call_id
                # I17: Echo raw Gemini model parts (preserving thoughtSignature) on same-provider resume
                if (
                    msg.provider_state is not None
                    and msg.provider_state.matches(self._provider_kind, self._model_family)
                    and isinstance(msg.provider_state.payload.get("raw_parts"), list)
                ):
                    raw_parts = [dict(p) for p in msg.provider_state.payload["raw_parts"] if isinstance(p, dict)]
                    if raw_parts:
                        contents.append({"role": "model", "parts": raw_parts})
                        continue
                parts: list[dict[str, Any]] = []
                if msg.content:
                    parts.append({"text": msg.content})
                for tc in msg.tool_calls:
                    fc_obj: dict[str, Any] = {"name": tc.name, "args": dict(tc.arguments)}
                    if tc.provider_call_id:
                        fc_obj["id"] = tc.provider_call_id
                    parts.append({"functionCall": fc_obj})
                if parts:
                    contents.append({"role": "model", "parts": parts})

        _flush_fn_responses()

        body: dict[str, Any] = {"contents": contents}
        if system_parts:
            body["systemInstruction"] = {"parts": [{"text": "\n\n".join(system_parts)}]}

        if request.tools:
            body["tools"] = [
                {
                    "functionDeclarations": [
                        {
                            "name": tool.name,
                            "description": tool.description,
                            "parameters": normalize_schema(tool.input_schema, "gemini").schema,
                        }
                        for tool in request.tools
                    ]
                }
            ]
            if request.force_tool:
                body["toolConfig"] = {
                    "functionCallingConfig": {
                        "mode": "ANY",
                        "allowedFunctionNames": [request.force_tool],
                    }
                }
            else:
                body["toolConfig"] = {"functionCallingConfig": {"mode": "AUTO"}}

        gen_cfg: dict[str, Any] = {}
        if request.max_output_tokens is not None:
            gen_cfg["maxOutputTokens"] = request.max_output_tokens
        if request.temperature is not None:
            gen_cfg["temperature"] = request.temperature
        if request.thinking_level is not None:
            lvl = request.thinking_level.lower()
            if _uses_gemini_thinking_budget(self._model):
                budget = _GEMINI_25_THINKING_BUDGETS.get(lvl)
                if budget is not None:
                    gen_cfg["thinkingConfig"] = {"thinkingBudget": budget}
            else:
                gen_cfg["thinkingConfig"] = {"thinkingLevel": lvl.upper()}
        if gen_cfg:
            body["generationConfig"] = gen_cfg
        return body

    def parse_response_body(self, payload: Mapping[str, Any]) -> ModelTurn:
        """Translate Gemini ``generateContent`` JSON into a canonical ``ModelTurn``."""
        prompt_feedback = payload.get("promptFeedback")
        if isinstance(prompt_feedback, dict) and prompt_feedback.get("blockReason"):
            raise AgentRefusalError(f"Gemini blocked prompt: {prompt_feedback['blockReason']}")

        candidates = payload.get("candidates")
        if not isinstance(candidates, list) or not candidates or not isinstance(candidates[0], dict):
            raise DatagruntAgentError("Gemini response missing 'candidates[0]'")

        cand = candidates[0]
        finish_reason = str(cand.get("finishReason") or "STOP")
        if finish_reason in _REFUSAL_FINISH_REASONS:
            raise AgentRefusalError(f"Gemini refused response (finishReason={finish_reason})")
        if finish_reason == "MALFORMED_FUNCTION_CALL":
            raise AgentMalformedToolCallError("Gemini returned MALFORMED_FUNCTION_CALL")

        content = cand.get("content")
        parts = content.get("parts", []) if isinstance(content, dict) else []
        if not isinstance(parts, list):
            parts = []

        text_parts: list[str] = []
        calls: list[ToolCall] = []
        has_continuity_meta = False

        for idx, part in enumerate(parts):
            if not isinstance(part, dict):
                continue
            if "thoughtSignature" in part or part.get("thought") is True:
                has_continuity_meta = True
            if isinstance(part.get("text"), str) and not part.get("thought"):
                text_parts.append(part["text"])
            if "functionCall" in part:
                fc = part["functionCall"]
                if not isinstance(fc, dict) or not isinstance(fc.get("name"), str) or not fc["name"]:
                    raise AgentMalformedToolCallError(f"Gemini functionCall[{idx}] missing name")
                raw_args = fc.get("args", {})
                if not isinstance(raw_args, dict):
                    raise AgentMalformedToolCallError(f"Gemini functionCall {fc['name']!r} args must be an object")
                native_id = fc.get("id")
                calls.append(
                    ToolCall(
                        call_id=f"call_{uuid.uuid4().hex[:12]}",
                        name=fc["name"],
                        arguments=dict(raw_args),
                        provider_call_id=str(native_id) if isinstance(native_id, str) and native_id else None,
                    )
                )

        usage: TokenUsage | None = None
        meta = payload.get("usageMetadata")
        if isinstance(meta, dict):
            inp = int(meta.get("promptTokenCount") or 0)
            out = int(meta.get("candidatesTokenCount") or 0)
            tot = int(meta.get("totalTokenCount") or (inp + out))
            usage = TokenUsage(input_tokens=inp, output_tokens=out, total_tokens=tot, estimated=False)

        provider_state = (
            ProviderState(
                provider_kind=self._provider_kind,
                model_family=self._model_family,
                payload={"raw_parts": [dict(p) for p in parts if isinstance(p, dict)]},
            )
            if has_continuity_meta
            else None
        )

        if finish_reason == "MAX_TOKENS":
            finish = "length"
        elif calls:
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
            raise DatagruntAgentError("Gemini endpoint returned non-JSON body")
        return self.parse_response_body(reply.json)

    def close(self) -> None:
        if self._owns_client:
            self._http.close()
