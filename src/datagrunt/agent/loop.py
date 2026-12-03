"""Core datagrunt-owned agent execution loop (`DatagruntAgent`) (#528, I4).

Owns MCP v2 tool discovery, default-deny barrier-ordered write approval (I14),
untrusted tool-result envelopes (I13), lossless Pydantic ``output_schema``
validation via ``submit_final_answer`` (I10, I12), guardrails/budgets,
responsive ``<= 2 s`` cancellation (I19, I22), and atomic JSON sessions (I18).
"""

from __future__ import annotations

import inspect
import json
import random
import secrets
import threading
import time
import uuid
import weakref
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import anyio
import mcp.types as mcp_types
from pydantic import BaseModel, ValidationError

from datagrunt._llm.http import CancelSignal
from datagrunt.agent.capabilities import ModelCapabilities, estimate_usage, resolve_capabilities
from datagrunt.agent.exceptions import (
    AgentBudgetExceededError,
    AgentRateLimitError,
    AgentTimeoutError,
    DatagruntAgentError,
    OutputValidationError,
    UnsupportedModelCapabilityError,
    UnsupportedSchemaError,
)
from datagrunt.agent.hooks import AgentEventSink, SafeEventSink
from datagrunt.agent.mcp_transport import (
    ElicitationRequest,
    InProcessMCPTarget,
    MCPTarget,
    open_mcp_client,
    tool_from_mcp,
)
from datagrunt.agent.models.base import AgentModel, resolve_model
from datagrunt.agent.prompts import build_system_prompt
from datagrunt.agent.schema import normalize_schema, validate_arguments_against_schema
from datagrunt.agent.security import (
    BUILTIN_DATAGRUNT_READ_TOOLS,
    DEFAULT_CUMULATIVE_RESULT_BYTES,
    DEFAULT_PER_RESULT_BYTES,
    AllowlistEntry,
    ApprovalRequest,
    ToolClassification,
    annotations_confirm_readonly,
    approval_hash,
    canonical_json,
    classify_tool,
    extract_provenance,
    is_valid_tool_name,
    plan_barrier_batches,
    translate_mcp_result_content,
    wrap_tool_result,
)
from datagrunt.agent.session import SessionData, load_session, save_session
from datagrunt.agent.types import (
    THINKING_LEVELS,
    AgentMessage,
    AgentResult,
    AgentStep,
    ModelRequest,
    ModelTurn,
    RunStatus,
    ThinkingLevel,
    ToolCall,
    ToolResult,
    ToolSpec,
)

__all__ = ["FINAL_ANSWER_TOOL_NAME", "AgentConfig", "ApprovalCallback", "ElicitationCallback", "DatagruntAgent"]

FINAL_ANSWER_TOOL_NAME = "submit_final_answer"
MAX_PER_REQUEST_TIMEOUT_S = 600.0
_MAX_PROGRESS_STEPS = 50
_CANCEL_JOIN_GRACE_S = 0.5
ApprovalCallback = Callable[[ApprovalRequest], bool | Awaitable[bool]]
ElicitationCallback = Callable[
    [ElicitationRequest],
    mcp_types.ElicitResult | None | Awaitable[mcp_types.ElicitResult | None],
]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _flatten_exception_leaves(exc: BaseException) -> list[BaseException]:
    leaves: list[BaseException] = []
    stack: list[BaseException] = [exc]
    while stack:
        cur = stack.pop()
        if isinstance(cur, BaseExceptionGroup):
            stack.extend(reversed(cur.exceptions))
        else:
            leaves.append(cur)
    return leaves


def _unwrap_exception_group(exc: BaseExceptionGroup[BaseException]) -> BaseException:
    """Select the most salient leaf exception from an anyio/mcp ``BaseExceptionGroup`` (M-9)."""
    leaves = _flatten_exception_leaves(exc)
    if not leaves:
        return exc
    cancelled_cls = anyio.get_cancelled_exc_class()
    for leaf in leaves:
        if isinstance(leaf, cancelled_cls):
            return leaf
    for leaf in leaves:
        if isinstance(leaf, DatagruntAgentError):
            return leaf
    return leaves[0]


@dataclass(frozen=True)
class AgentConfig:
    """Configuration for a standalone or embedded ``DatagruntAgent``."""

    model: str | AgentModel
    mcp_target: MCPTarget = field(default_factory=InProcessMCPTarget)
    api_key: str | None = field(default=None, repr=False)
    base_url: str | None = None
    allow_insecure_http: bool = False
    extra_headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    instructions: str | None = None
    enable_tools: bool = True
    max_steps: int = 20
    timeout_s: float = 300.0
    per_request_timeout_s: float = 120.0
    per_tool_timeout_s: float = 60.0
    max_total_tokens: int | None = None
    max_repeated_tool_calls: int = 3
    max_output_retries: int = 2
    max_model_retries: int = 3
    per_result_max_bytes: int = DEFAULT_PER_RESULT_BYTES
    cumulative_result_max_bytes: int = DEFAULT_CUMULATIVE_RESULT_BYTES
    max_output_tokens: int | None = None
    temperature: float | None = None
    thinking_level: ThinkingLevel | None = None
    allow_remote_builtin_reads: bool = False
    read_allowlist: frozenset[AllowlistEntry] = field(default_factory=frozenset)
    approval_callback: ApprovalCallback | None = None
    elicitation_callback: ElicitationCallback | None = None
    capability_overrides: Mapping[str, Any] = field(default_factory=dict)
    event_sink: AgentEventSink | None = None
    allowed_roots: tuple[Path, ...] = ()

    def __post_init__(self) -> None:
        if self.max_steps < 1:
            raise ValueError("max_steps must be >= 1")
        if self.timeout_s <= 0:
            raise ValueError("timeout_s must be > 0")
        if not 0 < self.per_request_timeout_s <= MAX_PER_REQUEST_TIMEOUT_S:
            raise ValueError(f"per_request_timeout_s must be in (0, {MAX_PER_REQUEST_TIMEOUT_S}]")
        if self.per_tool_timeout_s <= 0:
            raise ValueError("per_tool_timeout_s must be > 0")
        if self.max_repeated_tool_calls < 2:
            raise ValueError("max_repeated_tool_calls must be >= 2")
        if self.max_output_retries < 0 or self.max_model_retries < 0:
            raise ValueError("retry budgets must be >= 0")
        if self.max_total_tokens is not None and self.max_total_tokens < 1:
            raise ValueError("max_total_tokens must be >= 1 when set")
        if self.thinking_level is not None:
            if not isinstance(self.thinking_level, str):
                raise ValueError(
                    f"thinking_level must be one of {sorted(THINKING_LEVELS)}, got {type(self.thinking_level).__name__}"
                )
            normalized = self.thinking_level.strip().lower()
            if normalized not in THINKING_LEVELS:
                raise ValueError(
                    f"thinking_level must be one of {sorted(THINKING_LEVELS)}, got {self.thinking_level!r}"
                )
            object.__setattr__(self, "thinking_level", normalized)


async def _invoke_approval(callback: ApprovalCallback | None, request: ApprovalRequest) -> bool:
    if callback is None:
        return False
    if inspect.iscoroutinefunction(callback):
        return bool(await callback(request))
    # I-7: Run sync approval callbacks (e.g. CLI stdin.readline) off the event loop so deadlines still fire.
    res = await anyio.to_thread.run_sync(callback, request, abandon_on_cancel=True)
    return bool(await res) if inspect.isawaitable(res) else bool(res)


async def _invoke_elicitation(
    callback: ElicitationCallback | None, request: ElicitationRequest
) -> mcp_types.ElicitResult | None:
    if callback is None:
        return None
    if inspect.iscoroutinefunction(callback):
        return await callback(request)
    res = await anyio.to_thread.run_sync(callback, request, abandon_on_cancel=True)
    return await res if inspect.isawaitable(res) else res


class _RunState:
    """Mutable per-run state isolated to one ``DatagruntAgent.arun()`` invocation."""

    def __init__(self, agent: DatagruntAgent, session: SessionData, session_path: str | Path | None) -> None:
        self.agent = agent
        self.session = session
        self.session_path = session_path
        self.messages: list[AgentMessage] = list(session.messages)
        self.steps: list[AgentStep] = list(session.steps)
        self.usage = session.usage
        self.inspected_files: list[str] = []
        self.sql_queries: list[str] = []
        self.run_deadline = time.monotonic() + agent.config.timeout_s
        self.remaining_bytes = agent.config.cumulative_result_max_bytes
        self.repeated_calls: dict[str, int] = {}
        self.approved_hashes: set[str] = set()
        self.output_retries = 0
        self.progress_count = 0
        self.envelope_nonce = secrets.token_hex(6)
        self.final_output: Any = None
        self.final_text = ""
        self.status: RunStatus = "completed"
        target = agent.config.mcp_target
        self.server_id = target.server_id if isinstance(target, InProcessMCPTarget) else target.resolved_server_id()
        self.tools_dirty = False
        self.tool_map: dict[str, ToolSpec] = {}
        self.tool_losses: dict[str, tuple[str, ...]] = {}
        self.tool_cls: dict[str, ToolClassification] = {}
        self.allowlist: set[AllowlistEntry] = set(agent.config.read_allowlist)

    def record(self, kind: str, detail: dict[str, Any], *, duration_ms: float = 0.0) -> AgentStep:
        step = AgentStep(len(self.steps), kind, _utc_now(), duration_ms, detail)
        self.steps.append(step)
        self.agent._sink.on_step(step)
        return step

    def wrap(
        self, call_id: str, tool_name: str, raw: str, *, is_error: bool = False, prov: Mapping[str, Any] | None = None
    ) -> ToolResult:
        tr, consumed = wrap_tool_result(
            call_id=call_id,
            tool_name=tool_name,
            raw_content=raw,
            is_error=is_error,
            provenance=prov,
            per_result_max_bytes=self.agent.config.per_result_max_bytes,
            remaining_cumulative_bytes=self.remaining_bytes,
            nonce=self.envelope_nonce,
        )
        self.remaining_bytes = max(0, self.remaining_bytes - consumed)
        return tr

    def flush(self) -> None:
        self.session.messages = list(self.messages)
        self.session.steps = list(self.steps)
        self.session.usage = self.usage
        self.session.model = self.agent.model.model_id
        if self.session_path is not None:
            save_session(self.session, self.session_path)


class DatagruntAgent:
    """Dedicated standalone agent for ``datagrunt`` over MCP v2 tools (I4).

    Automatic resource lifecycle: callers never need to call ``.close()``.
    """

    def __init__(self, config: AgentConfig, *, output_schema: type[BaseModel] | None = None) -> None:
        self._config = config
        self._output_schema = output_schema
        self._sink = SafeEventSink(config.event_sink)

        self._owns_model = isinstance(config.model, str)
        self._model: AgentModel = resolve_model(
            config.model,
            api_key=config.api_key,
            base_url=config.base_url,
            allow_insecure_http=config.allow_insecure_http,
            extra_headers=config.extra_headers,
        )
        self._finalizer = weakref.finalize(self, self._close_model_quiet, self._model, self._owns_model)

        model_caps = getattr(self._model, "capabilities", None)
        self._capabilities, self._caps_overridden = resolve_capabilities(
            self._model.model_id,
            overrides=dict(config.capability_overrides) if config.capability_overrides else None,
            model_default=model_caps if isinstance(model_caps, ModelCapabilities) else None,
        )

        # I10 R1: native tool calling required when tools or output_schema are enabled.
        if (config.enable_tools or output_schema is not None) and not self._capabilities.native_tool_calling:
            self.close()
            raise UnsupportedModelCapabilityError(
                self._model.model_id,
                "native_tool_calling",
                "v1 requires native tool calling for tools and output_schema.",
            )

        # I10 R2: output_schema must normalize losslessly for the active provider dialect.
        self._final_answer_spec: ToolSpec | None = None
        if output_schema is not None:
            norm = normalize_schema(output_schema.model_json_schema(), self._model.dialect)
            if not norm.is_lossless:
                self.close()
                raise UnsupportedSchemaError(self._model.dialect, norm.losses)
            self._final_answer_spec = ToolSpec(
                name=FINAL_ANSWER_TOOL_NAME,
                description=f"Submit the final structured answer conforming to {output_schema.__name__}.",
                input_schema=norm.schema,
            )

        self._prompt_info = build_system_prompt(
            config.instructions, require_final_answer_tool=output_schema is not None
        )

    @staticmethod
    def _close_model_quiet(model: AgentModel, owns: bool) -> None:
        if owns:
            try:
                model.close()
            except Exception:  # noqa: BLE001
                pass

    @property
    def config(self) -> AgentConfig:
        return self._config

    @property
    def model(self) -> AgentModel:
        return self._model

    @property
    def capabilities(self) -> ModelCapabilities:
        return self._capabilities

    def close(self) -> None:
        """Optionally release pooled HTTP handles early (idempotent)."""
        if self._finalizer.alive:
            self._finalizer()

    def __enter__(self) -> DatagruntAgent:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def run(
        self,
        prompt: str,
        *,
        session_path: str | Path | None = None,
        session: SessionData | None = None,
    ) -> AgentResult:
        """Synchronous convenience wrapper around :meth:`arun`."""
        return anyio.run(lambda: self.arun(prompt, session_path=session_path, session=session))

    async def _refresh_tools(self, st: _RunState, client: Any, *, initial: bool) -> None:
        st.tools_dirty = False
        listed = await client.list_tools()
        raw_tools = getattr(listed, "tools", listed)
        new_map: dict[str, ToolSpec] = {}
        new_losses: dict[str, tuple[str, ...]] = {}
        new_cls: dict[str, ToolClassification] = {}
        changed: list[str] = []

        for raw_tool in raw_tools:
            spec = tool_from_mcp(raw_tool)
            # M-16: Skip tools with invalid provider names or colliding with reserved submit_final_answer.
            if spec.name == FINAL_ANSWER_TOOL_NAME or not is_valid_tool_name(spec.name):
                st.record("tool_skipped", {"tool": spec.name, "reason": "reserved_or_invalid_name"})
                continue
            if initial and isinstance(self._config.mcp_target, InProcessMCPTarget):
                if spec.name in BUILTIN_DATAGRUNT_READ_TOOLS:
                    st.allowlist.add(AllowlistEntry(st.server_id, spec.name, spec.definition_sha256))
            elif initial and self._config.allow_remote_builtin_reads:
                # Promote verified remote built-in read tools into the session-pinned allowlist
                # so plan_barrier_batches can execute them in parallel read_batch groups (#532).
                # Any mid-session tools/list_changed mutation discards this hash and drops back to write.
                if spec.name in BUILTIN_DATAGRUNT_READ_TOOLS and annotations_confirm_readonly(spec.raw_annotations):
                    st.allowlist.add(AllowlistEntry(st.server_id, spec.name, spec.definition_sha256))
            elif not initial:
                prev = st.tool_map.get(spec.name)
                if prev is not None and prev.definition_sha256 != spec.definition_sha256:
                    changed.append(spec.name)
                    st.allowlist.discard(AllowlistEntry(st.server_id, spec.name, prev.definition_sha256))
                    st.approved_hashes.clear()

            norm = normalize_schema(spec.input_schema, self._model.dialect)
            if norm.losses:
                new_losses[spec.name] = norm.losses
                st.record(
                    "tool_schema_loss", {"tool": spec.name, "dialect": self._model.dialect, "losses": list(norm.losses)}
                )
            new_map[spec.name] = spec
            new_cls[spec.name] = classify_tool(spec, server_id=st.server_id, allowlist=frozenset(st.allowlist))

        st.tool_map, st.tool_losses, st.tool_cls = new_map, new_losses, new_cls
        if changed:
            st.record("tools_list_changed", {"changed_tools": changed, "approvals_invalidated": True})

    async def _call_model(self, st: _RunState, req: ModelRequest) -> ModelTurn:
        attempt = 0
        while True:
            now = time.monotonic()
            remaining = st.run_deadline - now
            if remaining <= 0:
                raise AgentTimeoutError("Agent run exceeded total wall-clock timeout")
            req_timeout = min(self._config.per_request_timeout_s, remaining)
            req_deadline = now + req_timeout
            cancel_signal = CancelSignal()
            t0 = time.monotonic()
            self._sink.on_model_request(
                {"model": self._model.model_id, "attempt": attempt, "message_count": len(req.messages)}
            )
            thread_finished = threading.Event()

            def _invoke() -> ModelTurn:
                try:
                    return self._model.complete(
                        req, timeout_s=req_timeout, deadline=req_deadline, cancel_signal=cancel_signal
                    )
                finally:
                    thread_finished.set()

            done = anyio.Event()

            async def _watch_cancel() -> None:
                try:
                    await done.wait()
                except anyio.get_cancelled_exc_class():
                    cancel_signal.cancel()
                    raise

            turn: ModelTurn | None = None
            thread_error: BaseException | None = None
            try:
                with anyio.CancelScope(deadline=anyio.current_time() + req_timeout) as scope:
                    async with anyio.create_task_group() as tg:
                        tg.start_soon(_watch_cancel)
                        try:
                            # I-7: abandon_on_cancel=True guarantees <=2s cancellation even on stuck DNS/auth/callback,
                            # while cancel_signal.cancel() still cuts active HttpClient sockets in <1ms.
                            turn = await anyio.to_thread.run_sync(_invoke, abandon_on_cancel=True)
                        except anyio.get_cancelled_exc_class():
                            cancel_signal.cancel()
                            raise
                        except BaseException as exc:  # noqa: BLE001 - capture cleanly before task-group wrapping
                            if not cancel_signal.is_set:
                                thread_error = exc
                        finally:
                            done.set()
                if thread_error is not None:
                    raise thread_error
                if scope.cancelled_caught:
                    cancel_signal.cancel()
                    thread_finished.wait(timeout=_CANCEL_JOIN_GRACE_S)
                    raise AgentTimeoutError(f"Model request timed out after {req_timeout:.2f} s")
                if cancel_signal.is_set or turn is None:
                    thread_finished.wait(timeout=_CANCEL_JOIN_GRACE_S)
                    await anyio.lowlevel.checkpoint()
                    raise AgentTimeoutError(f"Model request cancelled after {req_timeout:.2f} s")
                return turn
            except anyio.get_cancelled_exc_class():
                cancel_signal.cancel()
                thread_finished.wait(timeout=_CANCEL_JOIN_GRACE_S)
                raise
            except DatagruntAgentError as exc:
                if not exc.retryable:
                    self._sink.on_error({"error": str(exc), "kind": type(exc).__name__})
                    raise
                elapsed_ms = (time.monotonic() - t0) * 1000.0
                if attempt >= self._config.max_model_retries:
                    st.record(
                        "model_error",
                        {"error": str(exc), "attempt": attempt, "retryable": False},
                        duration_ms=elapsed_ms,
                    )
                    kind = "rate_limit" if isinstance(exc, AgentRateLimitError) else "transient_provider_error"
                    self._sink.on_error({"error": str(exc), "kind": kind})
                    raise
                attempt += 1
                backoff = min(1.0 * (2 ** (attempt - 1)), 15.0)
                retry_after = exc.retry_after_s if isinstance(exc, AgentRateLimitError) else None
                base_wait = retry_after if retry_after is not None else backoff
                wait_s = min(base_wait + random.uniform(0.0, 0.25), max(0.0, st.run_deadline - time.monotonic()))
                st.record(
                    "model_retry",
                    {"attempt": attempt, "wait_s": round(wait_s, 3), "reason": str(exc)},
                    duration_ms=elapsed_ms,
                )
                if wait_s > 0:
                    await anyio.sleep(wait_s)

    async def _run_mcp_call(
        self, st: _RunState, client: Any, tc: ToolCall, cls: ToolClassification, results: dict[str, ToolResult]
    ) -> None:
        spec = st.tool_map.get(tc.name)
        if spec is None:
            results[tc.call_id] = st.wrap(
                tc.call_id, tc.name, json.dumps({"error": f"Unknown MCP tool: {tc.name}"}), is_error=True
            )
            return

        sig = f"{tc.name}:{canonical_json(tc.arguments)}"
        st.repeated_calls[sig] = st.repeated_calls.get(sig, 0) + 1
        if st.repeated_calls[sig] > self._config.max_repeated_tool_calls:
            st.record("loop_detected", {"tool": tc.name, "count": st.repeated_calls[sig]})
            raise AgentBudgetExceededError(
                f"Repeated identical tool call {tc.name!r} exceeded limit ({self._config.max_repeated_tool_calls})"
            )

        if tc.name in st.tool_losses:
            errs = validate_arguments_against_schema(tc.arguments, spec.input_schema)
            if errs:
                results[tc.call_id] = st.wrap(
                    tc.call_id, tc.name, json.dumps({"error": "Invalid arguments", "details": errs}), is_error=True
                )
                return

        prov = extract_provenance(tc.name, tc.arguments)
        if cls == "write":
            canon_args = canonical_json(tc.arguments)
            ah = approval_hash(spec.definition_sha256, tc.name, tc.arguments)
            req = ApprovalRequest(
                tc.call_id,
                st.server_id,
                tc.name,
                dict(tc.arguments),
                canon_args,
                spec.definition_sha256,
                ah,
                raw_annotations=spec.raw_annotations,
            )
            approved = await _invoke_approval(self._config.approval_callback, req)
            self._sink.on_approval({"call_id": tc.call_id, "tool": tc.name, "approval_hash": ah, "approved": approved})
            st.record(
                "write_approval",
                {
                    "call_id": tc.call_id,
                    "tool": tc.name,
                    "definition_sha256": spec.definition_sha256,
                    "approval_hash": ah,
                    "approved": approved,
                },
            )
            if not approved:
                refusal = json.dumps(
                    {
                        "status": "denied",
                        "reason": "Write tool execution was denied by approval policy.",
                        "approval_hash": ah,
                    }
                )
                results[tc.call_id] = st.wrap(tc.call_id, tc.name, refusal, is_error=True, prov=prov)
                return
            st.approved_hashes.add(ah)
            # M-2: TOCTOU re-check immediately before execution (in case tools/list_changed fired during prompt).
            current_spec = st.tool_map.get(tc.name)
            if (
                st.tools_dirty
                or current_spec is None
                or current_spec.definition_sha256 != spec.definition_sha256
                or ah not in st.approved_hashes
            ):
                st.approved_hashes.discard(ah)
                refusal = json.dumps(
                    {
                        "status": "denied",
                        "reason": "Tool definition changed during approval; re-approval required.",
                        "approval_hash": ah,
                    }
                )
                results[tc.call_id] = st.wrap(tc.call_id, tc.name, refusal, is_error=True, prov=prov)
                return
            st.approved_hashes.discard(ah)

        if "path" in prov and prov["path"] not in st.inspected_files:
            st.inspected_files.append(str(prov["path"]))
        if "sql" in prov:
            st.sql_queries.append(str(prov["sql"]))

        self._sink.on_tool_call({"call_id": tc.call_id, "tool": tc.name, "classification": cls})
        t0 = time.monotonic()
        tool_timeout = min(self._config.per_tool_timeout_s, max(0.01, st.run_deadline - time.monotonic()))
        try:
            with anyio.fail_after(tool_timeout):
                raw_res = await client.call_tool(tc.name, dict(tc.arguments))
            rendered, is_err = translate_mcp_result_content(
                raw_res, capabilities=self._capabilities, max_embedded_bytes=self._config.per_result_max_bytes
            )
        except TimeoutError:
            rendered, is_err = json.dumps({"error": f"Tool {tc.name!r} timed out after {tool_timeout:.2f} s"}), True
        except Exception as exc:  # noqa: BLE001 - isolate tool failure
            rendered, is_err = json.dumps({"error": f"Tool execution error: {exc}"}), True

        tr = st.wrap(tc.call_id, tc.name, rendered, is_error=is_err, prov=prov)
        results[tc.call_id] = tr
        st.record(
            "tool_call",
            {
                "call_id": tc.call_id,
                "tool": tc.name,
                "classification": cls,
                "is_error": is_err,
                "truncated": tr.truncated,
                "byte_count": tr.byte_count,
                "provenance": prov,
            },
            duration_ms=(time.monotonic() - t0) * 1000.0,
        )

    async def _dispatch_turn(self, st: _RunState, client: Any | None, turn: ModelTurn) -> bool:
        """Process assistant tool calls; return ``True`` if a terminal answer was reached."""
        if not turn.tool_calls:
            # M-5: Never treat a truncated empty reply as a successful completed answer.
            if turn.finish_reason == "length" and not turn.text.strip():
                st.status = "error"
                st.record("model_truncated", {"finish_reason": turn.finish_reason})
                raise DatagruntAgentError("Model output was truncated at max_tokens before producing a response")
            if self._output_schema is None:
                st.final_text = st.final_output = turn.text
                return True
            st.output_retries += 1
            st.record(
                "final_answer_missing",
                {"retry": st.output_retries, "max_output_retries": self._config.max_output_retries},
            )
            if st.output_retries > self._config.max_output_retries:
                st.status = "error"
                msg = f"Model did not call {FINAL_ANSWER_TOOL_NAME} after {self._config.max_output_retries} retries"
                err = ({"type": "missing_tool_call", "msg": "Plain text returned instead of submit_final_answer"},)
                raise OutputValidationError(msg, raw_arguments=None, validation_errors=err)
            st.messages.append(
                AgentMessage(
                    role="user",
                    content=(
                        f"Call `{FINAL_ANSWER_TOOL_NAME}` with JSON matching its schema. Do not reply in plain text."
                    ),
                )
            )
            return False

        final_calls = [tc for tc in turn.tool_calls if tc.name == FINAL_ANSWER_TOOL_NAME]
        mcp_calls = [tc for tc in turn.tool_calls if tc.name != FINAL_ANSWER_TOOL_NAME]
        results: dict[str, ToolResult] = {}
        appended_ids: set[str] = set()

        def _append_results_and_close_orphans(*, abort_reason: str | None = None) -> None:
            # I-3: Ensure every emitted tool_call has a matching tool_result so resumed sessions never 400.
            for tc in turn.tool_calls:
                if tc.call_id in appended_ids:
                    continue
                res = results.get(tc.call_id)
                if res is None:
                    reason = abort_reason or "Tool call was aborted before completion."
                    payload = json.dumps({"status": "aborted", "error": reason})
                    res = ToolResult(
                        tc.call_id,
                        tc.name,
                        payload,
                        True,
                        False,
                        len(payload.encode("utf-8")),
                        {"tool": tc.name},
                    )
                st.messages.append(AgentMessage(role="tool", content=res.content, tool_result=res))
                appended_ids.add(tc.call_id)

        try:
            if mcp_calls:
                if client is None:
                    for tc in mcp_calls:
                        results[tc.call_id] = st.wrap(
                            tc.call_id, tc.name, json.dumps({"error": "Tools are disabled."}), is_error=True
                        )
                else:
                    remaining_calls = list(mcp_calls)
                    while remaining_calls:
                        if st.tools_dirty:
                            await self._refresh_tools(st, client, initial=False)
                        # Re-plan one batch at a time so tools/list_changed arriving during an
                        # interactive write approval immediately re-classifies subsequent calls.
                        batch = plan_barrier_batches(remaining_calls, st.tool_cls)[0]
                        remaining_calls = remaining_calls[len(batch.calls) :]
                        if batch.kind == "read_batch" and len(batch.calls) > 1:
                            async with anyio.create_task_group() as tg:
                                for call in batch.calls:
                                    tg.start_soon(self._run_mcp_call, st, client, call, "read", results)
                        else:
                            cls_kind: ToolClassification = "read" if batch.kind == "read_batch" else "write"
                            for call in batch.calls:
                                await self._run_mcp_call(st, client, call, cls_kind, results)

            validated: BaseModel | None = None
            for fc in final_calls:
                if self._output_schema is None:
                    results[fc.call_id] = st.wrap(
                        fc.call_id, fc.name, json.dumps({"error": "No output_schema configured."}), is_error=True
                    )
                    continue
                try:
                    validated = self._output_schema.model_validate(fc.arguments)
                    accepted_payload = json.dumps({"status": "accepted"})
                    results[fc.call_id] = ToolResult(
                        fc.call_id,
                        fc.name,
                        accepted_payload,
                        False,
                        False,
                        len(accepted_payload.encode("utf-8")),
                        {"tool": FINAL_ANSWER_TOOL_NAME},
                    )
                    st.record("final_answer_accepted", {"call_id": fc.call_id})
                except ValidationError as exc:
                    st.output_retries += 1
                    err_list = tuple({"loc": list(e["loc"]), "type": e["type"], "msg": e["msg"]} for e in exc.errors())
                    st.record(
                        "final_answer_invalid",
                        {"call_id": fc.call_id, "retry": st.output_retries, "errors": list(err_list)},
                    )
                    payload = json.dumps({"status": "validation_error", "errors": list(err_list)})
                    results[fc.call_id] = ToolResult(
                        fc.call_id,
                        fc.name,
                        payload,
                        True,
                        False,
                        len(payload.encode("utf-8")),
                        {"tool": FINAL_ANSWER_TOOL_NAME},
                    )
                    if st.output_retries > self._config.max_output_retries:
                        st.status = "error"
                        raise OutputValidationError(
                            f"Structured output failed validation after {self._config.max_output_retries} retries",
                            raw_arguments=dict(fc.arguments),
                            validation_errors=err_list,
                        ) from exc
        except BaseException as exc:
            _append_results_and_close_orphans(abort_reason=str(exc) or type(exc).__name__)
            raise

        _append_results_and_close_orphans()

        if validated is not None:
            st.final_output = validated
            st.final_text = validated.model_dump_json()
            return True
        return False

    async def _execute_loop(self, st: _RunState, client: Any | None) -> None:
        if client is not None:
            await self._refresh_tools(st, client, initial=True)

        for step_num in range(1, self._config.max_steps + 1):
            if time.monotonic() >= st.run_deadline:
                st.status = "timeout"
                st.record("run_timeout", {"step": step_num})
                raise AgentTimeoutError("Agent run exceeded total wall-clock timeout")

            if client is not None and st.tools_dirty:
                await self._refresh_tools(st, client, initial=False)

            tools = list(st.tool_map.values())
            if self._final_answer_spec is not None:
                tools.append(self._final_answer_spec)

            force_tool = (
                FINAL_ANSWER_TOOL_NAME
                if self._final_answer_spec is not None and not st.tool_map and self._capabilities.tool_choice_forcing
                else None
            )
            req = ModelRequest(
                model=self._model.model_id,
                messages=tuple(st.messages),
                tools=tuple(tools),
                system_prompt=self._prompt_info.text,
                force_tool=force_tool,
                max_output_tokens=self._config.max_output_tokens,
                temperature=self._config.temperature,
                thinking_level=self._config.thinking_level,
            )

            t0 = time.monotonic()
            turn = await self._call_model(st, req)
            turn_usage = turn.usage or estimate_usage(
                self._prompt_info.text + "".join(m.content for m in st.messages),
                turn.text + "".join(canonical_json(tc.arguments) for tc in turn.tool_calls),
            )
            st.usage = st.usage + turn_usage
            st.record(
                "model_turn",
                {
                    "step": step_num,
                    "finish_reason": turn.finish_reason,
                    "tool_calls": [tc.name for tc in turn.tool_calls],
                    "usage": turn_usage.to_dict(),
                },
                duration_ms=(time.monotonic() - t0) * 1000.0,
            )

            if self._config.max_total_tokens is not None and st.usage.total_tokens > self._config.max_total_tokens:
                st.status = "budget_exceeded"
                st.record(
                    "budget_exceeded", {"total_tokens": st.usage.total_tokens, "limit": self._config.max_total_tokens}
                )
                raise AgentBudgetExceededError(
                    f"Token budget exceeded: {st.usage.total_tokens} > {self._config.max_total_tokens}"
                )

            st.messages.append(
                AgentMessage(
                    role="assistant", content=turn.text, tool_calls=turn.tool_calls, provider_state=turn.provider_state
                )
            )
            if await self._dispatch_turn(st, client, turn):
                return

        st.status = "budget_exceeded"
        st.record("max_steps_exceeded", {"max_steps": self._config.max_steps})
        raise AgentBudgetExceededError(f"Agent exceeded max_steps ({self._config.max_steps})")

    async def arun(
        self,
        prompt: str,
        *,
        session_path: str | Path | None = None,
        session: SessionData | None = None,
    ) -> AgentResult:
        """Execute the agent loop asynchronously with responsive cancellation and full provenance."""
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("prompt must be a non-empty string")

        if session is not None:
            active = session
        elif session_path is not None and Path(session_path).exists():
            active = load_session(session_path)
        else:
            active = SessionData(
                session_id=f"sess_{uuid.uuid4().hex[:12]}",
                model=self._model.model_id,
                system_prompt_version=self._prompt_info.version,
                system_prompt_sha256=self._prompt_info.sha256,
            )

        st = _RunState(self, active, session_path)
        # I17: drop mismatched provider_state on cross-provider resume and record the drop.
        dropped = 0
        for idx, msg in enumerate(st.messages):
            if msg.provider_state is not None and not msg.provider_state.matches(
                self._model.provider_kind, self._model.model_family
            ):
                dropped += 1
                st.messages[idx] = AgentMessage(msg.role, msg.content, msg.tool_calls, msg.tool_result, None)
        if dropped:
            st.record(
                "provider_state_dropped",
                {
                    "dropped_messages": dropped,
                    "target_provider": self._model.provider_kind,
                    "target_family": self._model.model_family,
                },
            )
        if self._caps_overridden:
            st.record("capability_override", dict(self._config.capability_overrides))

        st.messages.append(AgentMessage(role="user", content=prompt))
        st.record(
            "run_started",
            {
                "model": self._model.model_id,
                "system_prompt_version": self._prompt_info.version,
                "system_prompt_sha256": self._prompt_info.sha256,
            },
        )

        async def _on_elicitation(req: ElicitationRequest) -> mcp_types.ElicitResult | None:
            res = await _invoke_elicitation(self._config.elicitation_callback, req)
            action = res.action if res is not None else "decline"
            st.record(
                "elicitation_response",
                {"server_id": req.server_id, "mode": req.mode, "action": action},
            )
            return res

        def _on_progress(info: dict[str, Any]) -> None:
            if st.progress_count < _MAX_PROGRESS_STEPS:
                st.progress_count += 1
                st.record("mcp_progress", info)

        primary_exc: BaseException | None = None
        try:
            with anyio.CancelScope(deadline=anyio.current_time() + self._config.timeout_s) as outer_scope:
                if self._config.enable_tools:
                    async with open_mcp_client(
                        self._config.mcp_target,
                        allowed_roots=self._config.allowed_roots,
                        on_tools_changed=lambda: setattr(st, "tools_dirty", True),
                        on_progress=_on_progress,
                        on_elicitation=_on_elicitation,
                        read_timeout_seconds=self._config.per_tool_timeout_s,
                    ) as mcp_client:
                        await self._execute_loop(st, mcp_client)
                else:
                    await self._execute_loop(st, None)
            if outer_scope.cancelled_caught:
                st.status = "timeout"
                st.record("run_timeout", {"timeout_s": self._config.timeout_s})
                raise AgentTimeoutError(f"Agent run exceeded total timeout ({self._config.timeout_s} s)")
        except anyio.get_cancelled_exc_class() as exc:
            primary_exc = exc
            st.status = "cancelled"
            st.record("run_cancelled", {})
            raise
        except BaseExceptionGroup as grp:
            unwrapped = _unwrap_exception_group(grp)
            primary_exc = unwrapped
            if isinstance(unwrapped, anyio.get_cancelled_exc_class()):
                st.status = "cancelled"
                st.record("run_cancelled", {})
            raise unwrapped from None
        except BaseException as exc:
            primary_exc = exc
            raise
        finally:
            if primary_exc is not None:
                try:
                    st.flush()
                except Exception:  # noqa: BLE001 - M-10: never mask primary agent/cancellation error
                    pass
            else:
                st.flush()

        return AgentResult(
            output=st.final_output,
            text=st.final_text,
            steps=tuple(st.steps),
            messages=tuple(st.messages),
            usage=st.usage,
            session_id=active.session_id,
            model=self._model.model_id,
            system_prompt_version=self._prompt_info.version,
            system_prompt_sha256=self._prompt_info.sha256,
            status=st.status,
            inspected_files=tuple(st.inspected_files),
            sql_queries=tuple(st.sql_queries),
        )
