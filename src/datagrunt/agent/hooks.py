"""Dependency-free provisional observability hook protocol (#528, I28 / I33).

Callback exceptions are isolated so telemetry/UI hooks never crash an agent run.
"""

from __future__ import annotations

import logging
from typing import Any, Protocol, runtime_checkable

from datagrunt.agent.types import AgentStep

logger = logging.getLogger(__name__)

__all__ = ["AgentEventSink", "SafeEventSink"]


@runtime_checkable
class AgentEventSink(Protocol):
    """Provisional dependency-free event sink for bridging logging, OpenTelemetry, or UIs."""

    def on_step(self, step: AgentStep) -> None: ...
    def on_model_request(self, detail: dict[str, Any]) -> None: ...
    def on_tool_call(self, detail: dict[str, Any]) -> None: ...
    def on_approval(self, detail: dict[str, Any]) -> None: ...
    def on_error(self, detail: dict[str, Any]) -> None: ...


class SafeEventSink:
    """Wraps an optional ``AgentEventSink`` (or partial object) with exception isolation."""

    def __init__(self, sink: Any | None = None) -> None:
        self._sink = sink

    def _emit(self, method: str, payload: Any) -> None:
        if self._sink is None:
            return
        fn = getattr(self._sink, method, None)
        if not callable(fn):
            return
        try:
            fn(payload)
        except Exception:  # noqa: BLE001 - observability hooks must never abort an agent run
            logger.debug("AgentEventSink.%s raised an exception (isolated)", method, exc_info=True)

    def on_step(self, step: AgentStep) -> None:
        self._emit("on_step", step)

    def on_model_request(self, detail: dict[str, Any]) -> None:
        self._emit("on_model_request", detail)

    def on_tool_call(self, detail: dict[str, Any]) -> None:
        self._emit("on_tool_call", detail)

    def on_approval(self, detail: dict[str, Any]) -> None:
        self._emit("on_approval", detail)

    def on_error(self, detail: dict[str, Any]) -> None:
        self._emit("on_error", detail)
