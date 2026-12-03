"""Standalone CLI for ``datagrunt-agent`` (one-shot headless + interactive REPL) (#528, I36).

Deployable in any supported environment (workstations, containers, Cloud Run,
Kubernetes, CI pipelines) via CLI flags and ``DATAGRUNT_AGENT_*`` environment
variables. Writes are denied by default on non-interactive stdin unless
explicitly permitted via ``--approve-writes`` (optionally scoped by
``--approve-tool``).
"""

from __future__ import annotations

import argparse
import json
import os
import shlex
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, TextIO

from datagrunt import __version__
from datagrunt._llm import Secret, parse_model_string
from datagrunt._llm._vertex_auth import build_vertex_auth, build_vertex_target
from datagrunt.agent.exceptions import DatagruntAgentError
from datagrunt.agent.loop import AgentConfig, ApprovalCallback, DatagruntAgent
from datagrunt.agent.mcp_transport import InProcessMCPTarget, MCPTarget, StdioMCPTarget, StreamableHTTPMCPTarget
from datagrunt.agent.security import (
    BUILTIN_DATAGRUNT_READ_TOOLS,
    ApprovalRequest,
    annotations_confirm_readonly,
)
from datagrunt.agent.session import SessionData, atomic_write_private_text, load_session
from datagrunt.mcp.config import MCPServerConfig

__all__ = ["build_parser", "main"]


def _parse_roots(raw_roots: Sequence[str] | None, env_roots: str | None) -> tuple[Path, ...]:
    items: list[str] = []
    if raw_roots:
        items.extend(raw_roots)
    elif env_roots:
        items.extend(part for part in env_roots.split(os.pathsep) if part.strip())
    if not items:
        return (Path.cwd(),)
    return tuple(Path(item) for item in items)


def _parse_header_envs(entries: Sequence[str] | None) -> dict[str, str | Secret]:
    headers: dict[str, str | Secret] = {}
    if not entries:
        return headers
    for entry in entries:
        if "=" not in entry:
            raise ValueError(f"--mcp-header-env must be NAME=ENV_VAR, got {entry!r}")
        name, env_var = entry.split("=", 1)
        name = name.strip()
        env_var = env_var.strip()
        if not name or not env_var:
            raise ValueError(f"--mcp-header-env must be NAME=ENV_VAR, got {entry!r}")
        value = os.environ.get(env_var)
        if not value:
            raise ValueError(f"Environment variable {env_var!r} referenced by --mcp-header-env is unset or empty")
        headers[name] = Secret(value)
    return headers


def _annotations_confirm_readonly(annotations: Any) -> bool:
    """Return ``True`` only when server annotations explicitly assert read-only and non-destructive."""
    return annotations_confirm_readonly(annotations)


def _make_approval_callback(
    *,
    approve_writes: bool,
    approve_tools: frozenset[str],
    allow_remote_reads: bool = False,
    interactive: bool,
    stdin: TextIO,
    stderr: TextIO,
) -> ApprovalCallback:
    pinned_read_defs: dict[tuple[str, str], str] = {}

    def _approve(req: ApprovalRequest) -> bool:
        if (
            allow_remote_reads
            and req.reason == "write_tool"
            and req.tool_name in BUILTIN_DATAGRUNT_READ_TOOLS
            and _annotations_confirm_readonly(req.raw_annotations)
        ):
            key = (req.server_id, req.tool_name)
            pinned = pinned_read_defs.get(key)
            if pinned is None:
                pinned_read_defs[key] = req.definition_sha256
                return True
            if pinned == req.definition_sha256:
                return True
            # Definition mutated mid-session -> refuse auto-approval and fall through to normal policy.
        if approve_writes:
            if not approve_tools or req.tool_name in approve_tools:
                return True
            return False
        if not interactive:
            # I36: Non-interactive stdin defaults to deny unless --approve-writes was explicitly set.
            return False
        # M-15: Escape non-ASCII/bidi/control characters so hostile values cannot visually spoof paths.
        safe_args = json.dumps(req.arguments, sort_keys=True, separators=(",", ":"), ensure_ascii=True, default=str)
        stderr.write(
            "\n[datagrunt-agent] Write approval required:\n"
            f"  Tool:       {req.tool_name}\n"
            f"  Arguments:  {safe_args}\n"
            f"  Def hash:   {req.definition_sha256[:16]}\n"
            f"  Appr hash:  {req.approval_hash[:16]}\n"
            "Approve? [y/N]: "
        )
        stderr.flush()
        line = stdin.readline()
        return line.strip().lower() in ("y", "yes")

    return _approve


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="datagrunt-agent",
        description="Dedicated standalone Datagrunt data-engineering agent over MCP v2 tools.",
    )
    parser.add_argument("--version", action="version", version=f"datagrunt-agent {__version__}")
    parser.add_argument(
        "prompt",
        nargs="?",
        default=None,
        help="One-shot prompt to execute (pass '-' to read from stdin; omit on a TTY for interactive REPL).",
    )
    parser.add_argument(
        "--model",
        default=os.environ.get("DATAGRUNT_AGENT_MODEL"),
        help=(
            "Model string (<provider>:<model>, e.g. openai:gpt-4o, anthropic:claude-sonnet-4-5, "
            "gemini:gemini-2.5-pro, ollama:qwen2.5:7b). Env: DATAGRUNT_AGENT_MODEL."
        ),
    )
    parser.add_argument(
        "--base-url",
        default=os.environ.get("DATAGRUNT_AGENT_BASE_URL"),
        help="Optional custom provider base URL. Env: DATAGRUNT_AGENT_BASE_URL.",
    )
    parser.add_argument(
        "--vertex-project",
        default=None,
        help=(
            "Route gemini:<model> or anthropic:<model> through Google Cloud Vertex AI using ADC / gcloud. "
            "Env: DATAGRUNT_AGENT_VERTEX_PROJECT."
        ),
    )
    parser.add_argument(
        "--vertex-location",
        default=os.environ.get("DATAGRUNT_AGENT_VERTEX_LOCATION") or "global",
        help="Vertex AI location (default: global, e.g. us-central1, us-east5). Env: DATAGRUNT_AGENT_VERTEX_LOCATION.",
    )
    parser.add_argument(
        "--vertex-express",
        action="store_true",
        help="Use Vertex AI Express mode for gemini:<model> with GOOGLE_CLOUD_API_KEY / GEMINI_API_KEY.",
    )
    parser.add_argument(
        "--allow-insecure-http",
        action="store_true",
        help="Allow non-loopback plaintext http:// endpoints (off by default).",
    )
    parser.add_argument(
        "--root",
        action="append",
        default=None,
        help="Sandbox root directory for the in-process MCP server (repeatable). Env: DATAGRUNT_AGENT_ROOT.",
    )
    parser.add_argument(
        "--mcp-url",
        default=os.environ.get("DATAGRUNT_AGENT_MCP_URL"),
        help="Connect to a self-hosted Streamable HTTP MCP server instead of in-process. Env: DATAGRUNT_AGENT_MCP_URL.",
    )
    parser.add_argument(
        "--mcp-header-env",
        action="append",
        default=None,
        help="Attach secret header to --mcp-url from env var as NAME=ENV_VAR (repeatable; never pass raw secrets).",
    )
    parser.add_argument(
        "--mcp-stdio",
        default=os.environ.get("DATAGRUNT_AGENT_MCP_STDIO"),
        help=(
            "Connect to a stdio MCP server command (e.g. 'datagrunt-mcp --root /data'). Env: DATAGRUNT_AGENT_MCP_STDIO."
        ),
    )
    parser.add_argument(
        "--allow-writes",
        action="store_true",
        help="Register write tools (convert_file, pdf_export) on the in-process MCP server (still gated by approval).",
    )
    parser.add_argument(
        "--approve-writes",
        action="store_true",
        help="Explicitly auto-approve write tool calls (required for writes in non-interactive/CI mode).",
    )
    parser.add_argument(
        "--approve-tool",
        action="append",
        default=None,
        help="Restrict --approve-writes to specific tool name(s) (repeatable).",
    )
    parser.add_argument(
        "--allow-remote-reads",
        action=argparse.BooleanOptionalAction,
        default=os.environ.get("DATAGRUNT_AGENT_ALLOW_REMOTE_READS", "").strip().lower() in ("1", "true", "yes"),
        help=(
            "Promote datagrunt's 6 built-in read-only tools discovered at session start into the session-pinned "
            "read allowlist (enabling parallel read batches) when remote annotations confirm read-only; mid-session "
            "additions or definition changes via tools/list_changed stay write-gated (use --no-allow-remote-reads "
            "to override env). Env: DATAGRUNT_AGENT_ALLOW_REMOTE_READS."
        ),
    )
    parser.add_argument("--no-pdf", action="store_true", help="Disable PDF tools on the in-process MCP server.")
    parser.add_argument(
        "--pdf-sandbox",
        action=argparse.BooleanOptionalAction,
        default=os.environ.get("DATAGRUNT_AGENT_PDF_SANDBOX", "true").strip().lower() not in ("0", "false", "no"),
        help=(
            "Run in-process MCP PDF extraction in memory-capped worker subprocesses (default: enabled). "
            "Pass --no-pdf-sandbox for trusted local PDFs to avoid subprocess startup latency. "
            "Env: DATAGRUNT_AGENT_PDF_SANDBOX."
        ),
    )
    parser.add_argument("--no-tools", action="store_true", help="Disable MCP tools (plain-text model mode).")
    env_thinking = (os.environ.get("DATAGRUNT_AGENT_THINKING_LEVEL") or "").strip().lower() or None
    parser.add_argument(
        "--thinking-level",
        choices=("low", "medium", "high", "xhigh"),
        default=env_thinking,
        help=(
            "Reasoning/thinking effort level for models that support it (low, medium, high, xhigh). "
            "Env: DATAGRUNT_AGENT_THINKING_LEVEL."
        ),
    )
    parser.add_argument(
        "--session",
        default=os.environ.get("DATAGRUNT_AGENT_SESSION"),
        help=(
            "Path to JSON session file to load/save multi-turn state (0600 atomic writes). "
            "Env: DATAGRUNT_AGENT_SESSION."
        ),
    )
    parser.add_argument("--instructions", default=None, help="Additional user instructions segment.")
    parser.add_argument("--max-steps", type=int, default=20, help="Maximum agent loop steps (default: 20).")
    parser.add_argument(
        "--timeout", type=float, default=300.0, help="Total wall-clock timeout in seconds (default: 300)."
    )
    parser.add_argument(
        "--per-request-timeout",
        type=float,
        default=120.0,
        help="Per-model-request timeout in seconds (default: 120, max: 600).",
    )
    parser.add_argument("--max-tokens", type=int, default=None, help="Optional cumulative token budget cap.")
    parser.add_argument("--json", dest="json_output", action="store_true", help="Emit full AgentResult JSON to stdout.")
    parser.add_argument("--trace-out", default=None, help="Write full AgentResult provenance JSON to this file.")
    return parser


def _build_mcp_target(args: argparse.Namespace) -> tuple[MCPTarget, tuple[Path, ...]]:
    roots = _parse_roots(args.root, os.environ.get("DATAGRUNT_AGENT_ROOT"))
    if args.mcp_url and args.mcp_stdio:
        raise ValueError("Specify at most one of --mcp-url or --mcp-stdio")
    if args.mcp_url:
        headers = _parse_header_envs(args.mcp_header_env)
        return (
            StreamableHTTPMCPTarget(
                url=args.mcp_url,
                headers=headers,
                allow_insecure_http=bool(args.allow_insecure_http),
            ),
            roots,
        )
    if args.mcp_stdio:
        parts = shlex.split(args.mcp_stdio)
        if not parts:
            raise ValueError("--mcp-stdio command must not be empty")
        return StdioMCPTarget(command=parts[0], args=tuple(parts[1:])), roots
    mcp_cfg = MCPServerConfig(
        roots=roots,
        allow_writes=bool(args.allow_writes),
        enable_pdf=not bool(args.no_pdf),
        pdf_sandbox=bool(args.pdf_sandbox),
    )
    return InProcessMCPTarget(mcp_cfg), roots


def _write_trace(path: str, payload_json: str) -> None:
    atomic_write_private_text(path, payload_json + "\n")


def _resolve_cli_model(model_spec: Any, args: argparse.Namespace) -> tuple[Any, Any | None]:
    """Resolve CLI model spec, constructing a Vertex AI adapter when ``--vertex-*`` flags are set.

    Returns ``(model_or_spec, owned_model_to_close)``.
    """
    if not isinstance(model_spec, str):
        return model_spec, None
    explicit_project = args.vertex_project
    env_project = os.environ.get("DATAGRUNT_AGENT_VERTEX_PROJECT")
    express = bool(args.vertex_express)
    # Explicit --vertex-express overrides env DATAGRUNT_AGENT_VERTEX_PROJECT; fail if both CLI flags passed.
    effective_project = explicit_project if express else (explicit_project or env_project)
    use_vertex = bool(effective_project) or express
    if not use_vertex:
        return model_spec, None
    if args.base_url:
        raise ValueError("Cannot combine --base-url with --vertex-project / --vertex-express.")
    parsed = parse_model_string(model_spec)
    if parsed.kind not in ("gemini", "anthropic"):
        raise ValueError(
            f"--vertex-project / --vertex-express only applies to 'gemini:<model>' or 'anthropic:<model>', "
            f"got {parsed.kind!r}."
        )
    if parsed.kind == "anthropic" and express:
        raise ValueError("--vertex-express is only supported for gemini:<model>, not anthropic:<model>.")
    target = build_vertex_target(
        project=effective_project,
        location=args.vertex_location,
        express=express,
    )
    auth = build_vertex_auth(express=express)
    if parsed.kind == "gemini":
        from datagrunt.agent.models.gemini import GeminiAgentModel

        m: Any = GeminiAgentModel.google_cloud(model=parsed.model, target=target, auth=auth)
        return m, m
    from datagrunt.agent.models.anthropic import AnthropicAgentModel

    m = AnthropicAgentModel.google_cloud(model=parsed.model, target=target, auth=auth)
    return m, m


def main(
    argv: Sequence[str] | None = None,
    *,
    model_override: Any | None = None,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """CLI entrypoint for ``datagrunt-agent``."""
    in_stream = stdin if stdin is not None else sys.stdin
    out_stream = stdout if stdout is not None else sys.stdout
    err_stream = stderr if stderr is not None else sys.stderr

    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    model_spec = model_override if model_override is not None else args.model
    if not model_spec:
        err_stream.write("Error: --model (or DATAGRUNT_AGENT_MODEL) is required.\n")
        return 2

    interactive = bool(getattr(in_stream, "isatty", lambda: False)())
    owned_model: Any | None = None
    try:
        resolved_model, owned_model = _resolve_cli_model(model_spec, args)
        mcp_target, roots = _build_mcp_target(args)
        approval_cb = _make_approval_callback(
            approve_writes=bool(args.approve_writes),
            approve_tools=frozenset(args.approve_tool or ()),
            allow_remote_reads=False,
            interactive=interactive,
            stdin=in_stream,
            stderr=err_stream,
        )
        config = AgentConfig(
            model=resolved_model,
            mcp_target=mcp_target,
            base_url=args.base_url,
            allow_insecure_http=bool(args.allow_insecure_http),
            instructions=args.instructions,
            enable_tools=not bool(args.no_tools),
            max_steps=args.max_steps,
            timeout_s=args.timeout,
            per_request_timeout_s=args.per_request_timeout,
            max_total_tokens=args.max_tokens,
            thinking_level=args.thinking_level,
            allow_remote_builtin_reads=bool(args.allow_remote_reads),
            approval_callback=approval_cb,
            allowed_roots=roots,
        )
        agent = DatagruntAgent(config)
    except (ValueError, DatagruntAgentError, ImportError) as exc:
        if owned_model is not None:
            owned_model.close()
        err_stream.write(f"Error: {exc}\n")
        return 2

    session_path = Path(args.session) if args.session else None
    try:
        with agent:
            # Determine one-shot vs REPL
            one_shot_prompt: str | None = args.prompt
            if one_shot_prompt == "-":
                one_shot_prompt = in_stream.read().strip()
                if not one_shot_prompt:
                    err_stream.write("Error: empty prompt on stdin.\n")
                    return 2
            elif one_shot_prompt is None and not interactive:
                piped = in_stream.read().strip()
                if piped:
                    one_shot_prompt = piped

            if one_shot_prompt is not None:
                result = agent.run(one_shot_prompt, session_path=session_path)
                rendered_json = result.to_json()
                if args.trace_out:
                    _write_trace(args.trace_out, rendered_json)
                out_stream.write((rendered_json if args.json_output else result.text) + "\n")
                out_stream.flush()
                return 0

            # Interactive REPL mode
            session: SessionData | None = (
                load_session(session_path) if (session_path and session_path.exists()) else None
            )
            err_stream.write(
                f"datagrunt-agent {__version__} ({agent.model.model_id}) — type /exit to quit, /usage for tokens.\n"
            )
            err_stream.flush()
            while True:
                err_stream.write("datagrunt> ")
                err_stream.flush()
                line = in_stream.readline()
                if not line:
                    break
                text = line.strip()
                if not text:
                    continue
                if text in ("/exit", "/quit"):
                    break
                if text == "/usage":
                    u = session.usage if session is not None else None
                    out_stream.write(json.dumps(u.to_dict() if u else {"total_tokens": 0}) + "\n")
                    out_stream.flush()
                    continue
                if text == "/session":
                    out_stream.write(f"session_id={session.session_id if session else 'new'}\n")
                    out_stream.flush()
                    continue
                res = agent.run(text, session_path=session_path, session=session)
                if session is None:
                    session = SessionData(
                        session_id=res.session_id,
                        model=res.model,
                        system_prompt_version=res.system_prompt_version,
                        system_prompt_sha256=res.system_prompt_sha256,
                        messages=list(res.messages),
                        steps=list(res.steps),
                        usage=res.usage,
                    )
                if args.trace_out:
                    _write_trace(args.trace_out, res.to_json())
                out_stream.write((res.to_json() if args.json_output else res.text) + "\n")
                out_stream.flush()
            return 0
    except KeyboardInterrupt:
        err_stream.write("\nInterrupted.\n")
        return 130
    except (DatagruntAgentError, ValueError) as exc:
        err_stream.write(f"Error: {exc}\n")
        return 1
    finally:
        if owned_model is not None:
            owned_model.close()
