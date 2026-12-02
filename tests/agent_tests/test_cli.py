"""Tests for the standalone ``datagrunt-agent`` CLI (one-shot, REPL, approvals, env config) (#528, I36)."""

from __future__ import annotations

import io
import json
from pathlib import Path

import pytest

from datagrunt.agent.cli import _build_mcp_target, build_parser, main
from datagrunt.agent.mcp_transport import StdioMCPTarget, StreamableHTTPMCPTarget
from datagrunt.agent.models.base import CallableModel
from datagrunt.agent.types import ModelTurn, ToolCall


class _TTYStringIO(io.StringIO):
    def isatty(self) -> bool:
        return True


def test_cli_one_shot_json_trace_and_session_resume(tmp_path: Path) -> None:
    csv_path = tmp_path / "nums.csv"
    csv_path.write_text("a\n1\n2\n", encoding="utf-8")
    sess = tmp_path / "sess.json"
    trace = tmp_path / "trace.json"

    model = CallableModel(
        [
            ModelTurn(tool_calls=(ToolCall("c1", "inspect_file", {"path": str(csv_path)}),)),
            ModelTurn(text="Found 2 rows."),
        ]
    )
    out = io.StringIO()
    err = io.StringIO()
    rc = main(
        [
            "--root",
            str(tmp_path),
            "--no-pdf",
            "--session",
            str(sess),
            "--trace-out",
            str(trace),
            "--json",
            "How many rows?",
        ],
        model_override=model,
        stdin=io.StringIO(""),
        stdout=out,
        stderr=err,
    )
    assert rc == 0, err.getvalue()
    payload = json.loads(out.getvalue())
    assert payload["text"] == "Found 2 rows."
    assert sess.exists()
    assert trace.exists()


def test_cli_non_interactive_write_denied_by_default_and_allowed_with_flag(tmp_path: Path) -> None:
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("x\n1\n", encoding="utf-8")
    out_pq = tmp_path / "out.parquet"

    # Non-interactive without --approve-writes -> DENIED
    m_deny = CallableModel(
        [
            ModelTurn(
                tool_calls=(
                    ToolCall(
                        "w1",
                        "convert_file",
                        {"path": str(csv_path), "output_path": str(out_pq), "output_format": "parquet"},
                    ),
                )
            ),
            ModelTurn(text="Refused."),
        ]
    )
    out = io.StringIO()
    rc = main(
        ["--root", str(tmp_path), "--no-pdf", "--allow-writes", "Convert"],
        model_override=m_deny,
        stdin=io.StringIO(""),
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 0
    assert not out_pq.exists()

    # Non-interactive with --approve-writes --approve-tool wrong_tool -> DENIED
    m_wrong = CallableModel(
        [
            ModelTurn(
                tool_calls=(
                    ToolCall(
                        "w2",
                        "convert_file",
                        {"path": str(csv_path), "output_path": str(out_pq), "output_format": "parquet"},
                    ),
                )
            ),
            ModelTurn(text="Scope denied."),
        ]
    )
    rc2 = main(
        [
            "--root",
            str(tmp_path),
            "--no-pdf",
            "--allow-writes",
            "--approve-writes",
            "--approve-tool",
            "pdf_export",
            "Convert",
        ],
        model_override=m_wrong,
        stdin=io.StringIO(""),
        stdout=io.StringIO(),
        stderr=io.StringIO(),
    )
    assert rc2 == 0
    assert not out_pq.exists()

    # Non-interactive with --approve-writes --approve-tool convert_file -> APPROVED
    m_allow = CallableModel(
        [
            ModelTurn(
                tool_calls=(
                    ToolCall(
                        "w3",
                        "convert_file",
                        {"path": str(csv_path), "output_path": str(out_pq), "output_format": "parquet"},
                    ),
                )
            ),
            ModelTurn(text="Converted."),
        ]
    )
    rc3 = main(
        [
            "--root",
            str(tmp_path),
            "--no-pdf",
            "--allow-writes",
            "--approve-writes",
            "--approve-tool",
            "convert_file",
            "Convert",
        ],
        model_override=m_allow,
        stdin=io.StringIO(""),
        stdout=io.StringIO(),
        stderr=io.StringIO(),
    )
    assert rc3 == 0
    assert out_pq.exists()


def test_cli_interactive_repl_and_tty_approval_prompt(tmp_path: Path) -> None:
    csv_path = tmp_path / "d.csv"
    csv_path.write_text("a\n1\n", encoding="utf-8")
    out_pq = tmp_path / "tty.parquet"

    model = CallableModel(
        [
            ModelTurn(
                tool_calls=(
                    ToolCall(
                        "w1",
                        "convert_file",
                        {"path": str(csv_path), "output_path": str(out_pq), "output_format": "parquet"},
                    ),
                )
            ),
            ModelTurn(text="TTY write approved!"),
        ]
    )
    tty_in = _TTYStringIO("Convert d.csv\ny\n/usage\n/session\n/exit\n")
    out = io.StringIO()
    err = io.StringIO()
    rc = main(
        ["--root", str(tmp_path), "--no-pdf", "--allow-writes"],
        model_override=model,
        stdin=tty_in,
        stdout=out,
        stderr=err,
    )
    assert rc == 0
    assert out_pq.exists()
    assert "Write approval required" in err.getvalue()
    assert "Appr hash:" in err.getvalue()
    assert "TTY write approved!" in out.getvalue()
    assert "session_id=" in out.getvalue()


def test_cli_stdin_piped_and_error_handling(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Missing --model returns exit code 2
    monkeypatch.delenv("DATAGRUNT_AGENT_MODEL", raising=False)
    err = io.StringIO()
    assert main(["hello"], stdin=io.StringIO(""), stdout=io.StringIO(), stderr=err) == 2
    assert "--model" in err.getvalue()

    # Empty '-' stdin prompt returns 2
    assert (
        main(
            ["--no-tools", "-"],
            model_override=CallableModel([]),
            stdin=io.StringIO("   "),
            stdout=io.StringIO(),
            stderr=io.StringIO(),
        )
        == 2
    )

    # Piped stdin works cleanly without positional prompt
    out = io.StringIO()
    rc = main(
        ["--no-tools"],
        model_override=CallableModel([ModelTurn(text="from pipe")]),
        stdin=io.StringIO("piped prompt\n"),
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 0
    assert out.getvalue().strip() == "from pipe"

    # Transport target parsing (--mcp-url with --mcp-header-env, --mcp-stdio, conflict)
    monkeypatch.setenv("MCP_TOK", "Bearer secret-token")
    p = build_parser()
    t_http, _ = _build_mcp_target(
        p.parse_args(["--mcp-url", "https://mcp.example/mcp", "--mcp-header-env", "Authorization=MCP_TOK"])
    )
    assert isinstance(t_http, StreamableHTTPMCPTarget)
    assert "Authorization" in t_http.headers

    t_stdio, _ = _build_mcp_target(p.parse_args(["--mcp-stdio", "datagrunt-mcp --root /tmp"]))
    assert isinstance(t_stdio, StdioMCPTarget)
    assert t_stdio.command == "datagrunt-mcp"
    assert t_stdio.args == ("--root", "/tmp")

    with pytest.raises(ValueError, match="at most one"):
        _build_mcp_target(p.parse_args(["--mcp-url", "https://a.example", "--mcp-stdio", "cmd"]))
    with pytest.raises(ValueError, match="NAME=ENV_VAR"):
        _build_mcp_target(p.parse_args(["--mcp-url", "https://a.example", "--mcp-header-env", "BAD"]))
    with pytest.raises(ValueError, match="unset or empty"):
        _build_mcp_target(p.parse_args(["--mcp-url", "https://a.example", "--mcp-header-env", "X=MISSING_VAR_999"]))

    # Runtime agent error exits with code 1
    rc_err = main(
        ["--no-tools", "boom"],
        model_override=CallableModel([]),  # exhausted -> DatagruntAgentError
        stdin=io.StringIO(""),
        stdout=io.StringIO(),
        stderr=io.StringIO(),
    )
    assert rc_err == 1
