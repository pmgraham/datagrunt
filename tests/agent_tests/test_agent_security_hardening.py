"""Security hardening regression tests for Agent schema regex (AGENT-H1) and session loading (CLI-M1)."""

from __future__ import annotations

import os
import re
import time
from pathlib import Path

import pytest

from datagrunt.agent._safe_regex import UnsafeRegexError, compile_safe_regex, safe_regex_search
from datagrunt.agent.exceptions import SessionError
from datagrunt.agent.schema import _MAX_PATTERN_INPUT_LEN, validate_arguments_against_schema
from datagrunt.agent.session import MAX_SESSION_BYTES, SessionData, load_session, save_session
from datagrunt.agent.types import AgentMessage, AgentStep, ProviderState, TokenUsage, ToolCall, ToolResult


class TestAgentSchemaRegexHardening:
    """AGENT-H1: linear-time regex evaluation + fail-closed pattern and length handling."""

    @pytest.mark.parametrize(
        ("pattern", "value", "should_match"),
        [
            (r"^[A-Z]{2}\d+$", "AB123", True),
            (r"^[A-Z]{2}\d+$", "ab123", False),
            (r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$", "user.name+1@example.com", True),
            (r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$", "not-an-email", False),
            (r"foo|bar", "xxbarzz", True),
            (r"foo|bar", "xxbazzz", False),
            (r"^(?:cat|dog){1,3}$", "catdog", True),
            (r"^(?:cat|dog){1,3}$", "catdogcatdog", False),
            (r"\bword\b", "a word here", True),
            (r"\bword\b", "awordhere", False),
            (r"[^0-9]+", "abc", True),
            (r"[^0-9]+", "123", False),
            (r"a\.b", "a.b", True),
            (r"a\.b", "axb", False),
            (r"^\s*\w+\s*$", "  hello_1  ", True),
            (r"(?i)^hello$", "HeLLo", True),
            (r"^\x41\u0042$", "AB", True),
        ],
    )
    def test_valid_patterns_match_accurately(self, pattern: str, value: str, should_match: bool) -> None:
        schema = {"type": "object", "properties": {"v": {"type": "string", "pattern": pattern}}}
        errs = validate_arguments_against_schema({"v": value}, schema)
        if should_match:
            assert errs == []
        else:
            assert len(errs) == 1
            assert "pattern" in errs[0]

    @pytest.mark.parametrize(
        ("pattern", "value"),
        [
            (r"^(a+)+$", "a" * 35 + "!"),
            (r"^(a|aa)+$", "a" * 35 + "!"),
            (r"^([a-zA-Z]+)*$", "a" * 35 + "!"),
            (r"^(a+){20}$", "a" * 40 + "!"),
            (r"(a*)*b", "a" * 4095 + "c"),
            (r"^(.*a){20}$", "a" * 100 + "!"),
        ],
    )
    def test_catastrophic_backtracking_patterns_finish_in_linear_time(self, pattern: str, value: str) -> None:
        schema = {"type": "object", "properties": {"s": {"type": "string", "pattern": pattern}}}
        t0 = time.monotonic()
        errs = validate_arguments_against_schema({"s": value}, schema)
        elapsed = time.monotonic() - t0
        assert elapsed < 0.25, f"Regex evaluation took {elapsed:.3f}s (possible ReDoS)"
        assert len(errs) == 1
        assert "pattern" in errs[0]

    def test_backtracking_pattern_matching_input_still_succeeds_fast(self) -> None:
        schema = {"type": "object", "properties": {"s": {"type": "string", "pattern": r"^(a+)+$"}}}
        t0 = time.monotonic()
        errs = validate_arguments_against_schema({"s": "a" * 2000}, schema)
        assert time.monotonic() - t0 < 0.25
        assert errs == []

    @pytest.mark.parametrize(
        "unsafe_or_invalid_pattern",
        [
            r"(a+)\1+$",  # backreference (non-regular)
            r"(?=a)a",  # positive lookahead
            r"(?!b)a",  # negative lookahead
            r"(?<=a)b",  # lookbehind
            r"[unclosed",  # invalid regex syntax
            r"(unclosed",  # unclosed group
            r"extra)",  # unmatched closing paren
            r"a\\",  # wait - valid escaped backslash; use trailing single backslash below
            "trailing\\",  # trailing backslash
            r"*leading",  # nothing to repeat
            r"^*",  # quantifier on anchor
            r"a**",  # double quantifier
            r"a{3,1}",  # reversed range
            r"a{100000}",  # state explosion repetition (>4 digits)
            r"a{300}",  # repetition bound > 256
            r"\x1",  # truncated hex escape
            r"\xZZ",  # invalid hex escape
            r"\q",  # unknown alphabetic escape
            r"[z-a]",  # out-of-order range in class
            r"[a-\d]",  # shorthand at end of range
            "[a\\",  # trailing backslash in class
            r"[\q]",  # unknown escape in class
            "(" * 70 + "a" + ")" * 70,  # parse depth exceeded
            r"(a|b|c|d|e|f|g|h){200}",  # NFA state budget exceeded
            "a" * 2048,  # pattern length exceeds cap
        ],
    )
    def test_unsupported_or_invalid_patterns_fail_closed(self, unsafe_or_invalid_pattern: str) -> None:
        if unsafe_or_invalid_pattern == r"a\\":
            assert safe_regex_search(unsafe_or_invalid_pattern, "a\\") is True
            return
        schema = {"type": "object", "properties": {"s": {"type": "string", "pattern": unsafe_or_invalid_pattern}}}
        t0 = time.monotonic()
        errs = validate_arguments_against_schema({"s": "aaaa"}, schema)
        assert time.monotonic() - t0 < 0.25
        assert len(errs) == 1
        assert "pattern" in errs[0]

    def test_safe_regex_additional_constructs_and_error_checks(self) -> None:
        assert safe_regex_search("", "anything") is True
        assert safe_regex_search(r"\D+\W+\S+", "abc!@#x") is True
        assert safe_regex_search(r"\D+", "12345") is False
        assert safe_regex_search(r"\Bfoo\B", "afoob") is True
        assert safe_regex_search(r"\Bfoo\B", " foo ") is False
        assert safe_regex_search(r"(?i:^[a-f0-9_]+$)", "AbCd_12") is True
        assert safe_regex_search(r"(?i)^[^x-z\d]+$", "ABC") is True
        assert safe_regex_search(r"(?i)^[^x-z\d]+$", "X") is False
        assert safe_regex_search(r"(?:(?i)hello)", "HELLO") is True
        assert safe_regex_search(r"^a{2,}$", "aaa") is True
        assert safe_regex_search(r"^a{0,0}$", "") is True
        assert safe_regex_search(r"^a{notq}$", "a{notq}") is True
        assert safe_regex_search(r"^a{2,x}$", "a{2,x}") is True
        assert safe_regex_search(r"^[\n\x41\u0042\b\-\d]+$", "\nAB\b-9") is True
        assert safe_regex_search(r"^[\d-a]+$", "3-a") is True
        # Multi-character Unicode case mappings (e.g. ß -> SS, İ -> i\u0307) must never crash with TypeError.
        assert safe_regex_search(r"(?i)[a-z]", "ß") is False
        assert safe_regex_search(r"(?i)[a-z]", "\u0130") is False
        assert safe_regex_search(r"(?i)[ß-ÿ]", "a") is False
        assert safe_regex_search(r"(?i)[ß-ÿ]", "ß") is True
        with pytest.raises(UnsafeRegexError):
            compile_safe_regex(123)  # type: ignore[arg-type]

    def test_step_budget_enforced_even_for_assertion_only_patterns(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import datagrunt.agent._safe_regex as safe_re

        monkeypatch.setattr(safe_re, "_MAX_STEP_BUDGET", 5)
        with pytest.raises(UnsafeRegexError, match="step safety budget"):
            safe_regex_search(r"\b\B", "a" * 20)

    def test_overlong_input_fails_closed_instead_of_skipping_pattern(self) -> None:
        schema = {"type": "object", "properties": {"code": {"type": "string", "pattern": r"^[A-Z]+$"}}}
        # Exact boundary length succeeds when matching
        exact_boundary = "A" * _MAX_PATTERN_INPUT_LEN
        assert validate_arguments_against_schema({"code": exact_boundary}, schema) == []

        overlong = "A" * (_MAX_PATTERN_INPUT_LEN + 1)
        errs = validate_arguments_against_schema({"code": overlong}, schema)
        assert len(errs) == 1
        assert "exceeds max pattern" in errs[0]

    def test_valid_regex_exact_parity_with_stdlib_re_search(self) -> None:
        """Functional parity oracle: safe_regex_search agrees 100% with re.search on valid JSON Schema patterns."""
        patterns = [
            r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",  # UUID
            r"^\d{4}-\d{2}-\d{2}$",  # ISO date
            r"^(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)(?:-[0-9A-Za-z.-]+)?$",  # semver
            r"^#[0-9A-Fa-f]{6}$",  # hex color
            r"^[a-zA-Z_][a-zA-Z0-9_]{0,31}$",  # identifier
            r"^(GET|POST|PUT|DELETE|PATCH)$",  # HTTP method
            r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$",  # email
            r"\b(?:sales|revenue|profit)\b",  # word boundary alternation
            r"^[^/\x00]+$",  # negated class with hex escape
            r"(?i)^csv|parquet|xlsx$",  # case-insensitive
            r"^[a-z]+(?:-[a-z0-9]+)*$",  # kebab-case
            r"^\+?[1-9]\d{1,14}$",  # E.164 phone
            r"^a*?b+$",  # non-greedy quantifier
            r"\Astart.*end\Z",  # \A / \Z anchors
            r"[-a-z]+",  # leading hyphen in char class
            r"[]a-z]+",  # leading ] in char class
        ]
        samples = [
            "",
            "550e8400-e29b-41d4-a716-446655440000",
            "550e8400-e29b-41d4-a716-44665544000g",
            "2026-12-10",
            "26-12-10",
            "1.2.3-alpha.1",
            "01.2.3",
            "#ff00AA",
            "#fff",
            "valid_ident_9",
            "9invalid",
            "POST",
            "OPTIONS",
            "alice.smith+tag@example.org",
            "bad@",
            "total revenue grew",
            "prerevenue",
            "safe-file.csv",
            "bad/path.csv",
            "CSV",
            "PaRqUeT",
            "my-kebab-2",
            "my--kebab",
            "+14155552671",
            "01234",
            "aaabbb",
            "start middle end",
            "start\nend",
            "-abc",
            "]abc",
        ]
        for pat in patterns:
            compiled = re.compile(pat)
            for text in samples:
                expected = compiled.search(text) is not None
                actual = safe_regex_search(pat, text)
                assert actual is expected, f"Parity mismatch for pattern={pat!r} text={text!r}: {actual} != {expected}"


class TestAgentSessionLoadHardening:
    """CLI-M1: load_session refuses symlinks, non-regular files, and oversized session files."""

    def test_load_session_refuses_symlink(self, tmp_path: Path) -> None:
        real = tmp_path / "real_session.json"
        sess = SessionData(
            session_id="s1",
            model="openai:gpt-4o",
            system_prompt_version="1.0.0",
            system_prompt_sha256="abc123",
        )
        save_session(sess, real)
        link = tmp_path / "link_session.json"
        link.symlink_to(real)

        with pytest.raises(SessionError, match="symlink"):
            load_session(link)

    def test_load_session_refuses_fifo_non_regular_file(self, tmp_path: Path) -> None:
        if os.name != "posix":
            pytest.skip("FIFO test requires POSIX")
        fifo = tmp_path / "session.fifo"
        os.mkfifo(fifo)
        t0 = time.monotonic()
        with pytest.raises(SessionError, match="regular file|Could not read"):
            load_session(fifo)
        assert time.monotonic() - t0 < 1.0

    def test_load_session_enforces_max_bytes_cap(self, tmp_path: Path) -> None:
        assert MAX_SESSION_BYTES >= 1024 * 1024
        sess_path = tmp_path / "big_session.json"
        sess = SessionData(
            session_id="s-big",
            model="openai:gpt-4o",
            system_prompt_version="1.0.0",
            system_prompt_sha256="abc123",
        )
        save_session(sess, sess_path)
        size = sess_path.stat().st_size

        # Loading with a cap smaller than the file must fail closed.
        with pytest.raises(SessionError, match="exceeds maximum"):
            load_session(sess_path, max_bytes=size - 1)

        # Loading with a sufficient cap succeeds.
        loaded = load_session(sess_path, max_bytes=size + 100)
        assert loaded.session_id == "s-big"

        with pytest.raises(ValueError, match="max_bytes"):
            load_session(sess_path, max_bytes=0)

        bad_utf8 = tmp_path / "bad_utf8.json"
        bad_utf8.write_bytes(b"\xff\xfe\xfd")
        with pytest.raises(SessionError, match="UTF-8"):
            load_session(bad_utf8)

    def test_valid_session_save_load_roundtrip_exact_parity(self, tmp_path: Path) -> None:
        """Functional parity: full realistic SessionData round-trips identically through hardened load_session."""
        sess_path = tmp_path / "full_session.json"
        original = SessionData(
            session_id="sess-parity-42",
            model="openai:gpt-4o",
            system_prompt_version="1.0.0",
            system_prompt_sha256="f" * 64,
            usage=TokenUsage(input_tokens=120, output_tokens=45, total_tokens=165, estimated=False),
            messages=[
                AgentMessage(role="user", content="Summarize Q4 sales — café naïve 日本語"),
                AgentMessage(
                    role="assistant",
                    content="Inspecting file.",
                    tool_calls=(
                        ToolCall(
                            call_id="c1",
                            name="inspect_file",
                            arguments={"path": "sales.csv", "lenient": False},
                            provider_call_id="call_abc",
                        ),
                    ),
                    provider_state=ProviderState(
                        provider_kind="openai",
                        model_family="openai",
                        payload={"reasoning_content": "check schema first"},
                    ),
                ),
                AgentMessage(
                    role="tool",
                    content='{"columns":["id","amount"]}',
                    tool_result=ToolResult(
                        call_id="c1",
                        name="inspect_file",
                        content='{"columns":["id","amount"]}',
                        is_error=False,
                        truncated=False,
                        byte_count=27,
                        provenance={"path": "sales.csv"},
                    ),
                ),
                AgentMessage(role="assistant", content="Total revenue is $1,250.00."),
            ],
            steps=[
                AgentStep(
                    step_index=0,
                    kind="tool_call",
                    timestamp="2026-12-10T12:00:00+00:00",
                    duration_ms=12.5,
                    detail={"tool": "inspect_file"},
                ),
            ],
        )
        save_session(original, sess_path)
        loaded = load_session(sess_path)
        assert loaded.to_dict() == original.to_dict()
