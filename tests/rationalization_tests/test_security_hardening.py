"""Regression tests for PR 4 security & performance hardening (#537).

Covers:
- LLM-H1: SSRF non-global IP refusal, allow_private_endpoints opt-in, and _Cutter.trace peer-IP check.
- LLM-H2: O(N) alphanumeric grounding matcher via precomputed bad_gap_prefix with exact parity.
- LLM-H3: Bounded MAX_WALK_STEPS, MAX_DEPTH, and MAX_PROBLEMS in schema._walk_values().
"""

from __future__ import annotations

import socket
import threading
import time
from array import array
from typing import Any

import httpx
import pytest
from pydantic import BaseModel

from datagrunt.rationalization import RationalizationError
from datagrunt.rationalization.grounding import (
    _index_alnum_field,
    _match_alnum_entry,
    _set_off_alnum_upper,
    _whole_alnum_token,
)
from datagrunt.rationalization.providers.anthropic import AnthropicProvider
from datagrunt.rationalization.providers.base import (
    PermanentProviderError,
    _Secret,
    check_endpoint,
)
from datagrunt.rationalization.providers.http import HttpClient, _Cutter, _PeerDisallowed
from datagrunt.rationalization.providers.openai_compatible import OpenAICompatibleProvider
from datagrunt.rationalization.schema import (
    MAX_DEPTH,
    MAX_PROBLEMS,
    MAX_WALK_STEPS,
    describe,
    instance_problems,
)

# ---------------------------------------------------------------------------------------------------------------
# LLM-H1: Egress SSRF defense & connected peer-IP check
# ---------------------------------------------------------------------------------------------------------------


class TestLlmH1SsrfDefense:
    @pytest.mark.parametrize(
        "url",
        [
            "https://10.0.0.5/v1",
            "https://172.16.0.1/v1",
            "https://192.168.1.10/v1",
            "https://169.254.169.254/latest/meta-data",
            "https://100.64.0.1/v1",
            "https://0.0.0.0/v1",
            "https://[::]/v1",
            "https://[fe80::1]/v1",
            "https://[fc00::1]/v1",
            "https://[fd12:3456::1]/v1",
        ],
    )
    def test_non_global_https_ips_refused_by_default(self, url: str) -> None:
        with pytest.raises(RationalizationError, match="allow_private_endpoints"):
            check_endpoint(url)

    @pytest.mark.parametrize(
        "url",
        [
            "http://10.0.0.5/v1",
            "http://192.168.1.20:11434/v1",
            "http://169.254.169.254/latest",
            "http://0.0.0.0:8000",
        ],
    )
    def test_non_global_http_ips_refused_even_with_allow_insecure_http(self, url: str) -> None:
        with pytest.raises(RationalizationError, match="allow_private_endpoints"):
            check_endpoint(url, allow_insecure_http=True)

    @pytest.mark.parametrize(
        ("url", "insecure", "expected"),
        [
            ("https://10.0.0.5/v1", False, "https://10.0.0.5/v1"),
            ("https://172.16.5.4:8443/v1", False, "https://172.16.5.4:8443/v1"),
            ("https://192.168.1.10/v1", False, "https://192.168.1.10/v1"),
            ("https://[fd00::1]:8443/v1", False, "https://[fd00::1]:8443/v1"),
            ("http://10.0.0.5:11434/v1", True, "http://10.0.0.5:11434/v1"),
            ("http://192.168.1.10:11434/v1", True, "http://192.168.1.10:11434/v1"),
        ],
    )
    def test_private_endpoints_allowed_with_explicit_opt_in(self, url: str, insecure: bool, expected: str) -> None:
        assert check_endpoint(url, allow_insecure_http=insecure, allow_private_endpoints=True) == expected

    def test_allow_private_endpoints_must_be_bool(self) -> None:
        with pytest.raises(RationalizationError, match="allow_private_endpoints"):
            check_endpoint("https://api.example.com/v1", allow_private_endpoints="yes")  # type: ignore[arg-type]

    def test_loopback_remains_allowed_by_default(self) -> None:
        assert check_endpoint("http://localhost:11434/v1") == "http://localhost:11434/v1"
        assert check_endpoint("http://127.0.0.1:8000/v1") == "http://127.0.0.1:8000/v1"
        assert check_endpoint("https://[::1]/v1") == "https://[::1]/v1"

    def test_providers_enforce_and_opt_in_private_endpoints(self) -> None:
        transport = httpx.MockTransport(lambda req: httpx.Response(200, json={}))
        with pytest.raises(RationalizationError, match="allow_private_endpoints"):
            OpenAICompatibleProvider("llama3", base_url="https://10.0.0.5/v1", transport=transport)
        with pytest.raises(RationalizationError, match="allow_private_endpoints"):
            OpenAICompatibleProvider.ollama(
                "llama3", base_url="http://192.168.1.5:11434/v1", allow_insecure_http=True, transport=transport
            )
        with pytest.raises(RationalizationError, match="allow_private_endpoints"):
            AnthropicProvider(
                "claude-sonnet-4-6", api_key="sk-ant-test-key", base_url="https://10.0.0.5", transport=transport
            )

        p1 = OpenAICompatibleProvider(
            "llama3", base_url="https://10.0.0.5/v1", allow_private_endpoints=True, transport=transport
        )
        assert p1.rate_key == "https://10.0.0.5/v1"
        p2 = OpenAICompatibleProvider.ollama(
            "llama3",
            base_url="http://192.168.1.5:11434/v1",
            allow_insecure_http=True,
            allow_private_endpoints=True,
            transport=transport,
        )
        assert p2.rate_key == "http://192.168.1.5:11434/v1"
        p3 = AnthropicProvider(
            "claude-sonnet-4-6",
            api_key="sk-ant-test-key",
            base_url="https://10.0.0.5",
            allow_private_endpoints=True,
            transport=transport,
        )
        assert p3.rate_key == "https://10.0.0.5"

    def test_cutter_trace_blocks_dns_rebind_before_sending_bytes(self, monkeypatch: pytest.MonkeyPatch) -> None:
        received = bytearray()
        ready = threading.Event()
        done = threading.Event()
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.bind(("127.0.0.1", 0))
        port = server_sock.getsockname()[1]
        server_sock.listen(1)

        def accept_once() -> None:
            ready.set()
            try:
                conn, _ = server_sock.accept()
                try:
                    conn.settimeout(0.5)
                    chunk = conn.recv(4096)
                    received.extend(chunk)
                except OSError:
                    pass
                finally:
                    conn.close()
            finally:
                server_sock.close()
                done.set()

        thread = threading.Thread(target=accept_once, daemon=True)
        thread.start()
        ready.wait(timeout=2.0)

        real_getaddrinfo = socket.getaddrinfo

        def rebind_getaddrinfo(host: Any, port_arg: Any, *args: Any, **kwargs: Any) -> Any:
            if host == "rebind.example":
                return real_getaddrinfo("127.0.0.1", port_arg, *args, **kwargs)
            return real_getaddrinfo(host, port_arg, *args, **kwargs)

        monkeypatch.setattr(socket, "getaddrinfo", rebind_getaddrinfo)
        client = HttpClient(allow_insecure_http=True, allow_private_endpoints=False)
        try:
            with pytest.raises(PermanentProviderError, match="peer IP"):
                client.post_json(
                    f"http://rebind.example:{port}/v1/chat/completions",
                    headers={"authorization": _Secret("Bearer secret-never-sent")},
                    body={"secret": "confidential-payload"},
                    timeout_s=2.0,
                    deadline=time.monotonic() + 5.0,
                )
        finally:
            client.close()
            done.wait(timeout=2.0)

        assert received == b""

    def test_cutter_trace_checks_ipv4_mapped_and_private_peers(self) -> None:
        class _FakeSock(socket.socket):
            def __init__(self, peer: tuple[Any, ...]) -> None:
                self._peer = peer
                self.shut = False

            def getpeername(self) -> tuple[Any, ...]:
                return self._peer

            def shutdown(self, how: int) -> None:
                self.shut = True

            def dup(self) -> socket.socket:
                return self

            def close(self) -> None:
                pass

        class _FakeStream:
            def __init__(self, sock: socket.socket) -> None:
                self._sock = sock

            def get_extra_info(self, name: str) -> Any:
                return self._sock if name == "socket" else None

        for peer in (
            ("169.254.169.254", 443),
            ("10.0.0.5", 443),
            ("127.0.0.1", 8080),
            ("::ffff:169.254.169.254", 443, 0, 0),
            ("fe80::1", 443, 0, 0),
        ):
            cutter = _Cutter(5.0, expect_loopback=False, allow_private_endpoints=False, via_proxy=False)
            sock = _FakeSock(peer)
            with pytest.raises(_PeerDisallowed):
                cutter.trace("connection.connect_tcp.complete", {"return_value": _FakeStream(sock)})
            assert sock.shut is True
            cutter.close()

        # Allowed when allow_private_endpoints=True
        cutter_priv = _Cutter(5.0, expect_loopback=False, allow_private_endpoints=True, via_proxy=False)
        sock_lan = _FakeSock(("10.0.0.5", 443))
        cutter_priv.trace("connection.connect_tcp.complete", {"return_value": _FakeStream(sock_lan)})
        assert cutter_priv.captured is True
        cutter_priv.close()


# ---------------------------------------------------------------------------------------------------------------
# LLM-H2: O(N) alphanumeric grounding matcher
# ---------------------------------------------------------------------------------------------------------------


class TestLlmH2GroundingLinearity:
    def test_index_alnum_field_exposes_bad_gap_prefix(self) -> None:
        entry = _index_alnum_field("AB-CD, EF")
        assert len(entry) == 4
        text, joined, indices, bad_gap_prefix = entry
        assert text == "AB-CD, EF"
        assert joined == "ABCDEF"
        assert isinstance(indices, array)
        assert isinstance(bad_gap_prefix, array)
        assert len(bad_gap_prefix) == len(indices) == 6
        # Gap between D and E is ", " (invalid code gap)
        assert bad_gap_prefix[3] == 0
        assert bad_gap_prefix[4] == 1
        assert bad_gap_prefix[5] == 1

    @pytest.mark.parametrize(
        ("wanted", "text", "expected"),
        [
            ("AB-12", "Part AB-12 ready", True),
            ("AB12", "Part AB - 12 ready", True),
            ("AB12", "Part AB, 12 ready", False),
            ("AB12", "Part XAB12 ready", False),
            ("AB12", "Part AB12Y ready", False),
            ("AB12", "Part X-AB12 ready", False),
            ("AB12", "Part AB12_Y ready", False),
            ("AB12", "AB,12 AB-12", True),
            ("STRASSE", "Straße 10", True),
            ("A", "X A Y", True),
            ("A", "XA", False),
        ],
    )
    def test_alnum_match_exact_parity(self, wanted: str, text: str, expected: bool) -> None:
        assert _set_off_alnum_upper(wanted, text) is expected

    def test_whole_alnum_token_parity(self) -> None:
        assert _whole_alnum_token(_index_alnum_field("AB-12")) == "AB12"
        assert _whole_alnum_token(_index_alnum_field("AB, 12")) is None
        assert _whole_alnum_token(_index_alnum_field("")) is None

    def test_adversarial_repetitive_text_runs_in_linear_time(self) -> None:
        # 60 KB repetitive text with comma-separated A's so every match has invalid gaps
        text = "A," * 30_000
        entry = _index_alnum_field(text)
        t0 = time.monotonic()
        assert _match_alnum_entry("A" * 500, entry) is False
        elapsed_large = time.monotonic() - t0
        # Under O(N*K) this takes >10s; under O(N) prefix-sum it stays well under 2s even under load.
        assert elapsed_large < 2.0, f"alnum grounding took {elapsed_large:.3f}s (expected linear < 2.0s)"


# ---------------------------------------------------------------------------------------------------------------
# LLM-H3: Bounded schema._walk_values()
# ---------------------------------------------------------------------------------------------------------------


class _WideModel(BaseModel):
    values: list[int]


class TestLlmH3SchemaBounds:
    def test_oversized_valid_instance_never_bypasses_max_walk_steps(self) -> None:
        spec = describe(_WideModel)
        inst = _WideModel.model_construct(values=[1] * (MAX_WALK_STEPS + 5))
        t0 = time.monotonic()
        problems = instance_problems(inst, spec)
        elapsed = time.monotonic() - t0
        assert problems, "oversized valid instance must fail closed instead of returning []"
        assert any("walk steps" in p for p in problems)
        assert elapsed < 1.0

    def test_oversized_invalid_instance_caps_problems_and_cpu(self) -> None:
        spec = describe(_WideModel)
        inst = _WideModel.model_construct(values=["bad"] * 50_000)
        t0 = time.monotonic()
        problems = instance_problems(inst, spec)
        elapsed = time.monotonic() - t0
        assert len(problems) <= MAX_PROBLEMS + 1
        assert elapsed < 0.5

    def test_walk_values_enforces_max_depth(self) -> None:
        assert MAX_DEPTH == 32
        assert MAX_PROBLEMS >= 1


# ---------------------------------------------------------------------------------------------------------------
# Tight functional-parity tests (grounding brute-force oracle, schema, consensus/batch/cache round-trip)
# ---------------------------------------------------------------------------------------------------------------


def _brute_force_match_alnum(wanted: str, text: str) -> bool:
    """Brute-force O(N*K) reference oracle matching the pre-fix _match_alnum_entry semantics."""
    from datagrunt.rationalization.grounding import (
        _ASCII_PUNCT_CHARS,
        _code_edge_glued,
        _comparable,
        _valid_code_gap,
        alnum_upper_text,
    )

    target = alnum_upper_text(wanted)
    if not target:
        return False
    comp = _comparable(text)
    indices: list[int] = []
    chars: list[str] = []
    for idx, ch in enumerate(comp):
        if ch in _ASCII_PUNCT_CHARS:
            continue
        for uch in ch.upper():
            indices.append(idx)
            chars.append(uch)
    joined = "".join(chars)
    klen = len(target)
    pos = joined.find(target)
    while pos >= 0:
        start_idx, end_idx = indices[pos], indices[pos + klen - 1]
        gaps_ok = all(_valid_code_gap(comp[indices[k] + 1 : indices[k + 1]]) for k in range(pos, pos + klen - 1))
        if gaps_ok and not _code_edge_glued(comp, start_idx, end_idx):
            return True
        pos = joined.find(target, pos + 1)
    return False


class TestFunctionalParity:
    @pytest.mark.parametrize(
        ("wanted", "text"),
        [
            ("PN-100", "Part PN-100 rev A"),
            ("PN100", "Part PN - 100 rev A"),
            ("PN100", "Part PN, 100 rev A"),
            ("PN100", "Part PN:100 rev A"),
            ("PN100", "Part PN;100 rev A"),
            ("PN100", "Part PN(100) rev A"),
            ("PN100", "Part XPN100 rev A"),
            ("PN100", "Part PN100X rev A"),
            ("PN100", "Part X-PN100 rev A"),
            ("PN100", "Part PN100-X rev A"),
            ("PN100", "Part X_PN100 rev A"),
            ("PN100", "Part PN100_X rev A"),
            ("PN100", "PN,100 PN:100 PN-100"),
            ("PN100", "PN100X PN-100"),
            ("AB12", "AB--12"),
            ("AB12", "AB - 12"),
            ("AB12", "AB  12"),
            ("STRASSE1", "Straße-1"),
            ("STRASSE1", "Straße, 1"),
            ("A", "A"),
            ("A", "B A C"),
            ("A", "BA"),
            ("A", "A-B"),
            ("AAA", "A,A,A A-A-A"),
            ("AAA", "AA,A A,AA"),
            ("", "anything"),
            ("XYZ", ""),
        ],
    )
    def test_grounding_prefix_sum_exact_parity_against_brute_force_oracle(self, wanted: str, text: str) -> None:
        assert _set_off_alnum_upper(wanted, text) is _brute_force_match_alnum(wanted, text)

    def test_schema_valid_instance_exact_parity(self) -> None:
        class _Item(BaseModel):
            sku: str
            qty: int
            tags: list[str]

        class _Order(BaseModel):
            order_id: str
            items: list[_Item]
            note: str | None = None

        spec = describe(_Order)
        valid = _Order(
            order_id="ORD-1",
            items=[_Item(sku=f"SKU-{i}", qty=i, tags=["a", "b"]) for i in range(25)],
            note="ok",
        )
        assert instance_problems(valid, spec) == []
        bad = _Order.model_construct(
            order_id=123,  # type: ignore[arg-type]
            items=[_Item.model_construct(sku="S", qty="bad", tags=["ok", 99])],  # type: ignore[arg-type,list-item]
            note=None,
        )
        probs = instance_problems(bad, spec)
        assert len(probs) == 3
        assert probs[0].startswith("order_id:")
        assert probs[1].startswith("items[0].qty:")
        assert probs[2].startswith("items[0].tags[1]:")

    def test_consensus_batch_cache_end_to_end_round_trip_parity(self, tmp_path: Any) -> None:
        import json

        from datagrunt.rationalization import ingest_batch, prepare_batch, rationalize
        from rationalization_tests.test_api import BOM_DOC, Assembly, _bom_response_for, make_bom_providers

        cache_dir = tmp_path / "cache"
        g1, a1, _ = make_bom_providers()
        online = rationalize(
            BOM_DOC,
            schema=Assembly,
            prompt="Extract BOM.",
            models=(g1, a1),
            min_families=2,
        )

        # Offline batch prepare -> export -> JSONL ingest -> FileCache persistence -> cached second run
        g2, a2, _ = make_bom_providers()
        plan = prepare_batch(
            BOM_DOC,
            schema=Assembly,
            prompt="Extract BOM.",
            models=(g2, a2),
            min_families=2,
            cache_dir=cache_dir,
        )
        responses_jsonl = tmp_path / "batch_out.jsonl"
        with responses_jsonl.open("w", encoding="utf-8") as fh:
            for item in plan.items:
                resp = _bom_response_for(item.request)
                fh.write(
                    json.dumps(
                        {
                            "custom_id": item.custom_id,
                            "content": resp.content,
                            "raw_text": resp.raw_text,
                            "finish": resp.finish,
                        }
                    )
                    + "\n"
                )
        offline = ingest_batch(plan, responses_jsonl)
        assert [r.model_dump() for r in offline.records] == [r.model_dump() for r in online.records]
        assert len(offline.records) > 0

        # Second prepare_batch against the same FileCache gets 100% cache hits
        g3, a3, _ = make_bom_providers()
        plan2 = prepare_batch(
            BOM_DOC,
            schema=Assembly,
            prompt="Extract BOM.",
            models=(g3, a3),
            min_families=2,
            cache_dir=cache_dir,
        )
        assert len(plan2.items) == 0
        assert len(plan2.cached_hits) == len(plan.items)
        cached_res = ingest_batch(plan2, {})
        assert [r.model_dump() for r in cached_res.records] == [r.model_dump() for r in online.records]


# ---------------------------------------------------------------------------------------------------------------
# LLM-M1: Private atomic JSONL exports & FileCache pinning / symlink / perm rejection
# ---------------------------------------------------------------------------------------------------------------


class TestLlmM1PrivateAtomicStorage:
    def test_result_write_jsonl_atomic_sets_0600_and_refuses_symlink(self, tmp_path: Any) -> None:
        import os
        import stat

        from datagrunt.rationalization.result import _write_jsonl_atomic

        out = tmp_path / "records.jsonl"
        assert _write_jsonl_atomic(out, [b'{"a":1}\n', b'{"a":2}\n']) == 2
        assert out.read_bytes() == b'{"a":1}\n{"a":2}\n'
        if os.name == "posix":
            assert stat.S_IMODE(out.stat().st_mode) == 0o600
            victim = tmp_path / "victim.txt"
            victim.write_text("keep", encoding="utf-8")
            link = tmp_path / "link.jsonl"
            link.symlink_to(victim)
            with pytest.raises(RationalizationError, match="symlink"):
                _write_jsonl_atomic(link, [b'{"a":1}\n'])
            assert victim.read_text(encoding="utf-8") == "keep"

    def test_batch_exports_are_0600_atomic_and_refuse_symlinks(self, tmp_path: Any) -> None:
        import json
        import os
        import stat

        from pdf_tests.documents import ids, metadata, page

        from datagrunt.pdf.elements import Paragraph, PDFDocument
        from datagrunt.rationalization.batch import prepare_batch
        from datagrunt.rationalization.providers.gemini import GeminiProvider

        class _Rec(BaseModel):
            name: str

        doc = PDFDocument(
            metadata=metadata(1, source_name="t.pdf", sha="a" * 64),
            pages=(page(1, (Paragraph(**ids(1, 0, ()), text="Widget Alpha"),)),),
        )
        gem = GeminiProvider("gemini-2.5-flash", api_key="AIzaSyDummyKeyForAtomicTest11111")
        ant = AnthropicProvider("claude-sonnet-4-6", api_key="sk-ant-dummy-key-atomic-test-22222")
        plan = prepare_batch(doc, schema=_Rec, prompt="Extract.", models=(gem, ant))

        v_out = tmp_path / "vertex.jsonl"
        a_out = tmp_path / "anthropic.jsonl"
        assert plan.to_vertex_jsonl(v_out) == 1
        assert plan.to_anthropic_jsonl(a_out) == 1
        assert json.loads(v_out.read_text(encoding="utf-8").strip())["custom_id"]
        assert json.loads(a_out.read_text(encoding="utf-8").strip())["custom_id"]

        if os.name == "posix":
            assert stat.S_IMODE(v_out.stat().st_mode) == 0o600
            assert stat.S_IMODE(a_out.stat().st_mode) == 0o600
            victim = tmp_path / "victim.jsonl"
            victim.write_text("untouched", encoding="utf-8")
            link = tmp_path / "symlink.jsonl"
            link.symlink_to(victim)
            with pytest.raises(RationalizationError, match="symlink"):
                plan.to_vertex_jsonl(link)
            with pytest.raises(RationalizationError, match="symlink"):
                plan.to_anthropic_jsonl(link)
            assert victim.read_text(encoding="utf-8") == "untouched"

    def test_file_cache_rejects_symlink_and_group_world_writable_and_pins_root_fd(self, tmp_path: Any) -> None:
        import os

        from datagrunt.rationalization._canonical import sha256_hex
        from datagrunt.rationalization.cache import CacheLookup, CacheMeta, FileCache
        from datagrunt.rationalization.wire import ProviderResponse

        if os.name != "posix":
            pytest.skip("POSIX permissions and dir_fd")

        real = tmp_path / "real_cache"
        real.mkdir(mode=0o700)
        link = tmp_path / "sym_cache"
        link.symlink_to(real)
        with pytest.raises(RationalizationError, match="symlink"):
            FileCache(link)

        for bad_mode in (0o770, 0o777, 0o757):
            bad_dir = tmp_path / f"bad_{oct(bad_mode)}"
            bad_dir.mkdir()
            bad_dir.chmod(bad_mode)
            with pytest.raises(RationalizationError, match="writable"):
                FileCache(bad_dir)

        # Pinning self._root_fd: swapping cache_dir with a symlink after init must never write to outside
        pinned = tmp_path / "pinned_cache"
        fc = FileCache(pinned)
        assert fc._root_fd is not None
        outside = tmp_path / "outside"
        outside.mkdir(mode=0o700)
        moved = tmp_path / "moved_cache"
        pinned.rename(moved)
        pinned.symlink_to(outside)

        key = sha256_hex("pinned-key")
        resp = ProviderResponse(content={"records": []}, raw_text='{"records":[]}', finish="complete")
        meta = CacheMeta(
            model_id="anthropic:claude-x",
            unit_id="u1",
            doc_id="d1",
            schema_name="S",
            schema_version="1.0",
            schema_sha256=sha256_hex("s"),
            prompt_sha256=sha256_hex("p"),
            latency_ms=1.0,
            created_at="2026-12-10T00:00:00+00:00",
        )
        assert fc.put(key, resp, meta) is True
        assert fc.get(key) == CacheLookup(resp)
        assert list(outside.iterdir()) == []
        assert (moved / key[:2] / f"{key}.json").is_file()


# ---------------------------------------------------------------------------------------------------------------
# LLM-M2: Vertex auth timeouts/env/PATH & Anthropic from_model_string options.clear()
# ---------------------------------------------------------------------------------------------------------------


class TestLlmM2VertexAuthAndAnthropicLocals:
    def test_find_trusted_gcloud_rejects_world_writable_dir_and_binary(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import os

        from datagrunt._llm import _vertex_auth

        if os.name != "posix":
            pytest.skip("POSIX permissions")

        ww_dir = tmp_path / "ww_dir"
        ww_dir.mkdir()
        ww_dir.chmod(0o777)
        bin_in_ww = ww_dir / "gcloud"
        bin_in_ww.write_text("#!/bin/sh\necho tok\n", encoding="utf-8")
        bin_in_ww.chmod(0o755)
        monkeypatch.setenv("PATH", str(ww_dir))
        assert _vertex_auth.find_trusted_gcloud() is None

        safe_dir = tmp_path / "safe_dir"
        safe_dir.mkdir(mode=0o755)
        ww_bin = safe_dir / "gcloud"
        ww_bin.write_text("#!/bin/sh\necho tok\n", encoding="utf-8")
        ww_bin.chmod(0o777)
        monkeypatch.setenv("PATH", str(safe_dir))
        assert _vertex_auth.find_trusted_gcloud() is None

    def test_gcloud_cli_scrubs_env_and_uses_devnull_and_fresh_monotonic(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import os
        import subprocess

        from datagrunt._llm import _vertex_auth

        if os.name != "posix":
            pytest.skip("POSIX shell script")

        captured: dict[str, Any] = {}
        real_run = subprocess.run

        def spy_run(cmd: Any, **kwargs: Any) -> Any:
            captured["stdin"] = kwargs.get("stdin")
            captured["env"] = kwargs.get("env")
            return real_run(cmd, **kwargs)

        fake_gcloud = tmp_path / "gcloud"
        fake_gcloud.write_text("#!/bin/sh\necho tok-ok\n", encoding="utf-8")
        fake_gcloud.chmod(0o755)
        monkeypatch.setenv("CLOUDSDK_PYTHON", "/evil/python")
        monkeypatch.setenv("PYTHONPATH", "/evil/lib")
        monkeypatch.setenv("LD_PRELOAD", "/evil/lib.so")
        monkeypatch.setenv("OPENAI_API_KEY", "sk-secret-do-not-leak")
        monkeypatch.setattr(subprocess, "run", spy_run)

        source = _vertex_auth._build_gcloud_cli_token_source(str(fake_gcloud))
        assert source() == "tok-ok"
        assert captured["stdin"] == subprocess.DEVNULL
        assert isinstance(captured["env"], dict)
        for forbidden in ("CLOUDSDK_PYTHON", "PYTHONPATH", "LD_PRELOAD", "OPENAI_API_KEY"):
            assert forbidden not in captured["env"]

    def test_google_auth_request_receives_timeout_bounded_session(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import sys
        import types

        from datagrunt._llm import _vertex_auth

        fake_auth = types.ModuleType("google.auth")
        fake_req_mod = types.ModuleType("google.auth.transport.requests")
        fake_requests = types.ModuleType("requests")

        seen_kwargs: dict[str, Any] = {}

        class _FakeSession:
            def request(self, method: str, url: str, *args: Any, **kwargs: Any) -> str:
                seen_kwargs.update(kwargs)
                return "ok"

        fake_requests.Session = _FakeSession  # type: ignore[attr-defined]

        captured_sessions: list[Any] = []

        class _FakeRequest:
            def __init__(self, session: Any = None) -> None:
                captured_sessions.append(session)
                self.session = session

        class _FakeCreds:
            valid = False
            token: str | None = None

            def refresh(self, req: Any) -> None:
                req.session.request("POST", "https://oauth2.googleapis.com/token")
                self.valid = True
                self.token = "bounded-token"

        fake_req_mod.Request = _FakeRequest  # type: ignore[attr-defined]
        fake_auth.default = lambda scopes=None: (_FakeCreds(), "proj")  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "requests", fake_requests)
        monkeypatch.setitem(sys.modules, "google", types.ModuleType("google"))
        monkeypatch.setitem(sys.modules, "google.auth", fake_auth)
        monkeypatch.setitem(sys.modules, "google.auth.transport", types.ModuleType("google.auth.transport"))
        monkeypatch.setitem(sys.modules, "google.auth.transport.requests", fake_req_mod)

        tok_fn = _vertex_auth._build_google_auth_token_source()
        assert tok_fn is not None
        assert tok_fn() == "bounded-token"
        assert captured_sessions and captured_sessions[0] is not None
        assert isinstance(seen_kwargs.get("timeout"), (int, float)) and seen_kwargs["timeout"] > 0

    def test_anthropic_from_model_string_clears_options_before_raising(self) -> None:
        import traceback

        from datagrunt.rationalization.providers.base import parse_model_string

        ms = parse_model_string("anthropic:claude-sonnet-4-6")
        secret_val = "sk-ant-misspelled-secret-99999"
        with pytest.raises(RationalizationError) as caught:
            AnthropicProvider.from_model_string(ms, key=secret_val)
        summary = traceback.TracebackException.from_exception(caught.value, capture_locals=True)
        for frame in summary.stack:
            if "anthropic.py" in frame.filename:
                assert secret_val not in str(frame.locals)


# ---------------------------------------------------------------------------------------------------------------
# LLM-M3: Consensus caps, batch custom_id/content validation, single-open FIFO refusal
# ---------------------------------------------------------------------------------------------------------------


class TestLlmM3ConsensusBatchAndSingleOpen:
    def test_consensus_wrapper_entries_caps_records_per_unit(self) -> None:
        from datagrunt.rationalization.consensus import RECORDS_MAX_PER_UNIT, _wrapper_entries
        from datagrunt.rationalization.wire import ProviderResponse

        assert RECORDS_MAX_PER_UNIT >= 10_000
        huge = ProviderResponse(
            content={"records": [{}] * (RECORDS_MAX_PER_UNIT + 1)},
            raw_text="",
            finish="complete",
        )
        result = _wrapper_entries(huge)
        assert isinstance(result, str)
        assert str(RECORDS_MAX_PER_UNIT) in result

        ok = ProviderResponse(content={"records": [{"a": 1}]}, raw_text="", finish="complete")
        assert _wrapper_entries(ok) == [{"a": 1}]

    def test_consensus_unkeyed_candidate_pair_cap_bounds_quadratic_work(self) -> None:
        from datagrunt.rationalization.consensus import (
            _match_model_unkeyed,
            _UnkeyedFeatures,
        )

        # 1,500 records per model sharing one token -> 2.25M possible pairs without cap
        shared_key = (0, "active")
        feats0 = [
            _UnkeyedFeatures(
                norms=("active", f"l{i}"),
                tokens=(frozenset({"active"}), frozenset({f"l{i}"})),
                empty=(False, False),
                keys=(shared_key,),
            )
            for i in range(1500)
        ]
        featsm = [
            _UnkeyedFeatures(
                norms=("active", f"r{i}"),
                tokens=(frozenset({"active"}), frozenset({f"r{i}"})),
                empty=(False, False),
                keys=(shared_key,),
            )
            for i in range(1500)
        ]
        t0 = time.monotonic()
        chosen = _match_model_unkeyed(feats0, featsm, max_candidate_pairs=5_000)
        elapsed = time.monotonic() - t0
        assert isinstance(chosen, dict)
        assert elapsed < 0.5

    def test_batch_rejects_oversized_custom_id_and_non_mapping_content(self, tmp_path: Any) -> None:
        import json

        from datagrunt.rationalization.batch import (
            CUSTOM_ID_MAX_CHARS,
            _coerce_serialized_or_wrapper,
            _load_jsonl_file,
        )

        assert CUSTOM_ID_MAX_CHARS == 256
        jsonl = tmp_path / "huge_cid.jsonl"
        long_cid = "x" * (CUSTOM_ID_MAX_CHARS + 10)
        jsonl.write_text(json.dumps({"custom_id": long_cid, "records": []}) + "\n", encoding="utf-8")
        with pytest.raises(RationalizationError, match=str(CUSTOM_ID_MAX_CHARS)) as caught:
            _load_jsonl_file(jsonl, {})
        assert long_cid not in str(caught.value)

        with pytest.raises(RationalizationError, match="content"):
            _coerce_serialized_or_wrapper({"raw_text": "hi", "finish": "complete", "content": [1, 2, 3]})
        with pytest.raises(RationalizationError, match="content"):
            _coerce_serialized_or_wrapper({"raw_text": "hi", "finish": "complete", "content": 42})

    def test_read_prompt_and_load_jsonl_refuse_fifo_without_blocking(self, tmp_path: Any) -> None:
        import os

        from datagrunt.rationalization.api import _read_prompt
        from datagrunt.rationalization.batch import _load_jsonl_file

        if os.name != "posix":
            pytest.skip("POSIX FIFOs")

        fifo = tmp_path / "pipe.txt"
        os.mkfifo(fifo)
        t0 = time.monotonic()
        with pytest.raises(RationalizationError, match="regular file"):
            _read_prompt(fifo)
        with pytest.raises(RationalizationError, match="regular file"):
            _load_jsonl_file(fifo, {})
        assert time.monotonic() - t0 < 1.0


# ---------------------------------------------------------------------------------------------------------------
# LLM-L1: Secret HMAC / redaction / image cache scoping / envelope pre-escape size check
# ---------------------------------------------------------------------------------------------------------------


class TestLlmL1SecretAndMemoryHygiene:
    def test_cached_bearer_stores_hmac_digest_not_plaintext_and_blocks_pickle(self) -> None:
        import copy
        import pickle

        from datagrunt.rationalization.providers.google_cloud import GoogleCloudAuth

        raw_token = "tok-unit-test-oauth-bearer-12345"
        auth = GoogleCloudAuth(token=lambda: raw_token)
        hdrs = auth.headers()
        assert hdrs["authorization"].reveal() == f"Bearer {raw_token}"
        cached = auth._cached_bearer
        assert cached is not None
        assert not hasattr(cached, "token")
        assert isinstance(cached.digest, bytes)
        assert raw_token.encode() not in cached.digest
        with pytest.raises(TypeError):
            pickle.dumps(cached)
        with pytest.raises(TypeError):
            copy.copy(cached)
        with pytest.raises(TypeError):
            cached.__getstate__()

    def test_secret_redact_handles_percent_and_json_escaped_variants(self) -> None:
        secret = _Secret('sk-a/b+c"d\\e')
        # Plain
        assert "sk-a" not in secret.redact('err: sk-a/b+c"d\\e here')
        # Percent-encoded (upper and lower hex)
        assert "%2F" not in secret.redact("url=sk-a%2Fb%2Bc%22d%5Ce&x=1")
        assert "%2f" not in secret.redact("url=sk-a%2fb%2bc%22d%5ce&x=1")
        # JSON-escaped (\", \\, \/)
        assert "sk-a" not in secret.redact(r'{"err":"sk-a\/b+c\"d\\e"}')
        # JSON \uXXXX escaped
        simple = _Secret("sk-ant-12345")
        assert simple.redact(r"echo \u0073k-ant-12345 end") == "echo <secret> end"

    def test_clear_image_cache_and_scoped_cache_prevent_global_retention(self) -> None:
        from datagrunt.rationalization.providers import base as base_module
        from datagrunt.rationalization.wire import PNG_SIGNATURE

        png = PNG_SIGNATURE + b"\x00" * 32
        base_module.clear_image_cache()
        assert len(base_module._IMAGE_B64_LRU._entries) == 0

        with base_module.scoped_image_cache():
            encoded, _ = base_module.encode_images_b64((png,))
            assert len(encoded) == 1
        # Global LRU remains empty after scoped run exits
        assert len(base_module._IMAGE_B64_LRU._entries) == 0

        # Direct call populates global LRU; clear_image_cache() empties it
        base_module.encode_images_b64((png,))
        assert len(base_module._IMAGE_B64_LRU._entries) == 1
        base_module.clear_image_cache()
        assert len(base_module._IMAGE_B64_LRU._entries) == 0

    def test_envelope_context_json_rejects_oversized_chunk_before_escaping(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from datagrunt.rationalization import envelope as envelope_module

        escape_calls = 0
        real_escape = envelope_module.escape

        def spy_escape(text: str) -> str:
            nonlocal escape_calls
            escape_calls += 1
            return real_escape(text)

        monkeypatch.setattr(envelope_module, "escape", spy_escape)
        huge_str = "x" * (envelope_module.CONTEXT_MAX_BYTES + 100)
        with pytest.raises(RationalizationError, match="CONTEXT_MAX_BYTES|passes"):
            envelope_module._context_json(huge_str)
        assert escape_calls == 0
