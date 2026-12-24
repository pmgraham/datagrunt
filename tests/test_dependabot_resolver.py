"""Unit and integration-style tests for scripts/dependabot_resolver.py and dependabot-auto-resolve workflow."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import subprocess
import sys
import threading
import time
import types
from pathlib import Path

import pytest
import yaml  # type: ignore[import-untyped]

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"
WORKFLOW_PATH = ROOT / ".github" / "workflows" / "dependabot-auto-resolve.yml"
SKILL_PATH = ROOT / ".agents" / "skills" / "dependabot-auto-resolve" / "SKILL.md"


def _load_resolver_module():
    path = SCRIPTS_DIR / "dependabot_resolver.py"
    if not path.is_file():
        raise FileNotFoundError(f"Missing resolver script: {path}")
    spec = importlib.util.spec_from_file_location("dependabot_resolver", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["dependabot_resolver"] = mod
    spec.loader.exec_module(mod)
    return mod


def _make_snapshot(
    dr,
    *,
    label: str = "before",
    commit_sha: str = "abc1234",
    cargo_clippy_ok: bool = True,
    cargo_fmt_ok: bool = True,
    rust_tests_passed: tuple[str, ...] = ("delimiter::tests::tab_is_candidate_char",),
    rust_tests_failed: tuple[str, ...] = (),
    rust_tests_skipped: tuple[str, ...] = (),
    py_rust_tests_passed: tuple[str, ...] = ("tests/test_cli.py::test_cli_help",),
    py_rust_tests_failed: tuple[str, ...] = (),
    py_rust_tests_skipped: tuple[str, ...] = (),
    py_fallback_tests_passed: tuple[str, ...] = ("tests/test_cli.py::test_cli_help",),
    py_fallback_tests_failed: tuple[str, ...] = (),
    py_fallback_tests_skipped: tuple[str, ...] = (),
    ruff_ok: bool = True,
    mypy_ok: bool = True,
    smoke_ok: bool = True,
    errors: tuple[str, ...] = (),
    tree_sha: str = "",
):
    return dr.VerificationSnapshot(
        label=label,
        commit_sha=commit_sha,
        cargo_clippy_ok=cargo_clippy_ok,
        cargo_fmt_ok=cargo_fmt_ok,
        rust_tests_passed=rust_tests_passed,
        rust_tests_failed=rust_tests_failed,
        rust_tests_skipped=rust_tests_skipped,
        py_rust_tests_passed=py_rust_tests_passed,
        py_rust_tests_failed=py_rust_tests_failed,
        py_rust_tests_skipped=py_rust_tests_skipped,
        py_fallback_tests_passed=py_fallback_tests_passed,
        py_fallback_tests_failed=py_fallback_tests_failed,
        py_fallback_tests_skipped=py_fallback_tests_skipped,
        ruff_ok=ruff_ok,
        mypy_ok=mypy_ok,
        smoke_ok=smoke_ok,
        errors=errors,
        tree_sha=tree_sha,
    )


# ---------------------------------------------------------------------------
# 1. Input validators
# ---------------------------------------------------------------------------


def test_validate_repo_accepts_valid_and_rejects_malicious() -> None:
    dr = _load_resolver_module()
    assert dr.validate_repo("pmgraham/datagrunt") == "pmgraham/datagrunt"
    assert dr.validate_repo("org_1/my.repo-2") == "org_1/my.repo-2"

    for bad in (
        "",
        "datagrunt",
        "a/b/c",
        "-owner/repo",
        "owner/-repo",
        "owner/..repo",
        "../evil",
        "owner/.hidden",
        ".hidden/repo",
        "owner/repo name",
        "owner/repo\n",
        "owner/" + "x" * 200,
    ):
        with pytest.raises(ValueError):
            dr.validate_repo(bad)


def test_validate_git_ref_accepts_valid_and_rejects_malicious() -> None:
    dr = _load_resolver_module()
    assert dr.validate_git_ref("main") == "main"
    assert dr.validate_git_ref("HEAD~1") == "HEAD~1"
    assert dr.validate_git_ref("refs/heads/dependabot/cargo/rust/fancy-regex-0.20.2") == (
        "refs/heads/dependabot/cargo/rust/fancy-regex-0.20.2"
    )
    assert dr.validate_git_ref("v5.8.2") == "v5.8.2"

    for bad in (
        "",
        "-b",
        "--upload-pack=evil",
        "a..b",
        "refs/../etc/passwd",
        "branch with space",
        "main;id",
        "main\n",
        "a" * 257,
    ):
        with pytest.raises(ValueError):
            dr.validate_git_ref(bad)


def test_validate_positive_int_accepts_valid_and_rejects_invalid() -> None:
    dr = _load_resolver_module()
    assert dr.validate_positive_int(1) == 1
    assert dr.validate_positive_int("42") == 42
    assert dr.validate_positive_int(" 7 ") == 7

    for bad in (0, -1, -999, "0", "-5", "12abc", "٢", "", "   ", True, False, 1.5, None):
        with pytest.raises(ValueError):
            dr.validate_positive_int(bad)


# ---------------------------------------------------------------------------
# 2. Trust gates & containment
# ---------------------------------------------------------------------------


def test_is_trusted_dependabot_pr_and_issue_gates() -> None:
    dr = _load_resolver_module()
    trusted_pr = {
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
    }
    assert dr.is_trusted_dependabot_pr(trusted_pr, "pmgraham/datagrunt")[0] is True

    app_pr = {
        "author": {"login": "app/dependabot"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "PmGraham"},
    }
    assert dr.is_trusted_dependabot_pr(app_pr, "pmgraham/datagrunt")[0] is True

    assert dr.is_trusted_dependabot_pr({**trusted_pr, "author": {"login": "evil"}}, "pmgraham/datagrunt")[0] is False
    assert dr.is_trusted_dependabot_pr({**trusted_pr, "isDraft": True}, "pmgraham/datagrunt")[0] is False
    assert dr.is_trusted_dependabot_pr({**trusted_pr, "isDraft": None}, "pmgraham/datagrunt")[0] is False
    assert dr.is_trusted_dependabot_pr({**trusted_pr, "isCrossRepository": True}, "pmgraham/datagrunt")[0] is False
    assert dr.is_trusted_dependabot_pr({**trusted_pr, "isCrossRepository": None}, "pmgraham/datagrunt")[0] is False
    assert (
        dr.is_trusted_dependabot_pr(
            {k: v for k, v in trusted_pr.items() if k != "isCrossRepository"},
            "pmgraham/datagrunt",
        )[0]
        is False
    )
    assert (
        dr.is_trusted_dependabot_pr(
            {k: v for k, v in trusted_pr.items() if k != "headRepositoryOwner"},
            "pmgraham/datagrunt",
        )[0]
        is False
    )
    assert (
        dr.is_trusted_dependabot_pr(
            {**trusted_pr, "headRepositoryOwner": {"login": "attacker"}},
            "pmgraham/datagrunt",
        )[0]
        is False
    )

    bot_issue = {"author": {"login": "dependabot[bot]"}, "authorAssociation": "NONE", "labels": []}
    assert dr.is_trusted_dependabot_issue(bot_issue)[0] is True

    owner_labeled = {
        "author": {"login": "pmgraham"},
        "authorAssociation": "OWNER",
        "labels": [{"name": "Dependabot"}],
    }
    assert dr.is_trusted_dependabot_issue(owner_labeled)[0] is True

    untrusted_issue = {
        "author": {"login": "stranger"},
        "authorAssociation": "NONE",
        "labels": [{"name": "dependabot"}],
    }
    assert dr.is_trusted_dependabot_issue(untrusted_issue)[0] is False


def test_verify_changed_files_containment_for_datagrunt_ecosystems() -> None:
    dr = _load_resolver_module()

    assert dr.verify_changed_files_containment(["pyproject.toml"], "pip") == (True, ())
    assert dr.verify_changed_files_containment(["pyproject.toml", "uv.lock"], "pip") == (True, ())
    assert dr.verify_changed_files_containment(["rust/Cargo.lock"], "cargo") == (True, ())
    assert dr.verify_changed_files_containment(
        ["rust/Cargo.toml", "rust/Cargo.lock", "rust/datagrunt-core/Cargo.toml", "rust/datagrunt-python/Cargo.toml"],
        "cargo",
    ) == (True, ())
    assert dr.verify_changed_files_containment([".github/workflows/ci.yml"], "github-actions") == (True, ())
    assert dr.verify_changed_files_containment([".github/actions/setup/action.yaml"], "github-actions") == (True, ())

    assert dr.verify_changed_files_containment([], "cargo") == (False, ("<no-changed-files>",))
    assert dr.verify_changed_files_containment(["pyproject.toml", "src/datagrunt/__init__.py"], "pip") == (
        False,
        ("src/datagrunt/__init__.py",),
    )
    assert dr.verify_changed_files_containment(["rust/Cargo.lock", "rust/datagrunt-core/src/lib.rs"], "cargo") == (
        False,
        ("rust/datagrunt-core/src/lib.rs",),
    )
    assert dr.verify_changed_files_containment(["rust/Cargo.lock"], "pip")[0] is False
    assert dr.verify_changed_files_containment(["pyproject.toml"], "cargo")[0] is False

    for bad in ("../pyproject.toml", "/etc/passwd", ".git/config", "pyproject.toml\x00evil", "rust\\Cargo.lock"):
        ok, violations = dr.verify_changed_files_containment([bad], "pip")
        assert ok is False
        assert bad in violations


# ---------------------------------------------------------------------------
# 3. Parsing & breaking-change detection
# ---------------------------------------------------------------------------


def test_parse_dependency_update_across_datagrunt_ecosystems() -> None:
    dr = _load_resolver_module()

    cargo_patch = dr.parse_dependency_update(
        "chore(deps): bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
        "",
        ["rust/Cargo.toml", "rust/Cargo.lock"],
    )
    assert cargo_patch == dr.DependencyUpdate(
        package="fancy-regex",
        from_version="0.20.0",
        to_version="0.20.2",
        ecosystem="cargo",
        bump_type="patch",
    )

    pip_dev = dr.parse_dependency_update(
        "chore(deps-dev): update ruff requirement from <0.17,>=0.15.17 to >=0.15.17,<0.18",
        "Updates the requirements on [ruff](https://github.com/astral-sh/ruff) to permit the latest version.",
        ["pyproject.toml"],
    )
    assert pip_dev.ecosystem == "pip"
    assert pip_dev.package == "ruff"
    assert pip_dev.bump_type == "minor"

    pip_major = dr.parse_dependency_update(
        "chore(deps): update duckdb requirement from >=1.5.3 to >=2.0.0",
        "Bumps [duckdb](https://github.com/duckdb/duckdb) from `1.5.3` to `2.0.0`.",
        ["pyproject.toml"],
    )
    assert pip_major.ecosystem == "pip"
    assert pip_major.package == "duckdb"
    assert pip_major.bump_type == "major"

    gha_patch = dr.parse_dependency_update(
        "chore(deps): bump astral-sh/setup-uv from 10.4.0 to 10.4.2",
        "",
        [".github/workflows/ci.yml", ".github/workflows/auto-publish-site.yml"],
    )
    assert gha_patch.ecosystem == "github-actions"
    assert gha_patch.package == "astral-sh/setup-uv"
    assert gha_patch.bump_type == "patch"

    gha_digest = dr.parse_dependency_update(
        "chore(deps): bump actions/checkout from 1111111 to 2222222",
        "",
        [".github/workflows/ci.yml"],
    )
    assert gha_digest.ecosystem == "github-actions"
    assert gha_digest.bump_type == "digest"

    issue_pip_known = dr.parse_dependency_update(
        "Bump ruff from 0.17.0 to 0.17.7", "Please update ruff", (), repo_dir=ROOT
    )
    assert issue_pip_known.ecosystem == "pip"
    assert issue_pip_known.package == "ruff"

    false_pip = dr.parse_dependency_update("Update pipeline config from 1.0.0 to 2.0.0", "Deploy pipeline tuning", ())
    assert false_pip.ecosystem == "unknown"


def test_detect_breaking_changes_datagrunt_invariants(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dr = _load_resolver_module()
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("USE_VERTEX", raising=False)

    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "datagrunt"\nrequires-python = ">=3.11"\ndependencies = [\n    "duckdb>=1.5.3",\n]\n'
        '[project.optional-dependencies]\npdf = [\n    "Pillow>=13.0.0",\n]\ndev = [\n    "ruff>=0.15.17,<0.18",\n]\n',
        encoding="utf-8",
    )
    (tmp_path / "rust" / "datagrunt-python").mkdir(parents=True)
    (tmp_path / "rust" / "datagrunt-python" / "Cargo.toml").write_text(
        '[package]\nname = "datagrunt-python"\n[dependencies]\npyo3 = { version = "0.30", '
        'features = ["extension-module", "abi3-py311"] }\n',
        encoding="utf-8",
    )

    minor_pip = dr.DependencyUpdate("polars", "1.41.2", "1.42.0", "pip", "minor")
    for marker_body in (
        "BREAKING CHANGE: removed legacy API",
        "This release is backwards-incompatible with 1.x.",
        "Drops support for Python 3.11.",
    ):
        rep = dr.detect_breaking_changes(minor_pip, marker_body, "", tmp_path, use_ai=False)
        assert rep.has_breaking_changes is True
        assert rep.reasons

    # Raising requires-python above >=3.11 breaks datagrunt's Python floor
    py_floor_rep = dr.detect_breaking_changes(minor_pip, "", '+requires-python = ">=3.12"\n', tmp_path)
    assert py_floor_rep.has_breaking_changes is True
    assert "incompatible_python_version" in py_floor_rep.signals

    # Removing abi3-py311 breaks wheel ABI floor
    cargo_upd = dr.DependencyUpdate("pyo3", "0.30.1", "0.31.0", "cargo", "major")
    (tmp_path / "rust" / "datagrunt-python" / "Cargo.toml").write_text(
        '[package]\nname = "datagrunt-python"\n[dependencies]\npyo3 = { version = "0.31", '
        'features = ["extension-module"] }\n',
        encoding="utf-8",
    )
    abi_rep = dr.detect_breaking_changes(
        cargo_upd,
        "Updated pyo3",
        '+++ b/rust/datagrunt-python/Cargo.toml\n+pyo3 = { version = "0.31", features = ["extension-module"] }\n',
        tmp_path,
    )
    assert abi_rep.has_breaking_changes is True
    assert "abi3_py311_missing" in abi_rep.signals

    # Restore abi3-py311 and verify clean minor update passes
    (tmp_path / "rust" / "datagrunt-python" / "Cargo.toml").write_text(
        '[package]\nname = "datagrunt-python"\n[dependencies]\npyo3 = { version = "0.30", '
        'features = ["extension-module", "abi3-py311"] }\n',
        encoding="utf-8",
    )
    clean_rep = dr.detect_breaking_changes(minor_pip, "Bug fixes and performance improvements.", "", tmp_path)
    assert clean_rep.has_breaking_changes is False

    # Adding an upper bound to a runtime dependency violates datagrunt library dependency policy
    upper_bound_diff = '+++ b/pyproject.toml\n+    "duckdb>=1.5.3,<2.0",\n'
    upper_rep = dr.detect_breaking_changes(minor_pip, "Update duckdb", upper_bound_diff, tmp_path)
    assert upper_rep.has_breaking_changes is True
    assert "runtime_dependency_upper_bounded" in upper_rep.signals


def test_detect_breaking_changes_github_actions_allowlist_and_sha_pinning(tmp_path: Path) -> None:
    dr = _load_resolver_module()
    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    ci_yml = wf_dir / "ci.yml"
    gha_update = dr.DependencyUpdate("actions/checkout", "v4", "v5", "github-actions", "major")

    # Unpinned tag fails
    ci_yml.write_text(
        "name: CI\non: [push]\njobs:\n  test:\n    runs-on: ubuntu-latest\n"
        "    steps:\n      - uses: actions/checkout@v5\n",
        encoding="utf-8",
    )
    rep_unpinned = dr.detect_breaking_changes(
        gha_update, "", "+++ b/.github/workflows/ci.yml\n+      - uses: actions/checkout@v5\n", tmp_path
    )
    assert rep_unpinned.has_breaking_changes is True
    assert "unpinned_github_action" in rep_unpinned.signals

    # Disallowed third-party action fails even when SHA-pinned
    sha = "b4ffde65f46336ab88eb53be808477a3936bae11"
    ci_yml.write_text(
        "name: CI\non: [push]\njobs:\n  test:\n    runs-on: ubuntu-latest\n"
        f"    steps:\n      - uses: evil-org/action@{sha}\n",
        encoding="utf-8",
    )
    rep_disallowed = dr.detect_breaking_changes(
        gha_update, "", f"+++ b/.github/workflows/ci.yml\n+      - uses: evil-org/action@{sha}\n", tmp_path
    )
    assert rep_disallowed.has_breaking_changes is True
    assert "disallowed_github_action" in rep_disallowed.signals

    # Tab indentation fails YAML validation
    ci_yml.write_text("name: CI\non: [push]\njobs:\n\ttest:\n    runs-on: ubuntu-latest\n", encoding="utf-8")
    rep_yaml = dr.detect_breaking_changes(gha_update, "", "+++ b/.github/workflows/ci.yml\n", tmp_path)
    assert rep_yaml.has_breaking_changes is True
    assert "invalid_workflow_yaml" in rep_yaml.signals

    # Allowed + 40-char SHA pinned passes
    ci_yml.write_text(
        "name: CI\non: [push]\njobs:\n  test:\n    runs-on: ubuntu-latest\n"
        f"    steps:\n      - uses: actions/checkout@{sha} # v5\n",
        encoding="utf-8",
    )
    rep_ok = dr.detect_breaking_changes(
        gha_update, "", f"+++ b/.github/workflows/ci.yml\n+      - uses: actions/checkout@{sha} # v5\n", tmp_path
    )
    assert rep_ok.has_breaking_changes is False


def test_pillow_security_floor_and_missing_pyyaml_fail_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dr = _load_resolver_module()
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "datagrunt"\nrequires-python = ">=3.11"\ndependencies = ["duckdb>=1.5.3"]\n',
        encoding="utf-8",
    )

    for bad_spec in ("Pillow", "Pillow==12.0.0", "Pillow>=12.9.0", "Pillow>=13.0.0,<14"):
        failures: list[str] = []
        signals: list[str] = []
        dr._check_pillow_spec(bad_spec, failures, signals)
        assert failures
        assert "pillow_security_floor_lowered" in signals

    ok_failures: list[str] = []
    ok_signals: list[str] = []
    dr._check_pillow_spec("Pillow>=13.0.0", ok_failures, ok_signals)
    assert ok_failures == []
    assert ok_signals == []

    monkeypatch.setattr(
        dr.importlib,
        "import_module",
        lambda name: (
            (_ for _ in ()).throw(ImportError("No module named yaml"))
            if name == "yaml"
            else importlib.import_module(name)
        ),
    )
    yaml_errs = dr._check_yaml_structure("name: CI\non: [push]\n", ".github/workflows/ci.yml")
    assert yaml_errs
    assert "PyYAML" in yaml_errs[0]


# ---------------------------------------------------------------------------
# 4. Antigravity SDK read-only review & ToolCall security policies
# ---------------------------------------------------------------------------


def test_ai_review_scrubs_env_falls_back_and_enforces_readonly_toolcall_policies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    assert dr.resolve_model_chain("") == ("gemini-helium", "gemini-4-neon")
    assert dr.is_retryable_model_error(RuntimeError("429 RESOURCE_EXHAUSTED"))
    assert dr.is_retryable_model_error(RuntimeError("503 UNAVAILABLE"))
    assert not dr.is_retryable_model_error(RuntimeError("400 Bad Request"))

    repo_dir = tmp_path / "datagrunt"
    (repo_dir / ".git").mkdir(parents=True)
    (repo_dir / "README.md").write_text("datagrunt\n", encoding="utf-8")
    (repo_dir / ".env.example").write_text("FOO=bar\n", encoding="utf-8")
    (repo_dir / ".env").write_text("SECRET=1\n", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("nope\n", encoding="utf-8")
    escape_link = repo_dir / "escape.txt"
    escape_link.symlink_to(outside)

    class FakeToolCall:
        def __init__(self, name: str, args: dict | None = None, canonical_path: str | None = None) -> None:
            self.name = name
            self.args = args or {}
            self.canonical_path = canonical_path

    class FakePolicy:
        @staticmethod
        def allow_all():
            raise AssertionError("allow_all must never be called")

        @staticmethod
        def deny_all():
            return ("deny_all", {})

        @staticmethod
        def deny(tool: str, **kwargs):
            return ("deny", {"tool": tool, **kwargs})

        @staticmethod
        def allow(tool: str, **kwargs):
            return ("allow", {"tool": tool, **kwargs})

        @staticmethod
        def workspace_only(workspaces):
            return [("workspace_only", {"workspaces": list(workspaces)})]

    policies = dr.build_readonly_agent_policies(repo_dir=repo_dir, policy_module=FakePolicy)
    assert ("deny_all", {}) in policies
    assert any(kind == "deny" and meta["tool"] == "run_command" for kind, meta in policies)
    allowed = {meta["tool"]: meta for kind, meta in policies if kind == "allow"}
    assert set(allowed) == {"view_file", "list_directory", "search_directory", "find_file", "finish"}

    pred = allowed["view_file"]["when"]
    assert pred(FakeToolCall("view_file", canonical_path=str(repo_dir / "README.md"))) is True
    assert pred({"file_path": str(repo_dir / ".env.example")}) is True
    assert pred(FakeToolCall("view_file", canonical_path=str(repo_dir / ".env"))) is False
    assert pred(FakeToolCall("view_file", canonical_path=str(repo_dir / ".git" / "config"))) is False
    assert pred(FakeToolCall("view_file", canonical_path=str(escape_link))) is False
    assert pred(FakeToolCall("view_file", canonical_path=str(outside))) is False
    assert pred({}) is False

    monkeypatch.setenv("GITHUB_TOKEN", "ghp_secret")
    monkeypatch.setenv("GH_TOKEN", "gho_secret")
    monkeypatch.setenv("BUMP_APP_PRIVATE_KEY", "pem_secret")
    monkeypatch.setenv("SITE_APP_PRIVATE_KEY", "pem_secret2")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")

    attempted: list[str] = []

    async def fake_chat(model_name: str, **_kwargs) -> str:
        attempted.append(model_name)
        if model_name == "gemini-helium":
            raise RuntimeError("429 RESOURCE_EXHAUSTED")
        return json.dumps({"has_breaking_changes": False, "confidence": "high", "reasons": [], "signals": []})

    monkeypatch.setattr(dr, "_chat_with_model", fake_chat)
    update = dr.DependencyUpdate("duckdb", "1.5.3", "2.0.0", "pip", "major")
    report = dr.detect_breaking_changes(update, "BREAKING CHANGE: old API removed", "", repo_dir, use_ai=True)
    assert attempted == ["gemini-helium", "gemini-4-neon"]
    assert report.ai_reviewed is True
    assert report.ai_model == "gemini-4-neon"
    assert report.has_breaking_changes is False
    # Parent env keeps tokens so concurrent gh threads stay authenticated; scrubbed child env drops them all
    child_env = dr.build_scrubbed_ai_env(os.environ)
    for key in ("GITHUB_TOKEN", "GH_TOKEN", "BUMP_APP_PRIVATE_KEY", "SITE_APP_PRIVATE_KEY", "GIT_CONFIG_COUNT"):
        assert os.environ.get(key) is not None
        assert key not in child_env


def test_chat_with_model_uses_types_capabilities_without_run_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    captured: dict[str, object] = {}

    class FakeBuiltinTools:
        VIEW_FILE = "view_file"
        LIST_DIR = "list_directory"
        SEARCH_DIR = "search_directory"
        FIND_FILE = "find_file"
        FINISH = "finish"
        RUN_COMMAND = "run_command"

    class FakeCapabilitiesConfig:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    class FakeLocalAgentConfig:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    class FakePolicy:
        @staticmethod
        def deny_all():
            return ("deny_all",)

        @staticmethod
        def deny(tool: str, **_kwargs):
            return ("deny", tool)

        @staticmethod
        def allow(tool: str, **_kwargs):
            return ("allow", tool)

    class FakeAgent:
        def __init__(self, config):
            self.config = config

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def chat(self, prompt: str):
            async def _gen():
                yield '{"has_breaking_changes": false}'

            return _gen()

    fake_types = types.ModuleType("google.antigravity.types")
    setattr(fake_types, "BuiltinTools", FakeBuiltinTools)
    setattr(fake_types, "CapabilitiesConfig", FakeCapabilitiesConfig)
    fake_hooks = types.ModuleType("google.antigravity.hooks")
    setattr(fake_hooks, "policy", FakePolicy)
    fake_ag = types.ModuleType("google.antigravity")
    setattr(fake_ag, "Agent", FakeAgent)
    setattr(fake_ag, "LocalAgentConfig", FakeLocalAgentConfig)
    setattr(fake_ag, "hooks", fake_hooks)
    setattr(fake_ag, "types", fake_types)
    fake_google = types.ModuleType("google")
    setattr(fake_google, "antigravity", fake_ag)

    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.antigravity", fake_ag)
    monkeypatch.setitem(sys.modules, "google.antigravity.hooks", fake_hooks)
    monkeypatch.setitem(sys.modules, "google.antigravity.hooks.policy", FakePolicy)
    monkeypatch.setitem(sys.modules, "google.antigravity.types", fake_types)

    raw_out = asyncio.run(
        dr._chat_with_model(
            "gemini-helium",
            system_instructions="sys",
            prompt="check",
            app_data_dir=str(tmp_path / "brain"),
            save_dir=str(tmp_path / "sessions"),
            repo_dir=tmp_path,
            use_vertex=False,
            gcp_project=None,
            gcp_location="us-central1",
        )
    )
    assert "has_breaking_changes" in raw_out
    caps = captured["capabilities"]
    assert isinstance(caps, FakeCapabilitiesConfig)
    assert caps.kwargs["enable_subagents"] is False
    assert FakeBuiltinTools.RUN_COMMAND not in caps.kwargs["enabled_tools"]


def test_ai_review_subprocess_env_isolation_and_fail_closed_verdicts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_parent_secret")
    monkeypatch.setenv("GH_TOKEN", "gho_parent_secret")
    monkeypatch.setenv("BUMP_APP_PRIVATE_KEY", "pem_parent")
    monkeypatch.setenv("SITE_APP_PRIVATE_KEY", "pem_parent2")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GEMINI_API_KEY", "test-ai-key")

    scrubbed = dr.build_scrubbed_ai_env(os.environ)
    assert scrubbed.get("GEMINI_API_KEY") == "test-ai-key"
    for forbidden in ("GITHUB_TOKEN", "GH_TOKEN", "BUMP_APP_PRIVATE_KEY", "SITE_APP_PRIVATE_KEY", "GIT_CONFIG_COUNT"):
        assert forbidden not in scrubbed
        assert os.environ.get(forbidden) is not None

    long_body = ("Release notes filler.\n" * 800) + "\n## Breaking Changes\nBREAKING CHANGE: legacy API removed.\n"
    excerpt = dr._prepare_ai_body_excerpt(long_body, max_chars=2000)
    assert len(excerpt) <= 2100
    assert "BREAKING CHANGE: legacy API removed." in excerpt

    captured_child: dict[str, object] = {}

    def fake_run_ai_subproc(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        captured_child["cmd"] = cmd
        captured_child["env"] = dict(env or {})
        captured_child["stdin"] = stdin_text
        return (
            0,
            json.dumps({"verdict": {"has_breaking_changes": False, "confidence": "high"}, "model": "gemini-4-neon"}),
            "",
        )

    monkeypatch.setattr(dr, "run_command", fake_run_ai_subproc)
    update = dr.DependencyUpdate("duckdb", "1.5.3", "2.0.0", "pip", "major")
    verdict, model = dr._run_ai_breaking_change_review_isolated(update, long_body, "", tmp_path)
    assert verdict is not None and verdict["has_breaking_changes"] is False
    assert model == "gemini-4-neon"
    child_env = captured_child["env"]
    assert isinstance(child_env, dict)
    assert "GH_TOKEN" not in child_env and "GITHUB_TOKEN" not in child_env and "GIT_CONFIG_COUNT" not in child_env
    assert child_env.get("GEMINI_API_KEY") == "test-ai-key"
    assert os.environ.get("GH_TOKEN") == "gho_parent_secret"

    monkeypatch.setattr(dr, "_run_ai_breaking_change_review_isolated", lambda *a, **kw: (None, None))
    none_rep = dr.detect_breaking_changes(update, "BREAKING CHANGE: removed", "", tmp_path, use_ai=True)
    assert none_rep.has_breaking_changes is True
    assert "ai_review_inconclusive" in none_rep.signals

    monkeypatch.setattr(
        dr,
        "_run_ai_breaking_change_review_isolated",
        lambda *a, **kw: (
            {"has_breaking_changes": False, "confidence": "low", "reasons": [], "signals": []},
            "gemini-helium",
        ),
    )
    low_conf_rep = dr.detect_breaking_changes(update, "Major update", "", tmp_path, use_ai=True)
    assert low_conf_rep.has_breaking_changes is True
    assert "ai_review_inconclusive" in low_conf_rep.signals


# ---------------------------------------------------------------------------
# 5. Snapshot parsers & zero-functional-loss invariant
# ---------------------------------------------------------------------------


def test_parse_cargo_test_output_and_pytest_junitxml_and_verbose(tmp_path: Path) -> None:
    dr = _load_resolver_module()

    cargo_stdout = "\n".join(
        [
            "running 3 tests",
            "test delimiter::tests::tab_is_candidate_char ... ok",
            "test dialect::tests::broken_case ... FAILED",
            "test rows::tests::ignored_case ... ignored",
        ]
    )
    c_pass, c_fail, c_skip = dr.parse_cargo_test_output(cargo_stdout)
    assert c_pass == ("delimiter::tests::tab_is_candidate_char",)
    assert c_fail == ("dialect::tests::broken_case",)
    assert c_skip == ("rows::tests::ignored_case",)

    py_stdout = "\n".join(
        [
            "tests/test_a.py::test_ok PASSED [ 25%]",
            "[gw0] [ 50%] PASSED tests/test_a.py::test_xdist_ok",
            "tests/test_a.py::test_bad FAILED [ 75%]",
            "tests/test_b.py::test_skip SKIPPED [100%]",
            "FAILED tests/test_a.py::test_bad - AssertionError",
        ]
    )
    p_pass, p_fail, p_skip = dr.parse_pytest_verbose(py_stdout)
    assert p_pass == ("tests/test_a.py::test_ok", "tests/test_a.py::test_xdist_ok")
    assert p_fail == ("tests/test_a.py::test_bad",)
    assert p_skip == ("tests/test_b.py::test_skip",)

    xml_path = tmp_path / "junit.xml"
    xml_path.write_text(
        '<?xml version="1.0" encoding="utf-8"?>'
        "<testsuites><testsuite name='pytest' tests='3'>"
        "<testcase classname='tests.test_a' name='test_ok' time='0.01'/>"
        "<testcase classname='tests.test_a' name='test_fail' time='0.01'><failure message='boom'/></testcase>"
        "<testcase classname='tests.test_b' name='test_skip' time='0.01'><skipped message='skip'/></testcase>"
        "</testsuite></testsuites>",
        encoding="utf-8",
    )
    x_pass, x_fail, x_skip = dr.parse_pytest_junitxml(xml_path)
    assert x_pass == ("tests.test_a::test_ok",)
    assert x_fail == ("tests.test_a::test_fail",)
    assert x_skip == ("tests.test_b::test_skip",)


def test_verification_snapshot_roundtrip_and_zero_functional_loss() -> None:
    dr = _load_resolver_module()
    before = _make_snapshot(
        dr,
        label="before",
        rust_tests_passed=("t::a", "t::b"),
        py_rust_tests_passed=("tests/a.py::t1", "tests/a.py::t2"),
        py_fallback_tests_passed=("tests/a.py::t1", "tests/a.py::t2"),
    )
    restored = dr.VerificationSnapshot.from_dict(json.loads(json.dumps(before.to_dict())))
    assert restored == before

    after_ok = _make_snapshot(
        dr,
        label="after",
        rust_tests_passed=("t::a", "t::b", "t::c"),
        py_rust_tests_passed=("tests/a.py::t1", "tests/a.py::t2"),
        py_fallback_tests_passed=("tests/a.py::t1", "tests/a.py::t2"),
    )
    assert dr.compare_before_after_snapshots(before, after_ok).has_functional_loss is False

    for bad_snap in (
        _make_snapshot(dr, label="after", cargo_clippy_ok=False),
        _make_snapshot(dr, label="after", cargo_fmt_ok=False),
        _make_snapshot(dr, label="after", ruff_ok=False),
        _make_snapshot(dr, label="after", mypy_ok=False),
        _make_snapshot(dr, label="after", smoke_ok=False),
        _make_snapshot(dr, label="after", rust_tests_passed=("t::a",), rust_tests_failed=("t::b",)),
        _make_snapshot(
            dr,
            label="after",
            rust_tests_passed=("t::a",),
            py_rust_tests_passed=("tests/a.py::t1",),
            py_fallback_tests_passed=("tests/a.py::t1",),
        ),
        _make_snapshot(dr, label="after", py_fallback_tests_passed=()),
    ):
        assert dr.compare_before_after_snapshots(before, bad_snap).has_functional_loss is True

    assert (
        dr.compare_before_after_snapshots(
            before,
            _make_snapshot(
                dr,
                label="after",
                rust_tests_passed=before.rust_tests_passed,
                py_rust_tests_passed=before.py_rust_tests_passed,
                py_fallback_tests_passed=before.py_fallback_tests_passed,
                smoke_ok=False,
            ),
            require_smoke=False,
        ).has_functional_loss
        is False
    )

    assert (
        dr.compare_before_after_snapshots(
            _make_snapshot(dr, label="before", errors=("uv sync failed",)), after_ok
        ).has_functional_loss
        is True
    )
    assert (
        dr.compare_before_after_snapshots(
            _make_snapshot(dr, label="before", py_rust_tests_passed=()), after_ok
        ).has_functional_loss
        is True
    )


# ---------------------------------------------------------------------------
# 6. Parallel resolution orchestration, discovery & CLI
# ---------------------------------------------------------------------------


def test_resolve_dependabot_prs_parallel_concurrency_merge_403_and_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    repo = "pmgraham/datagrunt"
    lock = threading.Lock()
    gh_calls: list[list[str]] = []
    active = 0
    max_active = 0

    pr_metas = {
        10: {
            "number": 10,
            "title": "chore(deps): bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
            "body": "Patch update",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "baseRefOid": "0000000000000000000000000000000000000000",
            "headRefName": "dependabot/cargo/rust/fancy-regex-0.20.2",
            "headRefOid": "1111111111111111111111111111111111111111",
            "mergeStateStatus": "CLEAN",
            "mergeable": "MERGEABLE",
            "files": [{"path": "rust/Cargo.lock"}],
            "labels": [],
            "state": "OPEN",
        },
        11: {
            "number": 11,
            "title": "chore(deps-dev): update ruff requirement from <0.17,>=0.15.17 to >=0.15.17,<0.18",
            "body": "Patch/minor dev bump",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "baseRefOid": "0000000000000000000000000000000000000000",
            "headRefName": "dependabot/pip/ruff-0.17.7",
            "headRefOid": "2222222222222222222222222222222222222222",
            "mergeStateStatus": "CLEAN",
            "mergeable": "MERGEABLE",
            "files": [{"path": "pyproject.toml"}],
            "labels": [],
            "state": "OPEN",
        },
        12: {
            "number": 12,
            "title": "chore(deps): bump duckdb from 1.5.3 to 1.6.0",
            "body": "Minor update",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "baseRefOid": "0000000000000000000000000000000000000000",
            "headRefName": "dependabot/pip/duckdb-1.6.0",
            "headRefOid": "3333333333333333333333333333333333333333",
            "mergeStateStatus": "CLEAN",
            "mergeable": "MERGEABLE",
            "files": [{"path": "pyproject.toml"}],
            "labels": [],
            "state": "OPEN",
        },
    }

    def fake_create_wt(repo_dir: Path, wt_path: Path, ref: str, branch_name: str | None = None) -> None:
        wt_path.mkdir(parents=True, exist_ok=True)

    def fake_remove_wt(repo_dir: Path, wt_path: Path) -> None:
        return None

    def fake_capture_snapshot(wt_path: Path, label: str, *, run_smoke: bool = True):
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
        try:
            time.sleep(0.05)
            if label == "after" and "dg-pr-12-" in wt_path.parent.name:
                return _make_snapshot(dr, label="after", py_fallback_tests_passed=())
            return _make_snapshot(dr, label=label, commit_sha="0000000000000000000000000000000000000000")
        finally:
            with lock:
                active -= 1

    def fake_run_command(cmd, cwd=None, *, timeout=30.0, env=None):
        argv = list(cmd)
        if argv[0] == "git":
            assert "FETCH_HEAD" not in argv, f"Parallel git command must never rely on FETCH_HEAD: {argv}"
            if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"] or argv[1:3] == ["rev-parse", "origin/main"]:
                return 0, "0000000000000000000000000000000000000000", ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].startswith("refs/remotes/origin/dg-pr-"):
                pr_suffix = argv[2].rsplit("-", 1)[-1]
                return 0, pr_metas[int(pr_suffix)]["headRefOid"], ""
            return 0, "", ""
        if argv[0] == "gh":
            with lock:
                gh_calls.append(argv)
            sub = argv[1:3]
            if sub == ["pr", "view"]:
                return 0, json.dumps(pr_metas[int(argv[3])]), ""
            if sub == ["pr", "checks"]:
                return 0, json.dumps([{"name": "CI gate", "state": "SUCCESS", "bucket": "pass"}]), ""
            if sub == ["pr", "review"]:
                if int(argv[3]) == 11:
                    return 1, "", "HTTP 403: Resource not accessible by integration (can_approve_pull_request_reviews)"
                return 0, "approved", ""
            if sub == ["pr", "merge"]:
                return 0, "merged", ""
            if sub in (["pr", "comment"], ["pr", "edit"]):
                return 0, "", ""
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "_create_isolated_worktree", fake_create_wt)
    monkeypatch.setattr(dr, "_remove_worktree", fake_remove_wt)
    monkeypatch.setattr(dr, "capture_snapshot", fake_capture_snapshot)
    monkeypatch.setattr(dr, "run_command", fake_run_command)

    results = dr.resolve_dependabot_prs_parallel(repo, [10, 11, 12], tmp_path, max_workers=3, dry_run=False)
    assert max_active >= 2
    assert [r.number for r in results] == [10, 11, 12]

    r10, r11, r12 = results
    assert r10.action == "merged" and r10.approved is True and r10.merged is True
    assert r11.action == "merged" and r11.approved is False and r11.merged is True
    assert r11.details["approval_note"] is not None
    assert r12.action == "blocked" and r12.merged is False

    assert any(c[:4] == ["gh", "pr", "merge", "10"] and "--squash" in c and "--delete-branch" in c for c in gh_calls)
    assert any(c[:4] == ["gh", "pr", "merge", "11"] and "--squash" in c and "--delete-branch" in c for c in gh_calls)
    assert not any(c[:4] == ["gh", "pr", "merge", "12"] for c in gh_calls)
    assert any(c[:4] == ["gh", "pr", "comment", "12"] for c in gh_calls)


def test_resolve_dependabot_issues_parallel_links_merged_pr_and_blocks_on_loss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    repo = "pmgraham/datagrunt"
    lock = threading.Lock()
    gh_calls: list[list[str]] = []

    issue_metas = {
        21: {
            "number": 21,
            "title": "Bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
            "body": "Tracking issue",
            "author": {"login": "pmgraham"},
            "authorAssociation": "OWNER",
            "labels": [{"name": "dependabot"}],
            "state": "OPEN",
        },
        22: {
            "number": 22,
            "title": "Bump ruff from 0.17.0 to 0.17.7",
            "body": "Please update ruff",
            "author": {"login": "dependabot[bot]"},
            "authorAssociation": "NONE",
            "labels": [],
            "state": "OPEN",
        },
    }
    candidate_prs = [
        {
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "number": 494,
            "title": "chore(deps): bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
            "body": "Resolves #21",
            "author": {"login": "dependabot[bot]"},
            "state": "MERGED",
            "url": "https://github.com/pmgraham/datagrunt/pull/494",
        }
    ]

    def fake_create_wt(repo_dir: Path, wt_path: Path, ref: str, branch_name: str | None = None) -> None:
        wt_path.mkdir(parents=True, exist_ok=True)

    def fake_remove_wt(repo_dir: Path, wt_path: Path) -> None:
        return None

    def fake_apply_update(wt_path: Path, update, *, repo: str, gh_env):
        return True, "Updated pip dependency ruff -> 0.17.7"

    def fake_capture_snapshot(wt_path: Path, label: str, *, run_smoke: bool = True):
        if label == "after":
            return _make_snapshot(dr, label="after", py_rust_tests_passed=())
        return _make_snapshot(dr, label="before")

    def fake_run_command(cmd, cwd=None, *, timeout=30.0, env=None):
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["diff", "--name-only"] or argv[1:3] == ["status", "--porcelain"]:
                return 0, "pyproject.toml\n" if argv[1] == "diff" else "M  pyproject.toml", ""
            if argv[1] == "rev-parse":
                return 0, "a" * 40, ""
            return 0, "", ""
        if argv[0] == "gh":
            with lock:
                gh_calls.append(argv)
            sub = argv[1:3]
            if sub == ["pr", "list"]:
                return 0, json.dumps(candidate_prs), ""
            if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
                if argv[-1].endswith("/comments"):
                    return 0, "[]", ""
                num = int(argv[-1].rsplit("/", 1)[-1])
                return 0, json.dumps(issue_metas[num]), ""
            if sub in (["issue", "close"], ["issue", "comment"], ["issue", "edit"]):
                return 0, "", ""
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "_create_isolated_worktree", fake_create_wt)
    monkeypatch.setattr(dr, "_remove_worktree", fake_remove_wt)
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", fake_apply_update)
    monkeypatch.setattr(dr, "capture_snapshot", fake_capture_snapshot)
    monkeypatch.setattr(dr, "run_command", fake_run_command)

    results = dr.resolve_dependabot_issues_parallel(repo, [21, 22], tmp_path, max_workers=2, dry_run=False)
    r21, r22 = results
    assert r21.action == "linked" and r21.closed is True and r21.details["linked_pr"] == 494
    assert any(c[:4] == ["gh", "issue", "close", "21"] for c in gh_calls)

    assert r22.action == "blocked" and r22.closed is False and r22.merged is False
    assert any(c[:4] == ["gh", "issue", "comment", "22"] for c in gh_calls)
    assert not any(c[:4] == ["gh", "issue", "close", "22"] for c in gh_calls)
    assert not any(c[:3] == ["gh", "pr", "create"] for c in gh_calls)


def test_check_pr_ci_status_and_approve_merge_edge_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    dr = _load_resolver_module()
    gh_calls: list[list[str]] = []

    def fake_checks_exit8(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        return 8, json.dumps([{"name": "ci-gate", "bucket": "pending"}]), ""

    monkeypatch.setattr(dr, "run_command", fake_checks_exit8)
    status8, detail8 = dr._check_pr_ci_status("pmgraham/datagrunt", 10, gh_env={})
    assert status8 == "pending"
    assert "ci-gate" in detail8

    def fake_checks_no_reported(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        return 1, "", "no checks reported on the 'main' branch"

    monkeypatch.setattr(dr, "run_command", fake_checks_no_reported)
    status_none, _ = dr._check_pr_ci_status("pmgraham/datagrunt", 10, gh_env={})
    assert status_none == "pending"

    def fake_checks_fail_json(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        return 1, json.dumps([{"name": "cargo-test", "bucket": "fail"}]), ""

    monkeypatch.setattr(dr, "run_command", fake_checks_fail_json)
    status_fail, detail_fail = dr._check_pr_ci_status("pmgraham/datagrunt", 10, gh_env={})
    assert status_fail == "fail"
    assert "cargo-test" in detail_fail

    monkeypatch.setattr(dr, "_wait_for_pr_checks", lambda *a, **kw: (True, "All passing"))

    # Self-opened automation PR skips `gh pr review --approve` (avoids HTTP 422 self-approval error)
    gh_calls.clear()

    def fake_self_pr(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        gh_calls.append(cmd)
        if cmd[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": "a" * 40, "labels": []}), ""
        if cmd[:3] == ["gh", "pr", "review"]:
            raise AssertionError("Self-PR must not invoke gh pr review --approve")
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_self_pr)
    approved_self, merged_self, note_self, err_self = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        55,
        {"author": {"login": "github-actions[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": "a" * 40},
        "audit",
        gh_env={},
    )
    assert approved_self is False and merged_self is True and err_self is None
    assert note_self is not None and "Self-opened" in note_self
    assert any(c[:3] == ["gh", "pr", "comment"] for c in gh_calls)

    # github-actions ecosystem returns clear maintainer note when workflow token lacks `workflows` scope
    def fake_workflow_refused(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        if cmd[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": "b" * 40, "labels": []}), ""
        if cmd[:3] == ["gh", "pr", "merge"]:
            return 1, "", "refusing to allow a GitHub App to create or update workflow `.github/workflows/ci.yml`"
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_workflow_refused)
    app_wf, merged_wf, _, err_wf = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        56,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": "b" * 40},
        "audit",
        gh_env={},
        ecosystem="github-actions",
    )
    assert app_wf is True and merged_wf is False
    assert err_wf is not None and "workflows" in err_wf

    # BEHIND strict failure posts `@dependabot rebase` rather than calling update-branch
    behind_calls: list[list[str]] = []

    def fake_behind(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        behind_calls.append(cmd)
        if cmd[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": "c" * 40, "labels": []}), ""
        if cmd[:3] == ["gh", "pr", "merge"]:
            return 1, "", "Pull request is out of date with base branch"
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_behind)
    _, merged_behind, _, err_behind = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        57,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "BEHIND", "headRefOid": "c" * 40},
        "audit",
        gh_env={},
    )
    assert merged_behind is False and err_behind is not None and "@dependabot rebase" in err_behind
    assert any(c[:3] == ["gh", "pr", "comment"] and any("@dependabot rebase" in arg for arg in c) for c in behind_calls)


def test_find_matching_dependabot_pr_and_cli_exit_codes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dr = _load_resolver_module()
    upd = dr.DependencyUpdate("ruff", "0.17.0", "0.17.7", "pip", "minor")
    candidates = [
        {
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "number": 100,
            "title": "Bump other from 1 to 2",
            "body": "Closes #20 and #21",
            "author": {"login": "dependabot[bot]"},
            "state": "OPEN",
        },
        {
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "number": 101,
            "title": "Bump ruff from 0.17.0 to 0.17.7",
            "body": "Related to #2",
            "author": {"login": "dependabot[bot]"},
            "state": "CLOSED",
        },
        {
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "number": 102,
            "title": "Bump unrelated-pkg",
            "body": "Fixes #2 cleanly",
            "author": {"login": "dependabot[bot]"},
            "state": "OPEN",
        },
    ]
    matched = dr._find_matching_dependabot_pr(2, upd, candidates)
    assert matched is not None and matched["number"] == 102
    assert (
        dr._find_matching_dependabot_pr(2, dr.DependencyUpdate("none", "", "", "unknown", "unknown"), [candidates[0]])
        is None
    )

    monkeypatch.setattr(
        dr,
        "resolve_dependabot_prs_parallel",
        lambda *a, **kw: [dr.ResolutionResult("pr", 10, "blocked", False, False, False, "loss", {})],
    )
    assert dr.main(["resolve-pr", "--repo", "pmgraham/datagrunt", "--pr", "10", "--repo-dir", str(tmp_path)]) == 0

    monkeypatch.setattr(
        dr,
        "resolve_dependabot_prs_parallel",
        lambda *a, **kw: [dr.ResolutionResult("pr", 10, "error", False, False, False, "boom", {})],
    )
    assert dr.main(["resolve-pr", "--repo", "pmgraham/datagrunt", "--pr", "10", "--repo-dir", str(tmp_path)]) == 1

    monkeypatch.setattr(
        dr,
        "resolve_dependabot_issues_parallel",
        lambda *a, **kw: [dr.ResolutionResult("issue", 20, "blocked", False, False, False, "loss", {})],
    )
    assert dr.main(["resolve-issue", "--repo", "pmgraham/datagrunt", "--issue", "20", "--repo-dir", str(tmp_path)]) == 0

    monkeypatch.setattr(
        dr,
        "resolve_dependabot_issues_parallel",
        lambda *a, **kw: [dr.ResolutionResult("issue", 20, "error", False, False, False, "boom", {})],
    )
    assert dr.main(["resolve-issue", "--repo", "pmgraham/datagrunt", "--issue", "20", "--repo-dir", str(tmp_path)]) == 1


def test_parallel_pr_reverification_on_moved_base_and_cmd_merge_prs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    fetch_count = 0

    def fake_fetch_base(repo_dir, base_ref, *, gh_env, fetch_lock=None):
        nonlocal fetch_count
        fetch_count += 1
        # 1st call builds `before` on sha_a; 2nd call inside merge_lock sees base moved to sha_b;
        # subsequent calls stay on sha_b so re-verification converges and merges.
        return (True, "aaaa" * 10) if fetch_count == 1 else (True, "bbbb" * 10)

    pr_meta = {
        "number": 77,
        "title": "chore(deps): bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
        "body": "Patch bump",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "baseRefOid": "aaaa" * 10,
        "headRefName": "dependabot/cargo/rust/fancy-regex-0.20.2",
        "headRefOid": "cccc" * 10,
        "mergeStateStatus": "CLEAN",
        "mergeable": "MERGEABLE",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "state": "OPEN",
    }

    monkeypatch.setattr(dr, "_gh_json", lambda *a, **kw: pr_meta)
    monkeypatch.setattr(dr, "_fetch_base_ref", fake_fetch_base)
    monkeypatch.setattr(dr, "_fetch_pr_head_ref", lambda *a, **kw: (True, "refs/remotes/origin/dg-pr-77"))
    monkeypatch.setattr(dr, "_cleanup_ref", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda *a, **kw: (True, ""))
    monkeypatch.setattr(dr, "_approve_and_merge_pr", lambda *a, **kw: (True, True, None, None))
    monkeypatch.setattr(
        dr,
        "run_command",
        lambda cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None: (
            (0, "rust/Cargo.lock\x00", "") if "--name-only" in cmd else (0, "+patch\n", "")
        ),
    )
    snap_calls: list[str] = []

    def fake_snap(wt_path, label, *, run_smoke=True):
        snap_calls.append(label)
        sha = ("aaaa" * 10) if len(snap_calls) <= 2 else ("bbbb" * 10)
        return _make_snapshot(dr, label=label, commit_sha=sha)

    monkeypatch.setattr(dr, "capture_snapshot", fake_snap)
    res_list = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [77], tmp_path, max_workers=1)
    assert len(res_list) == 1
    assert res_list[0].action == "merged" and res_list[0].merged is True
    assert fetch_count >= 3

    # Test merge-prs fast-path when base matches snapshot SHA vs fallback when base moved
    snap_root = tmp_path / "snaps"
    for pr_n, sha in ((10, "aaaa" * 10), (11, "dddd" * 10)):
        d = snap_root / f"pr-{pr_n}"
        d.mkdir(parents=True)
        (d / "before.json").write_text(
            json.dumps(_make_snapshot(dr, label="before", commit_sha=sha).to_dict()), encoding="utf-8"
        )
        (d / "after.json").write_text(
            json.dumps(_make_snapshot(dr, label="after", commit_sha=sha, tree_sha="f" * 40).to_dict()),
            encoding="utf-8",
        )
        (d / "meta.json").write_text(
            json.dumps({"base_commit_sha": sha, "pr_head_sha": "cccc" * 10, "after_tree_sha": "f" * 40}),
            encoding="utf-8",
        )

    monkeypatch.setattr(dr, "_gh_json", lambda args, **kw: {**pr_meta, "number": int(args[2])})
    monkeypatch.setattr(dr, "_fetch_base_ref", lambda *a, **kw: (True, "aaaa" * 10))
    fast_evals: list[int] = []
    fallbacks: list[int] = []

    def _fake_eval(eval_args) -> int:
        fast_evals.append(int(eval_args.pr))
        Path(eval_args.out_json).write_text(
            json.dumps(
                {
                    "action": "merged",
                    "approved": True,
                    "merged": True,
                    "closed": True,
                    "summary": "merged",
                    "details": {},
                }
            ),
            encoding="utf-8",
        )
        return 0

    def _fake_parallel(repo, prs, *a, **kw):
        out = []
        for p in prs:
            fallbacks.append(p)
            out.append(dr.ResolutionResult("pr", p, "merged", True, True, True, "reverified", {}))
        return out

    monkeypatch.setattr(dr, "_cmd_evaluate_pr", _fake_eval)
    monkeypatch.setattr(dr, "resolve_dependabot_prs_parallel", _fake_parallel)
    rc_merge_cmd = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--repo-dir",
            str(tmp_path),
            "--prs-json",
            "[10, 11]",
            "--snapshot-dir",
            str(snap_root),
        ]
    )
    assert rc_merge_cmd == 0
    assert fast_evals == [10]
    assert fallbacks == [11]
    capsys.readouterr()


def test_list_worktree_changed_files_and_evil_ubuntu_mirror_rejection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()

    def fake_wt_git(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        if cmd == ["git", "diff", "--name-only", "HEAD"]:
            return 0, "pyproject.toml\n", ""
        if cmd == ["git", "ls-files", "--others", "--exclude-standard"]:
            return 0, "rust/Cargo.lock\n", ""
        raise AssertionError(f"Unexpected git command: {cmd}")

    monkeypatch.setattr(dr, "run_command", fake_wt_git)
    changed = dr._list_worktree_changed_files(tmp_path)
    assert changed == ["pyproject.toml", "rust/Cargo.lock"]

    # Ensure lookalike domain https://evilubuntu.com/ is rejected by install_tesseract.sh regex
    script_path = SCRIPTS_DIR / "ci" / "install_tesseract.sh"
    fake_apt = tmp_path / "etc-apt"
    (fake_apt / "sources.list.d").mkdir(parents=True)
    (fake_apt / "sources.list").write_text(
        "deb https://evilubuntu.com/ubuntu noble main\ndeb https://archive.ubuntu.com/ubuntu/ noble main\n",
        encoding="utf-8",
    )
    probe = subprocess.run(
        [
            "bash",
            "-c",
            f'set -euo pipefail; APT_ETC_DIR="{fake_apt}" USE_SUDO=0; source "{script_path}"; '
            'prepare_isolated_sources; cat "${WORK}/sources.list"',
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert [line.strip() for line in probe.stdout.splitlines() if line.strip()] == [
        "deb https://archive.ubuntu.com/ubuntu/ noble main"
    ]
    assert dr._extract_url_hosts("See https://crates.io/crates/fancy-regex and https://evil.example/crates.io") == {
        "crates.io",
        "evil.example",
    }
    assert (
        dr.parse_dependency_update("Bump weird-pkg from 1.0.0 to 2.0.0", "https://evil.example/crates.io", ()).ecosystem
        == "unknown"
    )
    assert (
        dr.parse_dependency_update(
            "Bump weird-pkg from 1.0.0 to 2.0.0", "https://crates.io/crates/weird-pkg", ()
        ).ecosystem
        == "cargo"
    )


def test_discover_open_dependabot_and_cli_evaluate_pr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    prs = [
        {
            "number": 30,
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
        },
        {
            "number": 15,
            "author": {"login": "dependabot[bot]"},
            "isDraft": True,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
        },
    ]
    issues = [
        {"number": 44, "user": {"login": "dependabot[bot]"}, "author_association": "NONE", "labels": []},
        {
            "number": 8,
            "user": {"login": "pmgraham"},
            "author_association": "OWNER",
            "labels": [{"name": "dependabot"}],
        },
        {
            "number": 30,
            "user": {"login": "dependabot[bot]"},
            "pull_request": {"url": "https://api.github.com/repos/pmgraham/datagrunt/pulls/30"},
        },
    ]

    def fake_discover(cmd, cwd=None, *, timeout=30.0, env=None):
        if cmd[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps(prs), ""
        if cmd[:2] == ["gh", "api"] and "/issues?" in cmd[-1]:
            return 0, json.dumps([issues]), ""
        raise AssertionError(f"Unexpected command: {cmd}")

    monkeypatch.setattr(dr, "run_command", fake_discover)
    assert dr.main(["discover", "--repo", "pmgraham/datagrunt"]) == 0
    assert json.loads(capsys.readouterr().out) == {"prs": [30], "issues": [8, 44]}

    before_path = tmp_path / "before.json"
    after_ok_path = tmp_path / "after_ok.json"
    after_loss_path = tmp_path / "after_loss.json"
    out_ok_path = tmp_path / "result_ok.json"
    out_block_path = tmp_path / "result_block.json"

    before_path.write_text(json.dumps(_make_snapshot(dr, label="before").to_dict()), encoding="utf-8")
    after_ok_path.write_text(json.dumps(_make_snapshot(dr, label="after").to_dict()), encoding="utf-8")
    after_loss_path.write_text(
        json.dumps(_make_snapshot(dr, label="after", rust_tests_passed=()).to_dict()), encoding="utf-8"
    )

    pr_meta = {
        "number": 5,
        "title": "chore(deps): bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
        "body": "Minor patch bump.",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefName": "dependabot/cargo/rust/fancy-regex-0.20.2",
        "headRefOid": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "mergeStateStatus": "CLEAN",
        "mergeable": "MERGEABLE",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "state": "OPEN",
    }

    def fake_eval(cmd, cwd=None, *, timeout=30.0, env=None):
        if cmd[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(pr_meta), ""
        if cmd[:3] == ["gh", "pr", "diff"]:
            return 0, "+version = 0.20.2\n", ""
        raise AssertionError(f"Unexpected command: {cmd}")

    monkeypatch.setattr(dr, "run_command", fake_eval)

    rc_ok = dr.main(
        [
            "evaluate-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "5",
            "--before-snapshot",
            str(before_path),
            "--after-snapshot",
            str(after_ok_path),
            "--dry-run",
            "--out-json",
            str(out_ok_path),
        ]
    )
    assert rc_ok == 0
    assert json.loads(out_ok_path.read_text(encoding="utf-8"))["action"] == "dry-run-ready"
    capsys.readouterr()

    rc_block = dr.main(
        [
            "evaluate-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "5",
            "--before-snapshot",
            str(before_path),
            "--after-snapshot",
            str(after_loss_path),
            "--dry-run",
            "--out-json",
            str(out_block_path),
        ]
    )
    assert rc_block == 1
    assert json.loads(out_block_path.read_text(encoding="utf-8"))["action"] == "blocked"


def test_dependabot_workflow_and_skill_security_invariants() -> None:
    assert WORKFLOW_PATH.is_file(), f"Missing workflow: {WORKFLOW_PATH}"
    assert SKILL_PATH.is_file(), f"Missing skill: {SKILL_PATH}"

    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    assert isinstance(wf, dict)
    assert wf.get("permissions") == {"contents": "read"}

    triggers = wf.get("on") if "on" in wf else wf.get(True)
    assert isinstance(triggers, dict)
    assert "pull_request_target" not in triggers, "Never use pull_request_target in Dependabot auto-resolver"
    assert set(triggers) >= {"workflow_run", "issues", "schedule", "workflow_dispatch"}

    jobs = wf["jobs"]
    assert set(jobs) == {
        "resolve-issue",
        "discover",
        "baseline",
        "sweep-prs",
        "merge-prs",
        "sweep-issues",
    }
    assert jobs["baseline"]["permissions"] == {"contents": "read"}
    assert jobs["baseline"]["needs"] == ["discover"]
    baseline_if = str(jobs["baseline"].get("if", ""))
    assert "has_prs == 'true'" in baseline_if and "has_issues == 'true'" in baseline_if
    assert jobs["sweep-prs"]["permissions"] == {"contents": "read", "pull-requests": "read"}
    assert jobs["sweep-prs"]["needs"] == ["discover"]
    assert jobs["merge-prs"]["permissions"] == {
        "contents": "write",
        "pull-requests": "write",
        "issues": "write",
        "actions": "read",
    }
    assert jobs["merge-prs"]["needs"] == ["discover", "baseline", "sweep-prs"]
    assert "actions" in jobs["resolve-issue"]["permissions"]
    assert "actions" in jobs["sweep-issues"]["permissions"]
    assert "github.event.label.name == 'dependabot'" in jobs["resolve-issue"]["if"]
    assert "!cancelled()" in jobs["merge-prs"]["if"]
    assert "!cancelled()" in jobs["sweep-issues"]["if"]
    raw_wf_text = WORKFLOW_PATH.read_text(encoding="utf-8")
    assert "pyyaml==6.0.4" in raw_wf_text
    assert "|| true" not in raw_wf_text
    assert "git config --global" not in raw_wf_text
    assert jobs["sweep-prs"]["strategy"]["max-parallel"] == 8
    assert jobs["sweep-issues"]["strategy"]["max-parallel"] == 8

    conc_group = str(wf.get("concurrency", {}).get("group", ""))
    assert "workflow_run.event == 'pull_request'" in conc_group
    assert "startsWith(github.event.workflow_run.head_branch, 'dependabot/')" in conc_group
    assert "contains(github.event.issue.labels.*.name, 'dependabot')" in conc_group
    assert "--fail-on-blocked" in str(jobs["resolve-issue"]["steps"][-1].get("run", ""))
    assert "--fail-on-blocked" in str(jobs["merge-prs"]["steps"][-1].get("run", ""))
    sweep_issue_run = str(jobs["sweep-issues"]["steps"][-1].get("run", ""))
    assert "--fail-on-blocked" in sweep_issue_run
    assert "--baseline-snapshot" in sweep_issue_run

    for job_id, job in jobs.items():
        assert isinstance(job.get("timeout-minutes"), int) and 1 <= job["timeout-minutes"] <= 60
        assert "secrets." not in str(job.get("if", "")), f"Job {job_id} if condition must not reference secrets"
        for step in job.get("steps") or []:
            assert "secrets." not in str(step.get("if", "")), (
                f"Step in {job_id} if condition must not reference secrets"
            )
            if "actions/checkout@" in str(step.get("uses", "")):
                assert step.get("with", {}).get("persist-credentials") is False
                if job_id in {"resolve-issue", "baseline", "sweep-prs", "merge-prs", "sweep-issues"}:
                    assert step.get("with", {}).get("fetch-depth") == 0
            if "astral-sh/setup-uv@" in str(step.get("uses", "")):
                assert step.get("with", {}).get("enable-cache") is False
            if "actions/cache@" in str(step.get("uses", "")):
                raise AssertionError(f"Privileged resolver job {job_id} must not use untrusted actions/cache")
            if "run" in step:
                cmd = str(step["run"])
                assert "${{" not in cmd, f"Inline GitHub expression in {job_id} run block"
                assert "set -euo pipefail" in cmd, f"Missing set -euo pipefail in {job_id}"


def test_annotated_action_tag_dereference_and_empty_pr_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    dr = _load_resolver_module()
    tag_sha = "1111111111111111111111111111111111111111"
    commit_sha = "2222222222222222222222222222222222222222"

    def fake_run(cmd, cwd=None, *, timeout=30.0, env=None):
        if cmd[:3] == ["gh", "api", "repos/actions/checkout/git/ref/tags/v4"]:
            return 0, json.dumps({"object": {"type": "tag", "sha": tag_sha}}), ""
        if cmd[:3] == ["gh", "api", f"repos/actions/checkout/git/tags/{tag_sha}"]:
            return 0, json.dumps({"object": {"type": "commit", "sha": commit_sha}}), ""
        if cmd[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        raise AssertionError(f"Unexpected command: {cmd}")

    monkeypatch.setattr(dr, "run_command", fake_run)
    resolved = dr._resolve_github_action_commit_sha("actions/checkout", "v4", gh_env={})
    assert resolved == commit_sha

    status, detail = dr._check_pr_ci_status("pmgraham/datagrunt", 10, gh_env={})
    assert status == "pending"
    assert "No CI checks" in detail


def test_stale_base_branch_deferral_and_trial_merge_conflict_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    repo = "pmgraham/datagrunt"
    gh_calls: list[list[str]] = []

    pr_meta = {
        "number": 77,
        "title": "chore(deps): bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
        "body": "Patch update",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "baseRefOid": "0000000000000000000000000000000000000000",
        "headRefName": "dependabot/cargo/rust/fancy-regex-0.20.2",
        "headRefOid": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "mergeStateStatus": "CLEAN",
        "mergeable": "MERGEABLE",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "state": "OPEN",
    }

    base_fetches = 0

    def fake_create_wt(repo_dir: Path, wt_path: Path, ref: str, branch_name: str | None = None) -> None:
        wt_path.mkdir(parents=True, exist_ok=True)

    def fake_remove_wt(repo_dir: Path, wt_path: Path) -> None:
        return None

    def fake_capture_snapshot(wt_path: Path, label: str, *, run_smoke: bool = True):
        return _make_snapshot(dr, label=label, commit_sha="0000000000000000000000000000000000000000")

    def fake_run_command(cmd, cwd=None, *, timeout=30.0, env=None):
        nonlocal base_fetches
        argv = list(cmd)
        if argv[0] == "git":
            if argv[:3] == ["git", "fetch", "origin"] and ":refs/remotes/origin/main" in argv[3]:
                base_fetches += 1
                return 0, "", ""
            if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"]:
                # Base branch advances before merge_lock check
                sha = "0" * 40 if base_fetches <= 1 else "9" * 40
                return 0, sha, ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].startswith("refs/remotes/origin/dg-pr-"):
                return 0, "a" * 40, ""
            return 0, "", ""
        if argv[0] == "gh":
            gh_calls.append(argv)
            if argv[1:3] == ["pr", "view"]:
                return 0, json.dumps(pr_meta), ""
            if argv[1:3] in (["pr", "comment"], ["pr", "edit"]):
                return 0, "", ""
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "_create_isolated_worktree", fake_create_wt)
    monkeypatch.setattr(dr, "_remove_worktree", fake_remove_wt)
    monkeypatch.setattr(dr, "capture_snapshot", fake_capture_snapshot)
    monkeypatch.setattr(dr, "run_command", fake_run_command)

    stale_res = dr.resolve_dependabot_prs_parallel(repo, [77], tmp_path, max_workers=1, dry_run=False)[0]
    assert stale_res.action == "blocked"
    assert stale_res.merged is False
    assert "advancing" in stale_res.summary.lower()
    assert base_fetches >= 3
    assert not any(c[:3] == ["gh", "pr", "merge"] for c in gh_calls)

    # Also verify trial-merge conflict blocks PR cleanly without snapshot or merge
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda wt, sha: (False, "Trial merge conflict"))
    conflict_res = dr.resolve_dependabot_prs_parallel(repo, [77], tmp_path, max_workers=1, dry_run=False)[0]
    assert conflict_res.action == "blocked"
    assert conflict_res.merged is False
    assert "conflict" in conflict_res.summary.lower()


def test_install_tesseract_script_isolates_apt_sources(tmp_path: Path) -> None:
    script_path = SCRIPTS_DIR / "ci" / "install_tesseract.sh"
    assert script_path.is_file()

    apt_etc = tmp_path / "etc_apt"
    (apt_etc / "sources.list.d").mkdir(parents=True)
    (apt_etc / "sources.list").write_text(
        "deb http://archive.ubuntu.com/ubuntu noble main\n"
        "deb https://packages.microsoft.com/ubuntu/24.04/prod noble main\n",
        encoding="utf-8",
    )
    (apt_etc / "sources.list.d" / "ubuntu.sources").write_text(
        "URIs: http://archive.ubuntu.com/ubuntu/\n", encoding="utf-8"
    )
    (apt_etc / "sources.list.d" / "microsoft-prod.list").write_text(
        "deb https://packages.microsoft.com/ubuntu/24.04/prod noble main\n",
        encoding="utf-8",
    )

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    marker = tmp_path / "installed.flag"
    apt_log = tmp_path / "apt_sources_seen.txt"
    fake_tess = fake_bin / "fake-tesseract"

    fake_apt = fake_bin / "fake-apt-get"
    fake_apt.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        'for arg in "$@"; do\n'
        '  if [[ "$arg" == Dir::Etc::sourcelist=* ]]; then\n'
        '    cat "${arg#Dir::Etc::sourcelist=}" >> "$APT_LOG"\n'
        "  fi\n"
        '  if [[ "$arg" == Dir::Etc::sourceparts=* ]]; then\n'
        '    ls -1 "${arg#Dir::Etc::sourceparts=}" >> "$APT_LOG"\n'
        "  fi\n"
        '  if [[ "$arg" == "install" ]]; then\n'
        '    touch "$MARKER_FILE"\n'
        '    printf \'#!/usr/bin/env bash\\necho "tesseract 5.3.4"\\n\' > "$TESS_OUT"\n'
        '    chmod +x "$TESS_OUT"\n'
        "  fi\n"
        "done\n",
        encoding="utf-8",
    )
    fake_apt.chmod(0o755)

    env = {
        "PATH": f"{fake_bin}:/usr/bin:/bin",
        "APT_ETC_DIR": str(apt_etc),
        "APT_GET_BIN": str(fake_apt),
        "TESSERACT_BIN": str(fake_tess),
        "TESS_OUT": str(fake_tess),
        "USE_SUDO": "0",
        "MARKER_FILE": str(marker),
        "APT_LOG": str(apt_log),
        "RUNNER_TEMP": str(tmp_path),
    }
    res = subprocess.run(["bash", str(script_path)], env=env, capture_output=True, text=True, check=False, timeout=30)
    assert res.returncode == 0, res.stderr
    assert marker.is_file()
    seen = apt_log.read_text(encoding="utf-8")
    assert "packages.microsoft.com" not in seen
    assert "microsoft-prod.list" not in seen
    assert "ubuntu.sources" in seen


def test_snapshot_tree_sha_after_only_and_merge_prs_staleness_and_blocked_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    snap = _make_snapshot(dr, label="before", commit_sha="1" * 40)
    assert hasattr(snap, "tree_sha") and snap.tree_sha == ""
    snap_with_tree = dr.VerificationSnapshot(**{**snap.to_dict(), "tree_sha": "t" * 40})  # type: ignore[arg-type]
    restored = dr.VerificationSnapshot.from_dict(json.loads(json.dumps(snap_with_tree.to_dict())))
    assert restored.tree_sha == "t" * 40

    monkeypatch.setenv("DEPENDABOT_APP_PRIVATE_KEY", "app_pem_secret")
    monkeypatch.setenv("APP_TOKEN", "app_tok_secret")
    scrubbed = dr.build_scrubbed_ai_env(os.environ)
    assert "DEPENDABOT_APP_PRIVATE_KEY" not in scrubbed
    assert "APP_TOKEN" not in scrubbed

    base_sha = "aaaa" * 10
    pr10_head = "1111" * 10
    pr11_head = "2222" * 10
    pr12_head = "3333" * 10
    pr_metas = {
        10: {
            "number": 10,
            "title": "chore(deps): bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
            "body": "Patch",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "baseRefOid": base_sha,
            "headRefName": "dependabot/cargo/rust/fancy-regex-0.20.2",
            "headRefOid": pr10_head,
            "mergeStateStatus": "CLEAN",
            "mergeable": "MERGEABLE",
            "files": [{"path": "rust/Cargo.lock"}],
            "labels": [],
            "comments": [],
            "state": "OPEN",
        },
        11: {
            "number": 11,
            "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
            "body": "Patch",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "baseRefOid": base_sha,
            "headRefName": "dependabot/cargo/rust/libc-0.2.191",
            "headRefOid": pr11_head,
            "mergeStateStatus": "CLEAN",
            "mergeable": "MERGEABLE",
            "files": [{"path": "rust/Cargo.lock"}],
            "labels": [],
            "comments": [],
            "state": "OPEN",
        },
        12: {
            "number": 12,
            "title": "chore(deps): bump duckdb from 1.5.3 to 2.0.0",
            "body": "BREAKING CHANGE: drops Python 3.11",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "baseRefOid": base_sha,
            "headRefName": "dependabot/pip/duckdb-2.0.0",
            "headRefOid": pr12_head,
            "mergeStateStatus": "CLEAN",
            "mergeable": "MERGEABLE",
            "files": [{"path": "pyproject.toml"}],
            "labels": [],
            "comments": [],
            "state": "OPEN",
        },
    }

    snap_labels_called: list[str] = []
    detect_dirs: list[Path] = []
    detect_markers: list[bool] = []
    gh_calls: list[list[str]] = []

    def fake_create_wt(repo_dir: Path, wt_path: Path, ref: str, branch_name: str | None = None) -> None:
        wt_path.mkdir(parents=True, exist_ok=True)
        (wt_path / "after_marker.txt").write_text("from-worktree", encoding="utf-8")

    def fake_snap(wt_path: Path, label: str, *, run_smoke: bool = True):
        snap_labels_called.append(label)
        return _make_snapshot(dr, label=label, commit_sha=base_sha, tree_sha="f" * 40)

    orig_detect = dr.detect_breaking_changes

    def spy_detect(update, pr_body, diff_text, repo_dir, *, use_ai=False):
        detect_dirs.append(Path(repo_dir))
        detect_markers.append((Path(repo_dir) / "after_marker.txt").is_file())
        return orig_detect(update, pr_body, diff_text, repo_dir, use_ai=False)

    def fake_run(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"] or argv[1:3] == ["rev-parse", "origin/main"]:
                return 0, base_sha, ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].startswith("refs/remotes/origin/dg-pr-"):
                num = int(argv[2].rsplit("-", 1)[-1])
                return 0, str(pr_metas[num]["headRefOid"]), ""
            if argv[1:3] == ["diff", "HEAD"]:
                return 0, "+version = 0.20.2\n", ""
            if argv[1:2] == ["write-tree"]:
                return 0, "c" * 40, ""
            return 0, "", ""
        if argv[0] == "gh":
            gh_calls.append(argv)
            sub = argv[1:3]
            if sub == ["pr", "view"]:
                return 0, json.dumps(pr_metas[int(argv[3])]), ""
            if sub == ["pr", "checks"]:
                return 0, json.dumps([{"name": "CI gate", "state": "SUCCESS", "bucket": "pass"}]), ""
            if sub == ["pr", "review"]:
                return 1, "", "HTTP 403: can_approve_pull_request_reviews"
            if sub in (["pr", "merge"], ["pr", "comment"], ["pr", "edit"]):
                return 0, "", ""
            if sub == ["pr", "diff"]:
                return 0, "+version = 0.20.2\n", ""
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "_create_isolated_worktree", fake_create_wt)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda wt, sha: (True, ""))
    monkeypatch.setattr(dr, "capture_snapshot", fake_snap)
    monkeypatch.setattr(dr, "detect_breaking_changes", spy_detect)
    monkeypatch.setattr(dr, "run_command", fake_run)

    snap_dir = tmp_path / "snaps"
    rc_after = dr.main(
        [
            "resolve-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "10",
            "--repo-dir",
            str(tmp_path),
            "--after-only",
            "--base-sha",
            base_sha,
            "--dry-run",
            "--snapshot-dir",
            str(snap_dir),
            "--out-json",
            str(snap_dir / "result-10.json"),
        ]
    )
    assert rc_after == 0
    capsys.readouterr()
    assert snap_labels_called == ["after"]
    assert detect_dirs and detect_markers == [True]
    meta10 = json.loads((snap_dir / "pr-10" / "meta.json").read_text(encoding="utf-8"))
    assert meta10["base_commit_sha"] == base_sha
    assert meta10["pr_head_sha"] == pr10_head

    # Pre-populate baseline snapshot, a stale PR #11 (head changed), and a blocked PR #12 from sweep-prs
    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text(
        json.dumps(_make_snapshot(dr, label="before", commit_sha=base_sha).to_dict()), encoding="utf-8"
    )

    (snap_dir / "pr-11").mkdir(parents=True)
    (snap_dir / "pr-11" / "after.json").write_text(
        json.dumps(_make_snapshot(dr, label="after", commit_sha=base_sha).to_dict()), encoding="utf-8"
    )
    (snap_dir / "pr-11" / "meta.json").write_text(
        json.dumps({"base_commit_sha": base_sha, "pr_head_sha": "stale" * 8}), encoding="utf-8"
    )
    (snap_dir / "result-12.json").write_text(
        json.dumps(
            {
                "kind": "pr",
                "number": 12,
                "action": "blocked",
                "approved": False,
                "merged": False,
                "closed": False,
                "summary": "Release notes match breaking-change marker",
                "details": {
                    "base_commit_sha": base_sha,
                    "pr_head_sha": pr12_head,
                    "audit_comment": "### Dependabot Auto-Resolver Audit (PR #12): BLOCKED\n\n- Breaking",
                },
            }
        ),
        encoding="utf-8",
    )

    snap_labels_called.clear()
    gh_calls.clear()
    (tmp_path / ".git").mkdir(exist_ok=True)
    rc_merge = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--repo-dir",
            str(tmp_path),
            "--prs-json",
            "[10, 11, 12]",
            "--baseline-snapshot",
            str(baseline_path),
            "--snapshot-dir",
            str(snap_dir),
        ]
    )
    assert rc_merge == 0
    merge_results = json.loads(capsys.readouterr().out)
    r10, r11, r12 = merge_results
    # PR #10 used fast-path and preserves exact approved=False when review returns 403
    assert r10["merged"] is True and r10["approved"] is False
    # PR #11 detected headRefOid mismatch and re-verified instead of merging stale snapshot
    assert r11["merged"] is True
    assert snap_labels_called.count("after") == 1  # PR #11 re-verified; PR #10 & #12 did NOT re-run snapshots
    # PR #12 reused blocked result from sweep-prs without calling capture_snapshot
    assert r12["action"] == "blocked" and r12["merged"] is False
    assert any(c[:4] == ["gh", "pr", "comment", "12"] for c in gh_calls)


def test_shared_before_cache_and_trial_merge_diff_and_ci_skipping_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    base_sha = "abcd" * 10
    snap_counts = {"before": 0, "after": 0}
    diff_cmds: list[list[str]] = []
    lock = threading.Lock()

    def fake_create_wt(repo_dir: Path, wt_path: Path, ref: str, branch_name: str | None = None) -> None:
        wt_path.mkdir(parents=True, exist_ok=True)

    def fake_snap(wt_path: Path, label: str, *, run_smoke: bool = True):
        with lock:
            snap_counts[label] += 1
        time.sleep(0.03)
        return _make_snapshot(dr, label=label, commit_sha=base_sha)

    def fake_run(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"] or argv[1:3] == ["rev-parse", "origin/main"]:
                return 0, base_sha, ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].startswith("refs/remotes/origin/dg-pr-"):
                return 0, "f" * 40, ""
            if argv[1] == "diff":
                if "--name-only" in argv:
                    return 0, "rust/Cargo.lock\x00", ""
                diff_cmds.append(argv)
                return 0, "+version = 1.0.1\n", ""
            return 0, "", ""
        if argv[0] == "gh":
            if argv[1:3] == ["pr", "view"]:
                pr_n = int(argv[3])
                return (
                    0,
                    json.dumps(
                        {
                            "number": pr_n,
                            "title": f"chore(deps): bump pkg{pr_n} from 1.0.0 to 1.0.1 in /rust",
                            "body": "Patch",
                            "author": {"login": "dependabot[bot]"},
                            "isDraft": False,
                            "isCrossRepository": False,
                            "headRepositoryOwner": {"login": "pmgraham"},
                            "baseRefName": "main",
                            "headRefName": f"dependabot/cargo/rust/pkg{pr_n}-1.0.1",
                            "headRefOid": "f" * 40,
                            "mergeStateStatus": "CLEAN",
                            "files": [{"path": "rust/Cargo.lock"}],
                            "labels": [],
                            "comments": [],
                            "state": "OPEN",
                        }
                    ),
                    "",
                )
            if argv[1:3] == ["pr", "checks"]:
                return 0, json.dumps([{"name": "CI gate", "state": "SUCCESS", "bucket": "pass"}]), ""
            return 0, "", ""
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "_create_isolated_worktree", fake_create_wt)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda wt, sha: (True, ""))
    monkeypatch.setattr(dr, "capture_snapshot", fake_snap)
    monkeypatch.setattr(dr, "run_command", fake_run)

    res = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [20, 21, 22], tmp_path, max_workers=3, dry_run=True)
    assert all(r.action == "dry-run-ready" for r in res)
    assert snap_counts["before"] == 1
    assert snap_counts["after"] == 3
    assert diff_cmds and all(cmd[:3] == ["git", "diff", "HEAD"] for cmd in diff_cmds)

    # Skipping-only CodeQL NEUTRAL check must return pending, not pass
    monkeypatch.setattr(
        dr,
        "run_command",
        lambda *a, **kw: (0, json.dumps([{"name": "CodeQL", "state": "NEUTRAL", "bucket": "skipping"}]), ""),
    )
    status_skip, _ = dr._check_pr_ci_status("pmgraham/datagrunt", 20, gh_env={})
    assert status_skip == "pending"


def test_conflict_auto_rebase_skip_blocked_discover_and_issue_ci_automerge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    head_sha = "e" * 40
    base_sha = "b" * 40
    gh_calls: list[list[str]] = []

    pr_meta = {
        "number": 88,
        "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
        "body": "Patch",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefName": "dependabot/cargo/rust/libc-0.2.191",
        "headRefOid": head_sha,
        "mergeStateStatus": "DIRTY",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }

    def fake_conflict_run(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"] or argv[1:3] == ["rev-parse", "origin/main"]:
                return 0, base_sha, ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].startswith("refs/remotes/origin/dg-pr-"):
                return 0, head_sha, ""
            return 0, "", ""
        if argv[0] == "gh":
            gh_calls.append(argv)
            if argv[1:3] == ["pr", "view"]:
                return 0, json.dumps(pr_meta), ""
            return 0, "", ""
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda wt, sha: (False, "Trial merge conflict"))
    monkeypatch.setattr(dr, "run_command", fake_conflict_run)

    # First conflict triggers @dependabot rebase WITHOUT adding needs-human-review label
    r_rebase = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [88], tmp_path, max_workers=1, dry_run=False)[0]
    assert r_rebase.action == "blocked"
    assert "rebase" in r_rebase.summary.lower()
    assert any(c[:3] == ["gh", "pr", "comment"] and "@dependabot rebase" in c[c.index("--body") + 1] for c in gh_calls)
    assert not any(c[:3] == ["gh", "pr", "edit"] for c in gh_calls)

    # Second conflict on the SAME head_sha (marker already present) escalates to needs-human-review
    pr_meta["comments"] = [
        {
            "author": {"login": "github-actions[bot]"},
            "body": f"@dependabot rebase\n<!-- dependabot-resolver:rebase:head={head_sha} -->",
        }
    ]
    gh_calls.clear()
    r_escalate = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [88], tmp_path, max_workers=1, dry_run=False)[
        0
    ]
    assert r_escalate.action == "blocked"
    assert any(c[:3] == ["gh", "pr", "edit"] and "needs-human-review" in c for c in gh_calls)

    # --skip-blocked ignores PR already labeled needs-human-review or carrying current blocked marker
    prs = [
        {
            "number": 30,
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "headRefOid": head_sha,
            "labels": [{"name": "needs-human-review"}],
            "comments": [],
        },
        {
            "number": 31,
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "headRefOid": head_sha,
            "labels": [],
            "comments": [
                {
                    "author": {"login": "github-actions[bot]"},
                    "body": f"<!-- dependabot-resolver:blocked:head={head_sha}:base={base_sha} -->",
                }
            ],
        },
        {
            "number": 32,
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "headRefOid": head_sha,
            "labels": [],
            "comments": [],
        },
    ]
    monkeypatch.setattr(
        dr,
        "run_command",
        lambda cmd, **kw: (
            (0, json.dumps(prs), "")
            if cmd[:3] == ["gh", "pr", "list"]
            else (0, json.dumps([[]]), "")
            if cmd[:2] == ["gh", "api"]
            else (0, "", "")
        ),
    )
    assert dr.main(["discover", "--repo", "pmgraham/datagrunt", "--skip-blocked", "--base-sha", base_sha]) == 0
    assert json.loads(capsys.readouterr().out) == {"prs": [32], "issues": []}

    # Exact token boundary in _find_matching_dependabot_pr (regex must NOT match fancy-regex)
    upd_regex = dr.DependencyUpdate("regex", "1.13.1", "1.13.2", "cargo", "patch")
    fancy_pr = {
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 10,
        "title": "chore(deps): bump fancy-regex from 0.20.0 to 0.20.2 in /rust",
        "body": "",
        "author": {"login": "dependabot[bot]"},
        "state": "OPEN",
    }
    assert dr._find_matching_dependabot_pr(99, upd_regex, [fancy_pr]) is None

    # Issue PR creation dispatches ci.yml and arms gh pr merge --auto when checks are pending
    issue_gh_calls: list[list[str]] = []

    def fake_issue_run(cmd, cwd=None, *, timeout=30.0, env=None, stdin_text=None):
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["diff", "--name-only"]:
                return 0, "pyproject.toml\n", ""
            if argv[1:3] == ["ls-files", "--others"]:
                return 0, "", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            if argv[1] == "rev-parse":
                return 0, base_sha, ""
            return 0, "", ""
        if argv[0] == "gh":
            issue_gh_calls.append(argv)
            if argv[1:3] == ["pr", "list"]:
                return 0, "[]", ""
            if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
                return (
                    0,
                    json.dumps(
                        {
                            "number": 90,
                            "title": "Bump duckdb from 1.5.3 to 1.6.0",
                            "body": "Update duckdb",
                            "author": {"login": "dependabot[bot]"},
                            "authorAssociation": "NONE",
                            "labels": [],
                            "state": "OPEN",
                        }
                    ),
                    "",
                )
            if argv[1:3] == ["pr", "create"]:
                return 0, "https://github.com/pmgraham/datagrunt/pull/600", ""
            if argv[1:3] == ["pr", "view"]:
                return (
                    0,
                    json.dumps(
                        {
                            "state": "OPEN",
                            "author": {"login": "github-actions[bot]"},
                            "mergeStateStatus": "BLOCKED",
                            "headRefOid": base_sha,
                        }
                    ),
                    "",
                )
            if argv[1:3] == ["pr", "checks"]:
                return 0, "[]", ""
            if argv[1:3] == ["workflow", "run"]:
                return 0, "", ""
            if argv[1:3] == ["pr", "merge"]:
                if "--auto" in argv:
                    return 0, "auto-merge enabled", ""
                return 1, "", "Required status checks have not passed"
            return 0, "", ""
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Updated duckdb"))
    monkeypatch.setattr(dr, "capture_snapshot", lambda wt, label, **kw: _make_snapshot(dr, label=label))
    monkeypatch.setattr(dr, "run_command", fake_issue_run)

    issue_res = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [90], tmp_path, max_workers=1)[0]
    assert issue_res.action == "verified"
    assert issue_res.details.get("auto_merge") is True
    assert any(c[:3] == ["gh", "workflow", "run"] for c in issue_gh_calls)
    assert any(c[:3] == ["gh", "pr", "merge"] and "--auto" in c for c in issue_gh_calls)


def test_wait_for_bump_settle_dedup_comments_zero_diff_issue_and_automerge(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dr = _load_resolver_module()

    # 1. _wait_for_bump_version_settle polls until active bump-version.yml run completes
    poll_count = {"n": 0}
    sleeps: list[float] = []

    def fake_bump_run(argv: list[str], **_kw: object) -> tuple[int, str, str]:
        if argv[:3] == ["gh", "run", "list"]:
            poll_count["n"] += 1
            if poll_count["n"] == 1:
                return (
                    0,
                    json.dumps([{"databaseId": 1, "status": "in_progress", "headBranch": "main"}]),
                    "",
                )
            return (
                0,
                json.dumps([{"databaseId": 1, "status": "completed", "headBranch": "main"}]),
                "",
            )
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "run_command", fake_bump_run)
    monkeypatch.setattr(dr.time, "sleep", lambda secs: sleeps.append(secs))
    dr._wait_for_bump_version_settle("pmgraham/datagrunt", gh_env={}, max_wait_seconds=5.0)
    assert poll_count["n"] >= 2
    assert len(sleeps) >= 1

    # 2. _approve_and_merge_pr enables --auto when required checks remain pending
    merge_calls: list[list[str]] = []

    def fake_merge_run(argv: list[str], **_kw: object) -> tuple[int, str, str]:
        if argv[:2] == ["gh", "pr"]:
            merge_calls.append(list(argv))
            if argv[1:3] == ["pr", "view"]:
                return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": "a" * 40, "labels": []}), ""
            if argv[1:3] == ["pr", "checks"]:
                return 0, json.dumps([{"name": "CI gate", "state": "SUCCESS", "bucket": "pass"}]), ""
            if argv[1:3] == ["pr", "review"]:
                return 0, "", ""
            if argv[1:3] == ["pr", "merge"]:
                if "--auto" in argv:
                    return 0, "enabled auto-merge", ""
                return 1, "", "Required status checks have not passed"
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_merge_run)
    pr_meta_stub = {
        "author": {"login": "dependabot[bot]"},
        "mergeStateStatus": "CLEAN",
        "headRefOid": "a" * 40,
        "comments": [],
    }
    approved, merged, _note, err_reason = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        123,
        pr_meta_stub,
        "Verified",
        gh_env={},
        ci_wait_seconds=1.0,
        allow_auto_merge=True,
    )
    assert approved is True and merged is False
    assert err_reason == dr._AUTO_MERGE_ARMED_SENTINEL
    assert any(c[:3] == ["gh", "pr", "merge"] and "--auto" in c for c in merge_calls)

    # 3. dedup_comments=True avoids duplicate comments when issue links an existing open PR
    comment_posts: list[list[str]] = []

    def fake_dedup_run(argv: list[str], **_kw: object) -> tuple[int, str, str]:
        if argv[0] != "gh":
            return 0, "", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            if argv[-1].endswith("/comments"):
                return 0, json.dumps([[{"body": "Tracking existing open Dependabot PR #456"}]]), ""
            return (
                0,
                json.dumps(
                    {
                        "number": 91,
                        "title": "Bump ruff from 0.14.0 to 0.16.0",
                        "body": "Updates ruff from 0.14.0 to 0.16.0.",
                        "user": {"login": "dependabot[bot]"},
                        "author": {"login": "dependabot[bot]"},
                        "authorAssociation": "NONE",
                        "labels": [{"name": "dependencies"}],
                        "state": "OPEN",
                        "url": "https://github.com/pmgraham/datagrunt/issues/91",
                    }
                ),
                "",
            )
        if argv[1:3] == ["pr", "list"]:
            return (
                0,
                json.dumps(
                    [
                        {
                            "isCrossRepository": False,
                            "headRepositoryOwner": {"login": "pmgraham"},
                            "number": 456,
                            "title": "Bump ruff from 0.14.0 to 0.16.0",
                            "body": "",
                            "author": {"login": "app/dependabot"},
                            "headRefName": "dependabot/pip/ruff-0.16.0",
                            "baseRefName": "main",
                            "headRefOid": "abc456",
                            "state": "OPEN",
                            "isDraft": False,
                            "url": "https://github.com/pmgraham/datagrunt/pull/456",
                        }
                    ]
                ),
                "",
            )
        if argv[1:3] == ["issue", "comment"]:
            comment_posts.append(list(argv))
            return 0, "", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_dedup_run)
    dedup_res = dr.resolve_dependabot_issues_parallel(
        "pmgraham/datagrunt", [91], tmp_path, max_workers=1, dedup_comments=True
    )[0]
    assert dedup_res.action == "linked"
    assert dedup_res.details.get("linked_pr") == 456
    assert not comment_posts

    # 4. Zero-diff already-satisfied issue closes cleanly without opening a PR
    zero_diff_gh: list[list[str]] = []

    def fake_zero_diff_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:2] == ["rev-parse"]:
                return 0, "a" * 40, ""
            return 0, "", ""
        if argv[0] != "gh":
            raise AssertionError(f"Unexpected command: {argv}")
        zero_diff_gh.append(argv)
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return (
                0,
                json.dumps(
                    {
                        "number": 92,
                        "title": "Bump pytest from 8.0.0 to 9.0.0",
                        "body": "Updates pytest constraint.",
                        "user": {"login": "dependabot[bot]"},
                        "author": {"login": "dependabot[bot]"},
                        "authorAssociation": "NONE",
                        "labels": [{"name": "dependencies"}],
                        "state": "OPEN",
                        "url": "https://github.com/pmgraham/datagrunt/issues/92",
                    }
                ),
                "",
            )
        if argv[1:3] == ["pr", "list"]:
            return 0, "[]", ""
        if argv[1:3] in (["issue", "comment"], ["issue", "close"]):
            return 0, "", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Already satisfied"))
    monkeypatch.setattr(dr, "run_command", fake_zero_diff_run)
    zero_res = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [92], tmp_path, max_workers=1)[0]
    assert zero_res.action == "linked" and zero_res.closed is True
    assert zero_res.details.get("already_satisfied") is True
    assert any(c[:3] == ["gh", "issue", "close"] for c in zero_diff_gh)
    assert not any(c[:3] == ["gh", "pr", "create"] for c in zero_diff_gh)


def test_shallow_fetch_unshallow_and_conflict_rebase_reuse(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()

    # 1. _fetch_base_ref includes --unshallow only when .git/shallow exists on disk
    shallow_repo = tmp_path / "shallow_repo"
    (shallow_repo / ".git").mkdir(parents=True)
    (shallow_repo / ".git" / "shallow").write_text("0" * 40 + "\n", encoding="utf-8")
    fetch_cmds: list[list[str]] = []

    def fake_fetch(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        fetch_cmds.append(argv)
        if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"]:
            return 0, "b" * 40, ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_fetch)
    ok, sha = dr._fetch_base_ref(shallow_repo, "main", gh_env={})
    assert ok is True and sha == "b" * 40
    assert fetch_cmds[0] == ["git", "fetch", "--unshallow", "origin", "+main:refs/remotes/origin/main"]

    fetch_cmds.clear()
    (shallow_repo / ".git" / "shallow").unlink()
    ok2, _ = dr._fetch_base_ref(shallow_repo, "main", gh_env={})
    assert ok2 is True
    assert fetch_cmds[0] == ["git", "fetch", "origin", "+main:refs/remotes/origin/main"]

    # 2. sweep-prs dry-run conflict flags needs_rebase=True; merge-prs comments @dependabot rebase instead of blocking
    base_sha = "1" * 40
    head_sha = "2" * 40
    pr_meta = {
        "number": 55,
        "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
        "body": "Patch update",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "baseRefOid": base_sha,
        "headRefName": "dependabot/cargo/rust/libc-0.2.191",
        "headRefOid": head_sha,
        "mergeStateStatus": "DIRTY",
        "mergeable": "CONFLICTING",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }
    gh_calls: list[list[str]] = []

    def fake_conflict_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:2] == ["fetch"]:
                return 0, "", ""
            if argv[1:2] == ["rev-parse"]:
                return 0, base_sha if "main" in argv[2] else head_sha, ""
            return 0, "", ""
        if argv[0] == "gh":
            gh_calls.append(argv)
            if argv[1:3] == ["pr", "view"]:
                return 0, json.dumps(pr_meta), ""
            return 0, "", ""
        raise AssertionError(f"Unexpected command: {argv}")

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda *a, **kw: (False, "Trial merge failed (conflict)"))
    monkeypatch.setattr(dr, "run_command", fake_conflict_run)

    snap_dir = tmp_path / "snaps"
    rc_dry = dr.main(
        [
            "resolve-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "55",
            "--repo-dir",
            str(tmp_path),
            "--after-only",
            "--dry-run",
            "--out-json",
            str(snap_dir / "result-55.json"),
        ]
    )
    assert rc_dry == 0
    capsys.readouterr()
    saved_55 = json.loads((snap_dir / "result-55.json").read_text(encoding="utf-8"))
    assert isinstance(saved_55, list) and saved_55[0]["details"].get("needs_rebase") is True

    gh_calls.clear()
    rc_merge = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--repo-dir",
            str(tmp_path),
            "--prs-json",
            "[55]",
            "--snapshot-dir",
            str(snap_dir),
        ]
    )
    assert rc_merge == 0
    merge_out = json.loads(capsys.readouterr().out)
    assert merge_out[0]["details"].get("rebased") is True
    assert any(c[:4] == ["gh", "pr", "comment", "55"] and "@dependabot rebase" in c[-1] for c in gh_calls)
    assert not any(c[:3] == ["gh", "pr", "edit"] and "--add-label" in c for c in gh_calls)


def test_fail_on_blocked_alerts_and_step_summary(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    summary_file = tmp_path / "step_summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary_file))

    snap_dir = tmp_path / "snaps"
    snap_dir.mkdir(parents=True)
    head_sha = "1" * 40
    base_sha = "2" * 40
    (snap_dir / "result-12.json").write_text(
        json.dumps(
            [
                {
                    "kind": "pr",
                    "number": 12,
                    "action": "blocked",
                    "approved": False,
                    "merged": False,
                    "closed": False,
                    "summary": "Breaking change detected",
                    "details": {
                        "base_commit_sha": base_sha,
                        "pr_head_sha": head_sha,
                        "breaking_report": {"has_breaking_changes": True},
                        "audit_comment": "### Blocked",
                    },
                }
            ]
        ),
        encoding="utf-8",
    )
    pr_meta = {
        "number": 12,
        "title": "chore(deps): bump duckdb from 1.5.3 to 2.0.0",
        "body": "BREAKING CHANGE",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefName": "dependabot/pip/duckdb-2.0.0",
        "headRefOid": head_sha,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "pyproject.toml"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }

    def fake_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:2] == ["rev-parse"]:
                return 0, base_sha, ""
            return 0, "", ""
        if argv[0] == "gh":
            if argv[1:3] == ["pr", "view"]:
                return 0, json.dumps(pr_meta), ""
            return 0, "", ""
        raise AssertionError(f"Unexpected cmd: {argv}")

    monkeypatch.setattr(dr, "run_command", fake_run)
    rc_fail = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--repo-dir",
            str(tmp_path),
            "--prs-json",
            "[12]",
            "--snapshot-dir",
            str(snap_dir),
            "--fail-on-blocked",
        ]
    )
    captured = capsys.readouterr()
    assert rc_fail == 1
    assert "::error::" in captured.err
    assert "PR #12" in summary_file.read_text(encoding="utf-8")

    # 1st-attempt @dependabot rebase must NOT fail --fail-on-blocked (automation handled it)
    summary_file.write_text("", encoding="utf-8")
    (snap_dir / "result-55.json").write_text(
        json.dumps(
            [
                {
                    "kind": "pr",
                    "number": 55,
                    "action": "blocked",
                    "approved": False,
                    "merged": False,
                    "closed": False,
                    "summary": "Trial merge conflict",
                    "details": {
                        "base_commit_sha": base_sha,
                        "pr_head_sha": head_sha,
                        "needs_rebase": True,
                    },
                }
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        dr,
        "run_command",
        lambda cmd, cwd=None, **_kw: (
            (0, base_sha, "")
            if cmd[0] == "git" and cmd[1] == "rev-parse"
            else (0, json.dumps({**pr_meta, "number": 55}), "")
            if cmd[:3] == ["gh", "pr", "view"]
            else (0, "", "")
        ),
    )
    rc_rebased = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--repo-dir",
            str(tmp_path),
            "--prs-json",
            "[55]",
            "--snapshot-dir",
            str(snap_dir),
            "--fail-on-blocked",
        ]
    )
    assert rc_rebased == 0
    capsys.readouterr()

    # 2nd-attempt conflict on same headRefOid (rebase marker already posted) MUST escalate and fail --fail-on-blocked
    escalated_calls: list[list[str]] = []

    def fake_escalated_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            return (0, base_sha, "") if argv[1] == "rev-parse" else (0, "", "")
        escalated_calls.append(argv)
        if argv[:3] == ["gh", "pr", "view"]:
            return (
                0,
                json.dumps(
                    {
                        **pr_meta,
                        "number": 55,
                        "comments": [
                            {
                                "author": {"login": "github-actions[bot]"},
                                "body": f"@dependabot rebase\n<!-- dependabot-resolver:rebase:head={head_sha} -->",
                            }
                        ],
                    }
                ),
                "",
            )
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_escalated_run)
    rc_esc = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--repo-dir",
            str(tmp_path),
            "--prs-json",
            "[55]",
            "--snapshot-dir",
            str(snap_dir),
            "--fail-on-blocked",
        ]
    )
    assert rc_esc == 1
    capsys.readouterr()
    assert any(c[:3] == ["gh", "pr", "edit"] and "--add-label" in c for c in escalated_calls)

    # resolve-issue --fail-on-blocked fails when blocked and succeeds when linked cleanly
    monkeypatch.setattr(
        dr,
        "resolve_dependabot_issues_parallel",
        lambda *a, **kw: [dr.ResolutionResult("issue", 20, "blocked", False, False, False, "loss", {})],
    )
    assert (
        dr.main(
            [
                "resolve-issue",
                "--repo",
                "pmgraham/datagrunt",
                "--issue",
                "20",
                "--repo-dir",
                str(tmp_path),
                "--fail-on-blocked",
            ]
        )
        == 1
    )
    capsys.readouterr()


def test_blocked_issue_labeling_and_skip_blocked_discover(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()

    issues = [
        {"number": 44, "user": {"login": "dependabot[bot]"}, "author_association": "NONE", "labels": []},
        {
            "number": 45,
            "user": {"login": "dependabot[bot]"},
            "author_association": "NONE",
            "labels": [{"name": "needs-human-review"}],
        },
        {
            "number": 46,
            "user": {"login": "pmgraham"},
            "author_association": "OWNER",
            "labels": [{"name": "dependabot"}, {"name": "blocked"}],
        },
    ]
    monkeypatch.setattr(
        dr,
        "run_command",
        lambda cmd, **kw: (
            (0, "[]", "")
            if cmd[:3] == ["gh", "pr", "list"]
            else (0, json.dumps([issues]), "")
            if cmd[:2] == ["gh", "api"] and "/issues?" in cmd[-1]
            else (0, "", "")
        ),
    )
    assert dr.main(["discover", "--repo", "pmgraham/datagrunt", "--skip-blocked"]) == 0
    assert json.loads(capsys.readouterr().out) == {"prs": [], "issues": [44]}

    # Blocked issue adds label + dedup marker via _post_issue_block
    gh_calls: list[list[str]] = []

    def fake_block_issue(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] != "gh":
            if argv[0] == "git" and argv[1] == "rev-parse":
                return 0, "a" * 40, ""
            return 0, "", ""
        gh_calls.append(argv)
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/comments"):
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return (
                0,
                json.dumps(
                    {
                        "number": 44,
                        "title": "Unknown issue without package",
                        "body": "No actionable bump",
                        "author": {"login": "dependabot[bot]"},
                        "labels": [],
                        "state": "OPEN",
                    }
                ),
                "",
            )
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "issue", "edit"] and "needs-human-review" in argv:
            return 1, "", "label not found"
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "run_command", fake_block_issue)
    res = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [44], tmp_path, max_workers=1)[0]
    assert res.action == "blocked"
    assert any(c[:4] == ["gh", "issue", "comment", "44"] and "issue-blocked" in c[-1] for c in gh_calls)
    assert any(c[:4] == ["gh", "issue", "edit", "44"] and "blocked" in c for c in gh_calls)


def test_self_opened_issue_pr_matching_dirty_self_heal_and_push_error_handling(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dr = _load_resolver_module()
    upd = dr.DependencyUpdate("duckdb", "1.5.3", "1.6.0", "pip", "minor")

    # Rejects cross-repo spoof even with matching branch name; accepts self-opened repo PR
    spoof_pr = {
        "number": 700,
        "title": "fix(deps): resolve #90 (duckdb 1.6.0)",
        "body": "Closes #90",
        "author": {"login": "attacker"},
        "headRefName": "fix/dependabot-issue-90",
        "isCrossRepository": True,
        "state": "OPEN",
    }
    assert dr._find_matching_dependabot_pr(90, upd, [spoof_pr]) is None

    self_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 701,
        "title": "fix(deps): resolve #90 (duckdb 1.6.0)",
        "body": "Closes #90",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-90",
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "autoMergeRequest": {"enabledAt": "2026-12-14T00:00:00Z"},
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/701",
    }
    matched = dr._find_matching_dependabot_pr(90, upd, [self_pr])
    assert matched is not None and matched["number"] == 701

    # Open CLEAN self-opened PR links without recreating or force-pushing
    gh_calls: list[list[str]] = []

    def fake_clean_link(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] != "gh":
            raise AssertionError(f"Should not run git when PR #701 is clean: {argv}")
        gh_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([self_pr]), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CI gate", "bucket": "pending"}]), ""
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/comments"):
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return (
                0,
                json.dumps(
                    {
                        "number": 90,
                        "title": "Bump duckdb from 1.5.3 to 1.6.0",
                        "body": "Update duckdb",
                        "author": {"login": "dependabot[bot]"},
                        "labels": [],
                        "state": "OPEN",
                    }
                ),
                "",
            )
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_clean_link)
    res_linked = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [90], tmp_path, max_workers=1)[0]
    assert res_linked.action == "linked" and res_linked.details["linked_pr"] == 701
    assert not any(c[:3] == ["gh", "pr", "create"] for c in gh_calls)

    # Open DIRTY self-opened PR refreshes branch & re-dispatches CI without calling gh pr create
    dirty_pr = {**self_pr, "mergeStateStatus": "DIRTY", "headRefOid": "d" * 40}
    dirty_gh_calls: list[list[str]] = []

    def fake_dirty_heal(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["diff", "--name-only"]:
                return 0, "pyproject.toml\n", ""
            if argv[1:3] == ["ls-files", "--others"]:
                return 0, "", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            if argv[1:2] == ["rev-parse"]:
                return 0, "a" * 40, ""
            return 0, "", ""
        dirty_gh_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([dirty_pr]), ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return (
                0,
                json.dumps(
                    {
                        "number": 90,
                        "title": "Bump duckdb from 1.5.3 to 1.6.0",
                        "body": "Update duckdb",
                        "author": {"login": "dependabot[bot]"},
                        "labels": [],
                        "state": "OPEN",
                    }
                ),
                "",
            )
        if argv[:3] == ["gh", "pr", "view"]:
            return (
                0,
                json.dumps(
                    {
                        "author": {"login": "github-actions[bot]"},
                        "mergeStateStatus": "CLEAN",
                        "headRefOid": "d" * 40,
                    }
                ),
                "",
            )
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "pr", "merge"]:
            return (0, "auto-merge enabled", "") if "--auto" in argv else (1, "", "Required status checks pending")
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Updated duckdb"))
    monkeypatch.setattr(
        dr, "capture_snapshot", lambda wt, label, **kw: _make_snapshot(dr, label=label, commit_sha="a" * 40)
    )
    monkeypatch.setattr(dr, "run_command", fake_dirty_heal)

    res_heal = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [90], tmp_path, max_workers=1)[0]
    assert res_heal.action == "verified" and res_heal.details.get("created_pr") == 701
    assert not any(c[:3] == ["gh", "pr", "create"] for c in dirty_gh_calls)
    assert any(c[:3] == ["gh", "workflow", "run"] for c in dirty_gh_calls)


def test_deterministic_issue_update_upper_bounds_and_no_downgrade(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dr = _load_resolver_module()
    wt = tmp_path / "wt"
    (wt / "rust").mkdir(parents=True)
    pyproject = wt / "pyproject.toml"
    pyproject.write_text(
        '[build-system]\nrequires = ["maturin>=1.14.1,<2.0"]\n'
        '[project]\nname = "datagrunt"\nrequires-python = ">=3.11"\n'
        'dependencies = [\n    "duckdb>=1.6.0",\n]\n'
        '[project.optional-dependencies]\npdf = [\n    "Pillow>=13.0.0",\n]\n'
        'dev = [\n    "ruff>=0.15.17,<0.18",\n    "reportlab>=5.1.0,<6",\n]\n',
        encoding="utf-8",
    )
    (wt / "rust" / "Cargo.toml").write_text('[workspace]\nmembers = ["datagrunt-core"]\n', encoding="utf-8")
    (wt / "rust" / "Cargo.lock").write_text('[[package]]\nname = "libc"\nversion = "0.2.191"\n', encoding="utf-8")

    monkeypatch.setattr(dr.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(dr, "run_command", lambda *a, **kw: (0, "", ""))

    # 1. Never downgrade existing >=1.6.0 runtime floor to 1.5.5
    ok_dg, msg_dg = dr._apply_deterministic_issue_update(
        wt, dr.DependencyUpdate("duckdb", "1.5.3", "1.5.5", "pip", "patch"), repo="pmgraham/datagrunt", gh_env={}
    )
    assert ok_dg is True and "already satisfies" in msg_dg.lower()
    assert '"duckdb>=1.6.0"' in pyproject.read_text(encoding="utf-8")

    # 2. Bump floor within existing upper-bounded dev spec (0.17.7 < 0.18)
    ok_ruff_in, _ = dr._apply_deterministic_issue_update(
        wt, dr.DependencyUpdate("ruff", "0.15.17", "0.17.7", "pip", "minor"), repo="pmgraham/datagrunt", gh_env={}
    )
    assert ok_ruff_in is True
    assert '"ruff>=0.17.7,<0.18"' in pyproject.read_text(encoding="utf-8")

    # 3. Bump upper-bounded dev spec past its old upper bound (0.18.0 >= 0.18 -> >=0.18.0,<0.19)
    ok_ruff_up, _ = dr._apply_deterministic_issue_update(
        wt, dr.DependencyUpdate("ruff", "0.17.7", "0.18.0", "pip", "minor"), repo="pmgraham/datagrunt", gh_env={}
    )
    assert ok_ruff_up is True
    assert '"ruff>=0.18.0,<0.19"' in pyproject.read_text(encoding="utf-8")

    # 4. Bump major-bounded dev spec (reportlab >=5.1.0,<6 -> 6.0.0 -> >=6.0.0,<7)
    ok_rl, _ = dr._apply_deterministic_issue_update(
        wt, dr.DependencyUpdate("reportlab", "5.1.0", "6.0.0", "pip", "major"), repo="pmgraham/datagrunt", gh_env={}
    )
    assert ok_rl is True
    assert '"reportlab>=6.0.0,<7"' in pyproject.read_text(encoding="utf-8")

    # 5. Never downgrade cargo dependency already at >= target in Cargo.lock
    ok_cargo, msg_cargo = dr._apply_deterministic_issue_update(
        wt, dr.DependencyUpdate("libc", "0.2.186", "0.2.190", "cargo", "patch"), repo="pmgraham/datagrunt", gh_env={}
    )
    assert ok_cargo is True and "already satisfies" in msg_cargo.lower()


def test_bump_settle_new_run_wait_and_resolve_issue_baseline_reuse(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    poll_n = {"n": 0}
    target_sha = "f" * 40

    def fake_bump_poll(cmd, **_kw: object) -> tuple[int, str, str]:
        poll_n["n"] += 1
        if poll_n["n"] == 1:
            return (
                0,
                json.dumps([{"databaseId": 1, "status": "completed", "headBranch": "main", "headSha": "0" * 40}]),
                "",
            )
        if poll_n["n"] == 2:
            return (
                0,
                json.dumps([{"databaseId": 2, "status": "queued", "headBranch": "main", "headSha": target_sha}]),
                "",
            )
        return (
            0,
            json.dumps([{"databaseId": 2, "status": "completed", "headBranch": "main", "headSha": target_sha}]),
            "",
        )

    monkeypatch.setattr(dr, "run_command", fake_bump_poll)
    monkeypatch.setattr(dr.time, "sleep", lambda _s: None)
    dr._wait_for_bump_version_settle(
        "pmgraham/datagrunt",
        gh_env={},
        max_wait_seconds=10.0,
        wait_for_new_run_seconds=5.0,
        expected_head_sha=target_sha,
    )
    assert poll_n["n"] >= 3

    # resolve-issue --baseline-snapshot passes precomputed baseline to avoid redundant before-snapshot
    base_sha = "a" * 40
    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text(
        json.dumps(_make_snapshot(dr, label="before", commit_sha=base_sha).to_dict()), encoding="utf-8"
    )
    snap_labels: list[str] = []

    def fake_snap(wt_path: Path, label: str, *, run_smoke: bool = True):
        snap_labels.append(label)
        return _make_snapshot(dr, label=label, commit_sha=base_sha)

    def fake_issue_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:2] == ["rev-parse"]:
                return 0, base_sha, ""
            if argv[1:3] == ["diff", "--name-only"]:
                return 0, "pyproject.toml\n", ""
            if argv[1:3] == ["ls-files", "--others"]:
                return 0, "", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            return 0, "", ""
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return (
                0,
                json.dumps(
                    {
                        "number": 95,
                        "title": "Bump duckdb from 1.5.3 to 1.6.0",
                        "body": "Update",
                        "author": {"login": "dependabot[bot]"},
                        "labels": [],
                        "state": "OPEN",
                    }
                ),
                "",
            )
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Updated duckdb"))
    monkeypatch.setattr(dr, "capture_snapshot", fake_snap)
    monkeypatch.setattr(dr, "run_command", fake_issue_run)

    rc = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "95",
            "--repo-dir",
            str(tmp_path),
            "--baseline-snapshot",
            str(baseline_path),
            "--dry-run",
        ]
    )
    assert rc == 0
    capsys.readouterr()
    assert snap_labels == ["after"]


def test_deferred_and_behind_rebase_exempt_from_fail_on_blocked_and_escalate_repeat(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    summary_file = tmp_path / "step_summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary_file))

    # 1. Runtime-budget deferral must exit 0 under --fail-on-blocked without ::error::
    deferred_res = dr.ResolutionResult(
        kind="pr",
        number=40,
        action="blocked",
        approved=False,
        merged=False,
        closed=False,
        summary="Deferred to next sweep due to workflow runtime budget.",
        details={"deferred": True},
    )
    assert dr._emit_attention_report([deferred_res], fail_on_blocked=True) == 0
    assert "::error::" not in capsys.readouterr().err

    # 2. First BEHIND failure in evaluate-pr triggers @dependabot rebase once with rebased=True and exits 0
    base_sha = "1" * 40
    head_sha = "2" * 40
    before_path = tmp_path / "before.json"
    after_path = tmp_path / "after.json"
    out_json = tmp_path / "eval_out.json"
    before_path.write_text(
        json.dumps(_make_snapshot(dr, label="before", commit_sha=base_sha).to_dict()), encoding="utf-8"
    )
    after_path.write_text(
        json.dumps(_make_snapshot(dr, label="after", commit_sha=base_sha).to_dict()), encoding="utf-8"
    )

    pr_meta = {
        "number": 58,
        "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
        "body": "Patch update",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefName": "dependabot/cargo/rust/libc-0.2.191",
        "headRefOid": head_sha,
        "mergeStateStatus": "BEHIND",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }
    gh_calls: list[list[str]] = []

    def fake_behind_eval(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        gh_calls.append(argv)
        if argv[0] == "git" and argv[1:2] == ["rev-parse"]:
            return 0, base_sha, ""
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(pr_meta), ""
        if argv[:3] == ["gh", "pr", "diff"]:
            return 0, "+version = 0.2.191\n", ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CI gate", "state": "SUCCESS", "bucket": "pass"}]), ""
        if argv[:3] == ["gh", "pr", "review"]:
            return 0, "approved", ""
        if argv[:3] == ["gh", "pr", "merge"]:
            return 1, "", "Pull request is out of date with base branch"
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_behind_eval)
    monkeypatch.setattr(
        dr,
        "_detect_breaking_in_pr_worktree",
        lambda **_kw: dr.BreakingChangeReport(False, "high", (), (), False, None),
    )
    (tmp_path / ".git").mkdir(exist_ok=True)
    rc_eval = dr.main(
        [
            "evaluate-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "58",
            "--repo-dir",
            str(tmp_path),
            "--before-snapshot",
            str(before_path),
            "--after-snapshot",
            str(after_path),
            "--approve-and-merge",
            "--out-json",
            str(out_json),
        ]
    )
    assert rc_eval == 1
    capsys.readouterr()
    eval_payload = json.loads(out_json.read_text(encoding="utf-8"))
    assert eval_payload["details"].get("rebased") is True
    comment_calls = [c for c in gh_calls if c[:3] == ["gh", "pr", "comment"]]
    assert len(comment_calls) == 1 and "@dependabot rebase" in comment_calls[0][-1]
    assert not any(c[:3] == ["gh", "pr", "edit"] for c in gh_calls)

    # merge-prs consuming that evaluation result must exit 0 under --fail-on-blocked
    assert (
        dr._emit_attention_report(
            [
                dr.ResolutionResult(
                    kind="pr",
                    number=58,
                    action=eval_payload["action"],
                    approved=eval_payload["approved"],
                    merged=eval_payload["merged"],
                    closed=eval_payload["closed"],
                    summary=eval_payload["summary"],
                    details=eval_payload["details"],
                )
            ],
            fail_on_blocked=True,
        )
        == 0
    )

    # 3. 2nd-attempt BEHIND on the SAME headRefOid escalates instead of repeating @dependabot rebase
    gh_calls.clear()
    pr_meta["comments"] = [
        {
            "author": {"login": "github-actions[bot]"},
            "body": f"@dependabot rebase\n\n<!-- dependabot-resolver:rebase:head={head_sha} -->",
        }
    ]
    dr.main(
        [
            "evaluate-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "58",
            "--repo-dir",
            str(tmp_path),
            "--before-snapshot",
            str(before_path),
            "--after-snapshot",
            str(after_path),
            "--approve-and-merge",
            "--out-json",
            str(out_json),
        ]
    )
    capsys.readouterr()
    eval_payload2 = json.loads(out_json.read_text(encoding="utf-8"))
    assert not eval_payload2["details"].get("rebased")
    assert any(c[:3] == ["gh", "pr", "edit"] and "needs-human-review" in c for c in gh_calls)
    assert (
        dr._emit_attention_report(
            [
                dr.ResolutionResult(
                    kind="pr",
                    number=58,
                    action=eval_payload2["action"],
                    approved=eval_payload2["approved"],
                    merged=eval_payload2["merged"],
                    closed=eval_payload2["closed"],
                    summary=eval_payload2["summary"],
                    details=eval_payload2["details"],
                )
            ],
            fail_on_blocked=True,
        )
        == 1
    )


def test_self_opened_issue_pr_ci_fail_pass_and_pending_automerge(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()

    def _issue_meta(num: int) -> dict[str, object]:
        return {
            "number": num,
            "title": "Bump duckdb from 1.5.3 to 1.6.0",
            "body": "Update duckdb",
            "author": {"login": "dependabot[bot]"},
            "labels": [],
            "state": "OPEN",
        }

    # 1. Failing CI on open fix/dependabot-issue-<N> PR alerts loudly & blocks
    fail_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 710,
        "title": "fix(deps): resolve #96 (duckdb 1.6.0)",
        "body": "Closes #96",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-96",
        "headRefOid": "a" * 40,
        "isCrossRepository": False,
        "mergeStateStatus": "BLOCKED",
        "autoMergeRequest": {"enabledAt": "2026-12-14T00:00:00Z"},
        "labels": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/710",
    }
    fail_calls: list[list[str]] = []

    def fake_ci_fail(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        fail_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([fail_pr]), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 1, json.dumps([{"name": "wheel matrix / wheel x86_64", "bucket": "fail"}]), ""
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/comments"):
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(_issue_meta(96)), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_ci_fail)
    rc_fail = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "96",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_fail == 1
    capsys.readouterr()
    assert any(c[:4] == ["gh", "pr", "edit", "710"] and "needs-human-review" in c for c in fail_calls)
    assert any(c[:4] == ["gh", "issue", "comment", "96"] for c in fail_calls)

    # 2. Passing CI on open fix/dependabot-issue-<N> PR merges PR and closes issue
    pass_pr = {**fail_pr, "number": 711, "headRefName": "fix/dependabot-issue-97", "mergeStateStatus": "CLEAN"}
    pass_calls: list[list[str]] = []

    def fake_ci_pass(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        pass_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([pass_pr]), ""
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(pass_pr), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CI gate", "bucket": "pass"}]), ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(_issue_meta(97)), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_ci_pass)
    rc_pass = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "97",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_pass == 0
    pass_out = json.loads(capsys.readouterr().out)
    assert pass_out[0]["merged"] is True and pass_out[0]["closed"] is True
    assert any(c[:4] == ["gh", "pr", "merge", "711"] and "--squash" in c for c in pass_calls)
    assert any(c[:4] == ["gh", "issue", "close", "97"] for c in pass_calls)

    # 3. Pending CI with missing autoMergeRequest arms --auto cleanly
    pending_pr = {
        **fail_pr,
        "number": 712,
        "headRefName": "fix/dependabot-issue-98",
        "autoMergeRequest": None,
    }
    pending_calls: list[list[str]] = []

    def fake_ci_pending(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        pending_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([pending_pr]), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 8, json.dumps([{"name": "CI gate", "bucket": "pending"}]), ""
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/comments"):
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(_issue_meta(98)), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_ci_pending)
    rc_pend = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "98",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_pend == 0
    capsys.readouterr()
    assert any(c[:4] == ["gh", "pr", "merge", "712"] and "--auto" in c for c in pending_calls)


def test_upgrade_parsing_body_fallback_and_operator_target_no_downgrade() -> None:
    dr = _load_resolver_module()

    u1 = dr.parse_dependency_update("Upgrade ruff from 0.15.17 to 0.17.7", "", (), repo_dir=ROOT)
    assert u1.package == "ruff" and u1.from_version == "0.15.17" and u1.to_version == "0.17.7"
    assert u1.ecosystem == "pip"

    u2 = dr.parse_dependency_update("Upgrade duckdb to 1.6.0", "", (), repo_dir=ROOT)
    assert u2.package == "duckdb" and u2.to_version == "1.6.0" and u2.ecosystem == "pip"

    u3 = dr.parse_dependency_update(
        "Dependabot security alert",
        "Bumps ruff from 0.15.17 to 0.17.7 in pyproject.toml",
        (),
        repo_dir=ROOT,
    )
    assert u3.package == "ruff" and u3.from_version == "0.15.17" and u3.to_version == "0.17.7"
    assert u3.ecosystem == "pip"

    pyproject = (
        '[project]\nname = "datagrunt"\ndependencies = [\n    "duckdb>=1.6.0",\n]\n'
        '[project.optional-dependencies]\ndev = [\n    "ruff>=0.15.17,<0.18",\n]\n'
    )
    # Operator-prefixed target must never downgrade an existing higher floor
    txt_dg, cnt_dg, sat_dg = dr._rewrite_pyproject_pip_requirement(pyproject, "duckdb", ">=1.5.5")
    assert cnt_dg == 1 and sat_dg is True and '"duckdb>=1.6.0"' in txt_dg

    txt_up, cnt_up, sat_up = dr._rewrite_pyproject_pip_requirement(pyproject, "duckdb", ">=1.7.0")
    assert cnt_up == 1 and sat_up is False and '"duckdb>=1.7.0"' in txt_up

    txt_ruff_dg, _, sat_ruff_dg = dr._rewrite_pyproject_pip_requirement(pyproject, "ruff", ">=0.14.0,<0.18")
    assert sat_ruff_dg is True and '"ruff>=0.15.17,<0.18"' in txt_ruff_dg

    txt_ruff_up, _, sat_ruff_up = dr._rewrite_pyproject_pip_requirement(pyproject, "ruff", ">=0.18.0,<0.19")
    assert sat_ruff_up is False and '"ruff>=0.18.0,<0.19"' in txt_ruff_up


def test_workflow_issue_branch_triggers_baseline_pinning_and_statuses_scope() -> None:
    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    conc_group = str(wf.get("concurrency", {}).get("group", ""))
    assert "fix/dependabot-issue-" in conc_group

    jobs = wf["jobs"]
    assert jobs["resolve-issue"]["permissions"].get("statuses") == "write"
    assert jobs["sweep-issues"]["permissions"].get("statuses") == "write"
    assert "fix/dependabot-issue-" in str(jobs["discover"].get("if", ""))

    baseline_checkout = [s for s in jobs["baseline"]["steps"] if "actions/checkout@" in str(s.get("uses", ""))]
    assert len(baseline_checkout) == 1
    assert baseline_checkout[0].get("with", {}).get("ref") == "main"
    snap_step = next(s for s in jobs["baseline"]["steps"] if s.get("name") == "Capture before snapshot on main")
    assert snap_step.get("env", {}).get("BASE_SHA") == "${{ needs.discover.outputs.base_sha }}"
    assert "--base-sha" in str(snap_step.get("run", ""))
    assert "needs_baseline != 'false'" in str(jobs["baseline"].get("if", ""))
    assert "needs_baseline" in (jobs["discover"].get("outputs") or {})
    assert "--with-baseline-hint" in str(jobs["discover"]["steps"][-1].get("run", ""))
    assert "DEPENDABOT_APP_TOKEN_ACTIVE" in str(jobs["resolve-issue"]["steps"][-1].get("env", {}))
    assert "DEPENDABOT_APP_TOKEN_ACTIVE" in str(jobs["sweep-issues"]["steps"][-1].get("env", {}))


def test_snapshot_base_sha_requires_ancestor_of_head(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    dr = _load_resolver_module()
    head_sha = "1" * 40
    older_sha = "2" * 40
    evil_sha = "3" * 40
    captured_dirs: list[Path] = []

    def fake_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv == ["git", "rev-parse", "HEAD"]:
            return 0, head_sha, ""
        if argv == ["git", "merge-base", "--is-ancestor", older_sha, "HEAD"]:
            return 0, "", ""
        if argv == ["git", "merge-base", "--is-ancestor", evil_sha, "HEAD"]:
            return 1, "", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_run)
    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(
        dr,
        "capture_snapshot",
        lambda wt, label, **kw: captured_dirs.append(wt) or _make_snapshot(dr, label=label, commit_sha=older_sha),
    )

    out_ok = tmp_path / "ok.json"
    rc = dr.main(
        ["snapshot", "--repo-dir", str(tmp_path), "--label", "before", "--base-sha", older_sha, "--out", str(out_ok)]
    )
    assert rc == 0 and out_ok.is_file()
    assert len(captured_dirs) == 1 and captured_dirs[0] != tmp_path

    with pytest.raises(ValueError, match="not an ancestor"):
        dr.main(
            ["snapshot", "--repo-dir", str(tmp_path), "--label", "before", "--base-sha", evil_sha, "--out", str(out_ok)]
        )


def test_issue_pr_workflow_dispatch_ci_verification_and_status_sync(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    head_sha = "a" * 40

    def _issue_meta(num: int) -> dict[str, object]:
        return {
            "number": num,
            "title": "Bump duckdb from 1.5.3 to 1.6.0",
            "body": "Update duckdb",
            "author": {"login": "dependabot[bot]"},
            "labels": [],
            "state": "OPEN",
        }

    base_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 720,
        "title": "fix(deps): resolve #101 (duckdb 1.6.0)",
        "body": "Closes #101",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-101",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "pyproject.toml"}],
        "autoMergeRequest": None,
        "labels": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/720",
    }
    required_jobs = [
        {"name": name, "status": "completed", "conclusion": "success"} for name in dr._REQUIRED_RULESET_CHECKS
    ]
    required_jobs.append({"name": "CI gate", "status": "completed", "conclusion": "success"})

    # 1. Completed workflow_dispatch CI run syncs verified commit statuses and merges PR + closes issue
    sync_calls: list[list[str]] = []

    def fake_sync_and_merge(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        sync_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([base_pr]), ""
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(base_pr), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "run", "list"]:
            return (
                0,
                json.dumps(
                    [
                        {
                            "databaseId": 9001,
                            "headSha": head_sha,
                            "status": "completed",
                            "conclusion": "success",
                            "event": "workflow_dispatch",
                            "url": "https://github.com/pmgraham/datagrunt/actions/runs/9001",
                        }
                    ]
                ),
                "",
            )
        if argv[:2] == ["gh", "api"] and "/actions/runs/9001/jobs" in argv[-1]:
            return 0, json.dumps({"jobs": required_jobs}), ""
        if argv[:2] == ["gh", "api"] and f"/statuses/{head_sha}" in argv[-1]:
            return 0, "{}", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(_issue_meta(101)), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_sync_and_merge)
    rc_sync = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "101",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_sync == 0
    sync_out = json.loads(capsys.readouterr().out)
    assert sync_out[0]["merged"] is True and sync_out[0]["closed"] is True
    posted_statuses = [c for c in sync_calls if c[:2] == ["gh", "api"] and f"/statuses/{head_sha}" in c[-1]]
    assert len(posted_statuses) == len(dr._REQUIRED_RULESET_CHECKS)
    assert any(c[:4] == ["gh", "pr", "merge", "720"] and "--squash" in c for c in sync_calls)

    # 2. Security gate: never bridge commit statuses if PR touches .github/ workflows
    wf_pr = {**base_pr, "files": [{"path": ".github/workflows/ci.yml"}]}
    wf_calls: list[list[str]] = []

    def fake_wf_pr(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        wf_calls.append(argv)
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "run", "list"]:
            return (
                0,
                json.dumps([{"databaseId": 9002, "headSha": head_sha, "status": "completed", "conclusion": "success"}]),
                "",
            )
        if argv[:2] == ["gh", "api"] and "/actions/runs/9002/jobs" in argv[-1]:
            return 0, json.dumps({"jobs": required_jobs}), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_wf_pr)
    wf_status, wf_detail = dr._inspect_and_sync_issue_pr_ci(
        "pmgraham/datagrunt",
        720,
        wf_pr,
        gh_env={},
        dry_run=False,
    )
    assert wf_status == "fail"
    assert "workflow" in wf_detail.lower()
    assert not any(f"/statuses/{head_sha}" in " ".join(c) for c in wf_calls)

    # 3. Failed workflow_dispatch CI run surfaces immediately with failing job names
    def fake_dispatch_fail(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([base_pr]), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "run", "list"]:
            return (
                0,
                json.dumps(
                    [
                        {
                            "databaseId": 9003,
                            "headSha": head_sha,
                            "status": "completed",
                            "conclusion": "failure",
                            "event": "workflow_dispatch",
                        }
                    ]
                ),
                "",
            )
        if argv[:2] == ["gh", "api"] and "/actions/runs/9003/jobs" in argv[-1]:
            return 0, json.dumps({"jobs": [{"name": "wheel matrix / wheel x86_64", "conclusion": "failure"}]}), ""
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/comments"):
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(_issue_meta(101)), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_dispatch_fail)
    rc_fail = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "101",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_fail == 1
    capsys.readouterr()

    # 4. With DEPENDABOT_APP_TOKEN_ACTIVE=true and an active pull_request CI run, skip workflow_dispatch
    monkeypatch.setenv("DEPENDABOT_APP_TOKEN_ACTIVE", "true")
    app_calls: list[list[str]] = []

    def fake_app_issue(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["diff", "--name-only"]:
                return 0, "pyproject.toml\n", ""
            if argv[1:3] == ["ls-files", "--others"]:
                return 0, "", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            if argv[1:2] == ["rev-parse"]:
                return 0, head_sha, ""
            return 0, "", ""
        app_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(_issue_meta(102)), ""
        if argv[:3] == ["gh", "pr", "create"]:
            return 0, "https://github.com/pmgraham/datagrunt/pull/725", ""
        if argv[:3] == ["gh", "pr", "view"]:
            return (
                0,
                json.dumps(
                    {"author": {"login": "dependabot-app[bot]"}, "mergeStateStatus": "BLOCKED", "headRefOid": head_sha}
                ),
                "",
            )
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "run", "list"]:
            return (
                0,
                json.dumps([{"databaseId": 9004, "headSha": head_sha, "status": "queued", "event": "pull_request"}]),
                "",
            )
        if argv[:3] == ["gh", "pr", "merge"]:
            return (
                (0, "auto-merge enabled", "") if "--auto" in argv else (1, "", "Required status checks have not passed")
            )
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Updated duckdb"))
    monkeypatch.setattr(
        dr, "capture_snapshot", lambda wt, label, **kw: _make_snapshot(dr, label=label, commit_sha=head_sha)
    )
    monkeypatch.setattr(dr, "run_command", fake_app_issue)
    res_app = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [102], tmp_path, max_workers=1)[0]
    assert res_app.action == "verified"
    assert not any(c[:3] == ["gh", "workflow", "run"] for c in app_calls)


def test_issue_pr_merge_conflict_self_heal_and_superseded_pr_close(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dr = _load_resolver_module()
    head_sha = "b" * 40
    issue_meta = {
        "number": 105,
        "title": "Bump duckdb from 1.5.3 to 1.6.0",
        "body": "Update duckdb",
        "author": {"login": "dependabot[bot]"},
        "labels": [],
        "state": "OPEN",
    }
    stale_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 730,
        "title": "fix(deps): resolve #105 (duckdb 1.6.0)",
        "body": "Closes #105",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-105",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "pyproject.toml"}],
        "autoMergeRequest": None,
        "labels": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/730",
    }

    # Case 1: Refreshed PR inside merge_lock is DIRTY -> self-heals branch and dispatches CI without creating new PR
    heal_calls: list[list[str]] = []

    def fake_race_heal(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["diff", "--name-only"]:
                return 0, "pyproject.toml\n", ""
            if argv[1:3] == ["ls-files", "--others"]:
                return 0, "", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            if argv[1:2] == ["rev-parse"]:
                return 0, "c" * 40, ""
            return 0, "", ""
        heal_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([stale_pr]), ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(issue_meta), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CI gate", "bucket": "pass"}]), ""
        if argv[:3] == ["gh", "pr", "view"]:
            # First view inside merge_lock returns DIRTY; post-push view returns CLEAN
            view_count = sum(1 for c in heal_calls if c[:3] == ["gh", "pr", "view"])
            state = "DIRTY" if view_count == 1 else "CLEAN"
            return 0, json.dumps({**stale_pr, "mergeStateStatus": state}), ""
        if argv[:3] == ["gh", "pr", "merge"]:
            return (0, "auto-merge enabled", "") if "--auto" in argv else (1, "", "Required status checks")
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Updated duckdb"))
    monkeypatch.setattr(
        dr, "capture_snapshot", lambda wt, label, **kw: _make_snapshot(dr, label=label, commit_sha="c" * 40)
    )
    monkeypatch.setattr(dr, "run_command", fake_race_heal)

    res_heal = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [105], tmp_path, max_workers=1)[0]
    assert res_heal.action == "verified"
    assert res_heal.details.get("created_pr") == 730
    assert not any(c[:3] == ["gh", "pr", "create"] for c in heal_calls)
    assert any(c[:3] == ["gh", "workflow", "run"] for c in heal_calls)

    # Case 2: Existing DIRTY self-PR with zero diff closes both the superseded PR and the issue
    superseded_calls: list[list[str]] = []
    dirty_pr = {**stale_pr, "mergeStateStatus": "DIRTY"}

    def fake_superseded(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:2] == ["rev-parse"]:
                return 0, "c" * 40, ""
            return 0, "", ""
        superseded_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([dirty_pr]), ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(issue_meta), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Already satisfied"))
    monkeypatch.setattr(dr, "run_command", fake_superseded)
    res_sup = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [105], tmp_path, max_workers=1)[0]
    assert res_sup.closed is True
    assert any(c[:4] == ["gh", "pr", "close", "730"] for c in superseded_calls)
    assert any(c[:4] == ["gh", "issue", "close", "105"] for c in superseded_calls)


def test_merge_prs_fallback_populates_tree_cache_and_discover_baseline_hint(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    base_a = "1" * 40
    base_b = "2" * 40
    base_c = "3" * 40
    tree_b = "t" * 40
    tree_c = "u" * 40

    pr_metas = {
        10: {
            "number": 10,
            "title": "chore(deps-dev): update ruff requirement from >=0.15.17,<0.18 to >=0.17.0,<0.18",
            "body": "Patch",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "headRefName": "dependabot/pip/ruff-0.17.0",
            "headRefOid": "a" * 40,
            "mergeStateStatus": "CLEAN",
            "files": [{"path": "pyproject.toml"}],
            "labels": [],
            "comments": [],
            "state": "OPEN",
        },
        11: {
            "number": 11,
            "title": "chore(deps-dev): update pytest from 9.0.3 to 9.0.4",
            "body": "Patch",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "headRefName": "dependabot/pip/pytest-9.0.4",
            "headRefOid": "b" * 40,
            "mergeStateStatus": "CLEAN",
            "files": [{"path": "pyproject.toml"}],
            "labels": [],
            "comments": [],
            "state": "OPEN",
        },
    }
    state = {"base": base_a}
    captured_labels: list[tuple[str, str]] = []

    def fake_snap(wt_path: Path, label: str, *, run_smoke: bool = True):
        cur = state["base"]
        captured_labels.append((label, cur))
        t_sha = tree_b if (label == "after" and cur == base_a) else (tree_c if label == "after" else "")
        return dr.VerificationSnapshot(
            label=label,
            commit_sha=cur,
            cargo_clippy_ok=True,
            cargo_fmt_ok=True,
            rust_tests_passed=("t::a",),
            rust_tests_failed=(),
            rust_tests_skipped=(),
            py_rust_tests_passed=("tests/a.py::t1",),
            py_rust_tests_failed=(),
            py_rust_tests_skipped=(),
            py_fallback_tests_passed=("tests/a.py::t1",),
            py_fallback_tests_failed=(),
            py_fallback_tests_skipped=(),
            ruff_ok=True,
            mypy_ok=True,
            smoke_ok=True,
            errors=(),
            tree_sha=t_sha,
        )

    def fake_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"] or argv[1:3] == ["rev-parse", "origin/main"]:
                return 0, state["base"], ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].endswith("^{tree}"):
                return 0, tree_b if state["base"] == base_b else tree_c, ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].startswith("refs/remotes/origin/dg-pr-"):
                pr_n = int(argv[2].rsplit("-", 1)[-1])
                return 0, str(pr_metas[pr_n]["headRefOid"]), ""
            if argv[1:2] == ["diff"]:
                return (0, "pyproject.toml\x00", "") if "--name-only" in argv else (0, "+patch\n", "")
            return 0, "", ""
        if argv[0] == "gh":
            if argv[1:3] == ["pr", "view"]:
                return 0, json.dumps(pr_metas[int(argv[3])]), ""
            if argv[1:3] == ["pr", "checks"]:
                return 0, json.dumps([{"name": "CI gate", "bucket": "pass"}]), ""
            if argv[1:3] == ["pr", "merge"]:
                state["base"] = base_b if int(argv[3]) == 10 else base_c
                return 0, "merged", ""
            return 0, "", ""
        raise AssertionError(f"Unexpected cmd: {argv}")

    (tmp_path / ".git").mkdir()
    baseline_path = tmp_path / "baseline.json"
    # Baseline was captured at an older commit so BOTH #10 and #11 take fallback resolve_dependabot_prs_parallel
    baseline_path.write_text(
        json.dumps(_make_snapshot(dr, label="before", commit_sha="0" * 40).to_dict()), encoding="utf-8"
    )

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda *a, **kw: (True, ""))
    monkeypatch.setattr(dr, "capture_snapshot", fake_snap)
    monkeypatch.setattr(dr, "run_command", fake_run)

    rc = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--repo-dir",
            str(tmp_path),
            "--prs-json",
            "[10, 11]",
            "--baseline-snapshot",
            str(baseline_path),
        ]
    )
    assert rc == 0
    capsys.readouterr()
    # PR #10 runs before + after; PR #11 hits tree_cache for base_b and runs ONLY after!
    assert [lbl for lbl, _ in captured_labels].count("before") == 1
    assert [lbl for lbl, _ in captured_labels].count("after") == 2

    # discover --with-baseline-hint skips baseline when prs=[] and all issues have clean open PRs
    issue_open = {"number": 50, "user": {"login": "dependabot[bot]"}, "labels": []}
    linked_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 500,
        "title": "fix(deps): resolve #50",
        "body": "Closes #50",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-50",
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "state": "OPEN",
    }

    def fake_hint_run(cmd, **_kw: object) -> tuple[int, str, str]:
        if cmd[:3] == ["gh", "pr", "list"] and "--state" in cmd and "open" in cmd:
            return 0, "[]", ""
        if cmd[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([linked_pr]), ""
        if cmd[:2] == ["gh", "api"] and "/issues?" in cmd[-1]:
            return 0, json.dumps([[issue_open]]), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_hint_run)
    assert dr.main(["discover", "--repo", "pmgraham/datagrunt", "--with-baseline-hint"]) == 0
    hint_payload = json.loads(capsys.readouterr().out)
    assert hint_payload["issues"] == [50]
    assert hint_payload["needs_baseline"] is False


def test_deterministic_cargo_lock_multiversion_pep503_version_word_and_action_tag_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dr = _load_resolver_module()

    # 1. Transitive crate in Cargo.lock + "to version X" + PEP 503 underscore alias
    u_cargo = dr.parse_dependency_update("Bump aho-corasick from 1.1.3 to 1.1.4", "", (), repo_dir=ROOT)
    assert u_cargo.ecosystem == "cargo" and u_cargo.package == "aho-corasick"

    u_ver = dr.parse_dependency_update("Bump ruff to version 0.18.0", "", (), repo_dir=ROOT)
    assert u_ver.ecosystem == "pip" and u_ver.package == "ruff" and u_ver.to_version == "0.18.0"

    u_pep = dr.parse_dependency_update("Bump pytest_cov from 7.0.0 to 7.1.0", "", (), repo_dir=ROOT)
    assert u_pep.ecosystem == "pip" and u_pep.package == "pytest_cov"

    wt = tmp_path / "wt"
    (wt / "rust").mkdir(parents=True)
    pyproject = wt / "pyproject.toml"
    pyproject.write_text(
        '[project]\nname = "datagrunt"\ndependencies = ["duckdb>=1.5.3"]\n'
        '[project.optional-dependencies]\ndev = ["pytest-cov>=7.0.0"]\n',
        encoding="utf-8",
    )
    (wt / "rust" / "Cargo.toml").write_text('[workspace]\nmembers = ["datagrunt-core"]\n', encoding="utf-8")
    (wt / "rust" / "Cargo.lock").write_text(
        '[[package]]\nname = "hashbrown"\nversion = "0.15.5"\n[[package]]\nname = "hashbrown"\nversion = "0.17.1"\n',
        encoding="utf-8",
    )

    cargo_cmds: list[list[str]] = []

    def fake_multi_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if Path(argv[0]).name == "cargo":
            cargo_cmds.append(argv)
        return 0, "", ""

    monkeypatch.setattr(dr.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(dr, "run_command", fake_multi_run)

    # PEP 503 rewrite updates pytest-cov even when issue names pytest_cov
    ok_cov, _ = dr._apply_deterministic_issue_update(
        wt, dr.DependencyUpdate("pytest_cov", "7.0.0", "7.1.0", "pip", "minor"), repo="pmgraham/datagrunt", gh_env={}
    )
    assert ok_cov is True and '"pytest-cov>=7.1.0"' in pyproject.read_text(encoding="utf-8")

    # Multi-version Cargo.lock targets hashbrown@0.15.5 unambiguously
    ok_hb, _ = dr._apply_deterministic_issue_update(
        wt, dr.DependencyUpdate("hashbrown", "0.15.5", "0.15.6", "cargo", "patch"), repo="pmgraham/datagrunt", gh_env={}
    )
    assert ok_hb is True
    assert any("hashbrown@0.15.5" in c for c in cargo_cmds)

    # Multi-version Cargo.lock already satisfied on 0.17.1 line does not fail on 0.15.5
    cargo_cmds.clear()
    ok_hb_sat, msg_hb_sat = dr._apply_deterministic_issue_update(
        wt, dr.DependencyUpdate("hashbrown", "0.17.0", "0.17.1", "cargo", "patch"), repo="pmgraham/datagrunt", gh_env={}
    )
    assert ok_hb_sat is True and "already satisfies" in msg_hb_sat.lower() and not cargo_cmds

    # 2. Action tag v-prefix fallback + skip already-pinned SHA
    target_sha = "f" * 40

    def fake_tag_run(cmd, **_kw: object) -> tuple[int, str, str]:
        if cmd[:3] == ["gh", "api", "repos/astral-sh/setup-uv/git/ref/tags/10.4.2"]:
            return 1, "", "HTTP 404: Not Found"
        if cmd[:3] == ["gh", "api", "repos/astral-sh/setup-uv/git/ref/tags/v10.4.2"]:
            return 0, json.dumps({"object": {"type": "commit", "sha": target_sha}}), ""
        raise AssertionError(f"Unexpected cmd: {cmd}")

    monkeypatch.setattr(dr, "run_command", fake_tag_run)
    assert dr._resolve_github_action_commit_sha("astral-sh/setup-uv", "10.4.2", gh_env={}) == target_sha

    wf_dir = wt / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    ci_wf = wf_dir / "ci.yml"
    original_wf = f"steps:\n  - uses: astral-sh/setup-uv@{target_sha} # v10.4.2\n"
    ci_wf.write_text(original_wf, encoding="utf-8")
    ok_act, _ = dr._apply_deterministic_issue_update(
        wt,
        dr.DependencyUpdate("astral-sh/setup-uv", "10.4.0", "10.4.2", "github-actions", "patch"),
        repo="pmgraham/datagrunt",
        gh_env={},
    )
    assert ok_act is True and ci_wf.read_text(encoding="utf-8") == original_wf


def test_automerge_clean_status_fallback_and_already_merged_race(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    monkeypatch.setattr(dr.time, "sleep", lambda _s: None)
    head_sha = "d" * 40
    base_sha = "e" * 40

    # 1a. Pending non-required check triggers --auto, which returns "Pull request is in clean status";
    #     when re-checking PR checks still shows unverified/pending CI, do NOT squash-merge.
    monkeypatch.setattr(dr, "_wait_for_pr_checks", lambda *a, **kw: (False, "Timed out waiting for CI checks: CodeQL"))
    calls_clean_pending: list[list[str]] = []

    def fake_clean_status_pending(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        calls_clean_pending.append(argv)
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": head_sha, "labels": []}), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 8, json.dumps([{"name": "CodeQL", "bucket": "pending"}]), ""
        if argv[:3] == ["gh", "pr", "merge"]:
            if "--auto" in argv:
                return 1, "", "GraphQL: Pull request is in clean status (enablePullRequestAutoMerge)"
            raise AssertionError("Must not fall through to unconditional squash-merge while CI is not passing")
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_clean_status_pending)
    app1a, merged1a, _note1a, err1a = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        801,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": head_sha, "comments": []},
        "audit",
        gh_env={},
        allow_auto_merge=True,
    )
    assert app1a is True and merged1a is False and err1a is not None
    assert "checks passed" in err1a.lower()
    assert not any(c[:3] == ["gh", "pr", "merge"] and "--auto" not in c for c in calls_clean_pending)

    # 1b. If re-check confirms CI gate actually passed in the meantime, fallback plain squash-merge succeeds.
    calls_clean: list[list[str]] = []

    def fake_clean_status_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        calls_clean.append(argv)
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": head_sha, "labels": []}), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CI gate", "bucket": "pass"}]), ""
        if argv[:3] == ["gh", "pr", "merge"]:
            if "--auto" in argv:
                return 1, "", "GraphQL: Pull request is in clean status (enablePullRequestAutoMerge)"
            return 0, "merged", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_clean_status_run)
    app1, merged1, _note1, err1 = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        801,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": head_sha, "comments": []},
        "audit",
        gh_env={},
        allow_auto_merge=True,
    )
    assert app1 is True and merged1 is True and err1 is None
    assert any(c[:3] == ["gh", "pr", "merge"] and "--auto" not in c for c in calls_clean)

    # 2. Plain gh pr merge fails because --auto merged PR in parallel; state=="MERGED" recovers cleanly.
    monkeypatch.setattr(dr, "_wait_for_pr_checks", lambda *a, **kw: (True, "All passing"))

    def fake_race_merged_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "merge"]:
            return 1, "", "GraphQL: Pull request cannot be merged: Pull request is already merged"
        if argv[:3] == ["gh", "pr", "view"]:
            if "--json" in argv and "isDraft" in argv[-1]:
                return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": head_sha, "labels": []}), ""
            return 0, json.dumps({"state": "MERGED"}), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_race_merged_run)
    app2, merged2, _note2, err2 = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        802,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": head_sha, "comments": []},
        "audit",
        gh_env={},
    )
    assert app2 is True and merged2 is True and err2 is None

    # 3. _evaluate_and_resolve_single_pr sees state=="MERGED" inside merge_lock and skips merge.
    pr_meta_803 = {
        "number": 803,
        "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
        "body": "Patch",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "baseRefOid": base_sha,
        "headRefName": "dependabot/cargo/rust/libc-0.2.191",
        "headRefOid": head_sha,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }
    view_n = {"n": 0}
    gh_803_calls: list[list[str]] = []

    def fake_803_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"] or argv[1:3] == ["rev-parse", "origin/main"]:
                return 0, base_sha, ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].startswith("refs/remotes/origin/dg-pr-"):
                return 0, head_sha, ""
            if argv[1:2] == ["diff"]:
                return (0, "rust/Cargo.lock\x00", "") if "--name-only" in argv else (0, "+patch\n", "")
            return 0, "", ""
        gh_803_calls.append(argv)
        if argv[:3] == ["gh", "pr", "view"]:
            view_n["n"] += 1
            state = "OPEN" if view_n["n"] == 1 else "MERGED"
            return 0, json.dumps({**pr_meta_803, "state": state}), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda *a, **kw: (True, ""))
    monkeypatch.setattr(
        dr, "capture_snapshot", lambda wt, label, **kw: _make_snapshot(dr, label=label, commit_sha=base_sha)
    )
    monkeypatch.setattr(dr, "run_command", fake_803_run)
    res_803 = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [803], tmp_path, max_workers=1)[0]
    assert res_803.action == "merged" and res_803.merged is True
    assert not any(c[:3] == ["gh", "pr", "merge"] for c in gh_803_calls)

    # 4. resolve-issue: status sync triggers background --auto merge -> gh pr merge
    # reports already merged -> closes issue.
    issue_103 = {
        "number": 103,
        "title": "Bump duckdb from 1.5.3 to 1.6.0",
        "body": "Update duckdb",
        "author": {"login": "dependabot[bot]"},
        "labels": [],
        "state": "OPEN",
    }
    pr_103 = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 804,
        "title": "fix(deps): resolve #103 (duckdb 1.6.0)",
        "body": "Closes #103",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-103",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "pyproject.toml"}],
        "autoMergeRequest": {"enabledAt": "2026-12-16T00:00:00Z"},
        "labels": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/804",
    }
    required_jobs = [
        {"name": name, "status": "completed", "conclusion": "success"} for name in dr._REQUIRED_RULESET_CHECKS
    ]
    required_jobs.append({"name": "CI gate", "status": "completed", "conclusion": "success"})
    calls_103: list[list[str]] = []
    pr_view_103 = {"n": 0}

    def fake_103_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        calls_103.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([pr_103]), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "run", "list"]:
            return (
                0,
                json.dumps(
                    [
                        {
                            "databaseId": 9103,
                            "headSha": head_sha,
                            "status": "completed",
                            "conclusion": "success",
                            "event": "workflow_dispatch",
                            "url": "https://github.com/pmgraham/datagrunt/actions/runs/9103",
                        }
                    ]
                ),
                "",
            )
        if argv[:2] == ["gh", "api"] and "/actions/runs/9103/jobs" in argv[-1]:
            return 0, json.dumps({"jobs": required_jobs}), ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(issue_103), ""
        if argv[:3] == ["gh", "pr", "view"]:
            pr_view_103["n"] += 1
            # First view inside merge_lock sees OPEN; post-merge-error check sees MERGED
            return 0, json.dumps({**pr_103, "state": "OPEN" if pr_view_103["n"] == 1 else "MERGED"}), ""
        if argv[:3] == ["gh", "pr", "merge"]:
            return 1, "", "GraphQL: Pull request is already merged"
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_103_run)
    rc_103 = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "103",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_103 == 0
    out_103 = json.loads(capsys.readouterr().out)
    assert out_103[0]["merged"] is True and out_103[0]["closed"] is True
    assert any(c[:4] == ["gh", "issue", "close", "103"] for c in calls_103)


def test_orphaned_issue_pr_ci_dispatch_recovery_and_workflow_wait_for_bump(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    monkeypatch.delenv("DEPENDABOT_APP_TOKEN_ACTIVE", raising=False)
    head_sha = "f" * 40
    issue_meta = {
        "number": 104,
        "title": "Bump duckdb from 1.5.3 to 1.6.0",
        "body": "Update duckdb",
        "author": {"login": "dependabot[bot]"},
        "labels": [],
        "state": "OPEN",
    }
    orphan_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 805,
        "title": "fix(deps): resolve #104 (duckdb 1.6.0)",
        "body": "Closes #104",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-104",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "BLOCKED",
        "files": [{"path": "pyproject.toml"}],
        "autoMergeRequest": None,
        "labels": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/805",
    }

    # 1. Orphaned self-PR with zero ci.yml runs for headSha dispatches ci.yml once with marker
    dispatch_calls: list[list[str]] = []
    comments_state = {"items": []}

    def fake_orphan_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        dispatch_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([orphan_pr]), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "run", "list"]:
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/comments"):
            return 0, json.dumps([comments_state["items"]]), ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(issue_meta), ""
        if argv[:3] == ["gh", "issue", "comment"]:
            comments_state["items"].append(
                {"user": {"login": "github-actions[bot]"}, "body": argv[argv.index("--body") + 1]}
            )
            return 0, "", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_orphan_run)
    rc_1 = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "104",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_1 == 0
    capsys.readouterr()
    wf_runs = [c for c in dispatch_calls if c[:3] == ["gh", "workflow", "run"]]
    assert len(wf_runs) == 1 and "fix/dependabot-issue-104" in wf_runs[0]
    assert any(c[:4] == ["gh", "pr", "merge", "805"] and "--auto" in c for c in dispatch_calls)

    # 2. Repeated run with ci-dispatch marker already present does NOT re-dispatch ci.yml
    dispatch_calls.clear()
    rc_2 = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "104",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_2 == 0
    capsys.readouterr()
    assert not any(c[:3] == ["gh", "workflow", "run"] for c in dispatch_calls)

    # 3. Workflow config & resolve-issue --wait-for-bump flag
    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    merge_run = str(wf["jobs"]["merge-prs"]["steps"][-1].get("run", ""))
    assert "--max-runtime-seconds 1800" in merge_run
    sweep_issue_run = str(wf["jobs"]["sweep-issues"]["steps"][-1].get("run", ""))
    assert "--wait-for-bump" in sweep_issue_run

    bump_waited = {"called": False}
    monkeypatch.setattr(dr, "_wait_for_bump_version_settle", lambda *a, **kw: bump_waited.__setitem__("called", True))
    monkeypatch.setattr(dr, "resolve_dependabot_issues_parallel", lambda *a, **kw: [])
    assert (
        dr.main(
            [
                "resolve-issue",
                "--repo",
                "pmgraham/datagrunt",
                "--issue",
                "104",
                "--repo-dir",
                str(tmp_path),
                "--wait-for-bump",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert bump_waited["called"] is True


def test_breaking_drops_support_precision_punctuation_cleaning_and_action_subpaths(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dr = _load_resolver_module()
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("USE_VERTEX", raising=False)

    (tmp_path / "pyproject.toml").write_text(
        '[build-system]\nrequires = ["maturin>=1.14.1,<2.0", "custom-build-helper>=1.0.0"]\n'
        '[project]\nname = "datagrunt"\nrequires-python = ">=3.11"\n'
        'dependencies = [\n    "duckdb>=1.5.3",\n]\n'
        '[project.optional-dependencies]\ndev = [\n    "ruff>=0.15.17,<0.18",\n]\n',
        encoding="utf-8",
    )

    # 1. Generic "drop(s) unused ..." must NOT false-positive as drops_support,
    #    while real "drops support for ..." and "drops Python 3.11" still block.
    minor_pip = dr.DependencyUpdate("polars", "1.41.2", "1.42.0", "pip", "minor")
    benign_notes = "perf: drops unused temporary buffer\nfix: drop lock contention in reader"
    benign_rep = dr.detect_breaking_changes(minor_pip, benign_notes, "", tmp_path, use_ai=False)
    assert benign_rep.has_breaking_changes is False

    real_drop_rep = dr.detect_breaking_changes(
        minor_pip, "Drops support for legacy Arrow IPC v1.", "", tmp_path, use_ai=False
    )
    assert real_drop_rep.has_breaking_changes is True
    assert "drops_support" in real_drop_rep.signals

    py_drop_rep = dr.detect_breaking_changes(minor_pip, "Drops Python 3.11.", "", tmp_path, use_ai=False)
    assert py_drop_rep.has_breaking_changes is True
    assert "drops_supported_python_version" in py_drop_rep.signals

    # 2. Trailing prose punctuation & "the <pkg>" wording & [build-system].requires detection
    u_dot = dr.parse_dependency_update("Bump ruff from 0.17.0 to 0.17.7.", "", (), repo_dir=tmp_path)
    assert u_dot.to_version == "0.17.7" and u_dot.ecosystem == "pip"

    u_the = dr.parse_dependency_update(
        "Update the ruff requirement from >=0.15.17,<0.18 to >=0.15.17,<0.19.", "", (), repo_dir=tmp_path
    )
    assert u_the.package == "ruff" and u_the.to_version == ">=0.15.17,<0.19"

    u_build = dr.parse_dependency_update("Bump custom-build-helper from 1.0.0 to 1.1.0", "", (), repo_dir=tmp_path)
    assert u_build.ecosystem == "pip"

    # 3. GitHub Action deterministic issue update supports sub-actions and .github/actions/*/action.yml
    old_sha = "1" * 40
    new_sha = "9" * 40
    wf_dir = tmp_path / ".github" / "workflows"
    act_dir = tmp_path / ".github" / "actions" / "setup"
    wf_dir.mkdir(parents=True)
    act_dir.mkdir(parents=True)
    ci_wf = wf_dir / "ci.yml"
    ci_wf.write_text(f"steps:\n  - uses: github/codeql-action/init@{old_sha} # v3\n", encoding="utf-8")
    comp_act = act_dir / "action.yml"
    comp_act.write_text(f"runs:\n  steps:\n    - uses: github/codeql-action/analyze@{old_sha} # v3\n", encoding="utf-8")

    monkeypatch.setattr(
        dr,
        "run_command",
        lambda cmd, **_kw: (0, json.dumps({"object": {"type": "commit", "sha": new_sha}}), ""),
    )
    ok_sub, _ = dr._apply_deterministic_issue_update(
        tmp_path,
        dr.DependencyUpdate("github/codeql-action", "v3", "v4", "github-actions", "major"),
        repo="pmgraham/datagrunt",
        gh_env={},
    )
    assert ok_sub is True
    assert f"github/codeql-action/init@{new_sha} # v4" in ci_wf.read_text(encoding="utf-8")
    assert f"github/codeql-action/analyze@{new_sha} # v4" in comp_act.read_text(encoding="utf-8")


def test_already_merged_or_closed_items_never_fail_attention_gate_and_dirty_merges_request_rebase(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    base_sha = "a" * 40
    head_sha = "b" * 40

    # 1. Non-open PRs (MERGED/CLOSED) and CLOSED issues must never trigger --fail-on-blocked
    pr_merged = {
        "number": 201,
        "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
        "body": "Patch",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefName": "dependabot/cargo/rust/libc-0.2.191",
        "headRefOid": head_sha,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "comments": [],
        "state": "MERGED",
    }
    pr_closed = {**pr_merged, "number": 202, "state": "CLOSED"}
    issue_closed = {
        "number": 203,
        "title": "Bump libc from 0.2.186 to 0.2.191",
        "body": "Update",
        "author": {"login": "dependabot[bot]"},
        "labels": [],
        "state": "CLOSED",
    }

    def fake_closed_run(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "view"]:
            n = int(argv[3])
            return 0, json.dumps(pr_merged if n == 201 else pr_closed), ""
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/203" in argv[-1]:
            return 0, json.dumps(issue_closed), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_closed_run)
    rc_merge = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--repo-dir",
            str(tmp_path),
            "--prs-json",
            "[201, 202]",
            "--fail-on-blocked",
        ]
    )
    assert rc_merge == 0
    merge_out = json.loads(capsys.readouterr().out)
    assert merge_out[0]["action"] == "merged" and merge_out[0]["merged"] is True
    assert merge_out[1]["action"] == "skipped" and merge_out[1]["closed"] is True

    rc_pr_closed = dr.main(
        [
            "resolve-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "202",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_pr_closed == 0
    capsys.readouterr()

    rc_issue_closed = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "203",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_issue_closed == 0
    capsys.readouterr()

    # 2. DIRTY Dependabot PR inside _approve_and_merge_pr triggers @dependabot rebase once per head_sha
    rebase_calls: list[list[str]] = []

    def fake_dirty_merge(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        rebase_calls.append(list(cmd))
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_dirty_merge)
    _, merged_dirty, _, err_dirty = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        204,
        {
            "author": {"login": "dependabot[bot]"},
            "mergeStateStatus": "DIRTY",
            "headRefOid": head_sha,
            "comments": [],
        },
        "audit",
        gh_env={},
    )
    assert merged_dirty is False
    assert err_dirty is not None and "triggered @dependabot rebase" in err_dirty
    assert any(c[:4] == ["gh", "pr", "comment", "204"] and "@dependabot rebase" in c[-1] for c in rebase_calls)

    # 2nd DIRTY attempt on same headRefOid escalates cleanly
    rebase_calls.clear()
    _, merged_dirty2, _, err_dirty2 = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        204,
        {
            "author": {"login": "dependabot[bot]"},
            "mergeStateStatus": "DIRTY",
            "headRefOid": head_sha,
            "comments": [
                {
                    "author": {"login": "github-actions[bot]"},
                    "body": f"@dependabot rebase\n\n<!-- dependabot-resolver:rebase:head={head_sha} -->",
                }
            ],
        },
        "audit",
        gh_env={},
    )
    assert merged_dirty2 is False
    assert err_dirty2 is not None and "already requested" in err_dirty2
    assert not rebase_calls

    # 3. evaluate-pr on already MERGED PR exits 0 cleanly without diffing
    before_path = tmp_path / "before.json"
    after_path = tmp_path / "after.json"
    before_path.write_text(
        json.dumps(_make_snapshot(dr, label="before", commit_sha=base_sha).to_dict()), encoding="utf-8"
    )
    after_path.write_text(
        json.dumps(_make_snapshot(dr, label="after", commit_sha=base_sha).to_dict()), encoding="utf-8"
    )
    monkeypatch.setattr(dr, "run_command", fake_closed_run)
    rc_eval_merged = dr.main(
        [
            "evaluate-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "201",
            "--before-snapshot",
            str(before_path),
            "--after-snapshot",
            str(after_path),
            "--approve-and-merge",
        ]
    )
    assert rc_eval_merged == 0
    capsys.readouterr()


def test_concurrent_issue_race_recovery_and_approval_gated_pr_run_filtering(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dr = _load_resolver_module()
    monkeypatch.delenv("DEPENDABOT_APP_TOKEN_ACTIVE", raising=False)
    head_sha = "c" * 40

    # 1. Approval-gated GITHUB_TOKEN pull_request run (action_required/waiting) must NOT mask passing workflow_dispatch
    issue_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 820,
        "title": "fix(deps): resolve #210 (duckdb 1.6.0)",
        "body": "Closes #210",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-210",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "pyproject.toml"}],
        "autoMergeRequest": None,
        "labels": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/820",
    }
    required_jobs = [
        {"name": name, "status": "completed", "conclusion": "success"} for name in dr._REQUIRED_RULESET_CHECKS
    ]
    required_jobs.append({"name": "CI gate", "status": "completed", "conclusion": "success"})

    def fake_masked_ci(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "run", "list"]:
            return (
                0,
                json.dumps(
                    [
                        {
                            "databaseId": 9502,
                            "headSha": head_sha,
                            "status": "completed",
                            "conclusion": "action_required",
                            "event": "pull_request",
                            "url": "https://github.com/pmgraham/datagrunt/actions/runs/9502",
                        },
                        {
                            "databaseId": 9501,
                            "headSha": head_sha,
                            "status": "completed",
                            "conclusion": "success",
                            "event": "workflow_dispatch",
                            "url": "https://github.com/pmgraham/datagrunt/actions/runs/9501",
                        },
                    ]
                ),
                "",
            )
        if argv[:2] == ["gh", "api"] and "/actions/runs/9501/jobs" in argv[-1]:
            return 0, json.dumps({"jobs": required_jobs}), ""
        if argv[:2] == ["gh", "api"] and f"/statuses/{head_sha}" in argv[-1]:
            return 0, "{}", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_masked_ci)
    status_ok, _ = dr._inspect_and_sync_issue_pr_ci("pmgraham/datagrunt", 820, issue_pr, gh_env={}, dry_run=False)
    assert status_ok == "pass"

    # 2. Concurrent resolve-issue vs sweep-issues: if another runner created/merged fix/dependabot-issue-211
    #    while snapshots ran, do NOT fail with stale-info git push error
    issue_211 = {
        "number": 211,
        "title": "Bump duckdb from 1.5.3 to 1.6.0",
        "body": "Update duckdb",
        "author": {"login": "dependabot[bot]"},
        "labels": [],
        "state": "OPEN",
    }
    concurrent_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 821,
        "title": "fix(deps): resolve #211 (duckdb 1.6.0)",
        "body": "Closes #211",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-211",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "autoMergeRequest": None,
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/821",
    }
    pr_list_calls = {"n": 0}
    race_gh_calls: list[list[str]] = []

    def fake_concurrent_issue(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["diff", "--name-only"]:
                return 0, "pyproject.toml\n", ""
            if argv[1:3] == ["ls-files", "--others"]:
                return 0, "", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            if argv[1:2] == ["push"]:
                raise AssertionError("Must not force-push when concurrent PR already exists")
            if argv[1] == "rev-parse":
                return 0, head_sha, ""
            return 0, "", ""
        race_gh_calls.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            pr_list_calls["n"] += 1
            # Initial discovery sees no PR; pre-push check sees PR opened by parallel runner!
            return 0, "[]" if pr_list_calls["n"] == 1 else json.dumps([concurrent_pr]), ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(issue_211), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Updated duckdb"))
    monkeypatch.setattr(dr, "capture_snapshot", lambda wt, label, **kw: _make_snapshot(dr, label=label))
    monkeypatch.setattr(dr, "run_command", fake_concurrent_issue)

    race_res = dr.resolve_dependabot_issues_parallel("pmgraham/datagrunt", [211], tmp_path, max_workers=1)[0]
    assert race_res.action == "linked"
    assert race_res.details.get("linked_pr") == 821
    assert any(c[:4] == ["gh", "pr", "merge", "821"] and "--auto" in c for c in race_gh_calls)


def test_cargo_ecosystem_prose_disambiguation_versionless_pr_match_and_workflow_wait_for_bump(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()

    # 1. Cargo crate whose issue body mentions prose "requirements" must resolve to "cargo", not "pip"
    cargo_issue = dr.parse_dependency_update(
        "Bump regex from 1.13.1 to 1.13.2",
        "Updates regex to satisfy security requirements.",
        (),
        repo_dir=ROOT,
    )
    assert cargo_issue.ecosystem == "cargo" and cargo_issue.package == "regex"

    # 2. Versionless issue must NOT match historical MERGED PRs by package name alone
    versionless = dr.DependencyUpdate("regex", "", "", "cargo", "unknown")
    old_merged = {
        "number": 553,
        "title": "chore(deps): bump regex from 1.13.1 to 1.13.2 in /rust",
        "body": "Bumps regex.",
        "author": {"login": "app/dependabot"},
        "state": "MERGED",
    }
    assert dr._find_matching_dependabot_pr(999, versionless, [old_merged]) is None

    # 3. _cmd_ai_review isolates stdout so stray print calls inside SDK never corrupt JSON output
    async def noisy_review(*_a, **_kw):
        print("SDK telemetry noise on stdout")
        return {"has_breaking_changes": False, "confidence": "high"}, "gemini-helium"

    monkeypatch.setattr(dr, "_run_ai_breaking_change_review_inproc", noisy_review)
    monkeypatch.setattr(
        dr.sys,
        "stdin",
        type(
            "FakeStdin",
            (),
            {
                "read": staticmethod(
                    lambda: json.dumps(
                        {
                            "update": {
                                "package": "duckdb",
                                "from_version": "1.5.3",
                                "to_version": "2.0.0",
                                "ecosystem": "pip",
                                "bump_type": "major",
                            },
                            "pr_body": "",
                            "diff_text": "",
                            "repo_dir": str(ROOT),
                        }
                    )
                )
            },
        )(),
    )
    rc_ai = dr.main(["_ai-review"])
    assert rc_ai == 0
    captured_ai = capsys.readouterr()
    parsed_ai = json.loads(captured_ai.out)
    assert parsed_ai["verdict"]["has_breaking_changes"] is False
    assert "SDK telemetry noise" in captured_ai.err

    # 4. Workflow resolve-issue job synchronizes with Bump Version via --wait-for-bump
    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    resolve_issue_run = str(wf["jobs"]["resolve-issue"]["steps"][-1].get("run", ""))
    assert "--wait-for-bump" in resolve_issue_run


def test_codeql_check_does_not_mask_issue_ci_and_post_push_dirty_and_closed_pr_races(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    monkeypatch.delenv("DEPENDABOT_APP_TOKEN_ACTIVE", raising=False)
    monkeypatch.setattr(dr.time, "sleep", lambda _s: None)
    monkeypatch.setattr(dr, "_ISSUE_PR_CI_WAIT_SECONDS", 0.01)
    base_sha = "a" * 40
    head_sha = "b" * 40

    issue_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 830,
        "title": "fix(deps): resolve #220 (duckdb 1.6.0)",
        "body": "Closes #220",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-220",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "pyproject.toml"}],
        "autoMergeRequest": None,
        "labels": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/830",
    }
    required_jobs = [
        {"name": name, "status": "completed", "conclusion": "success"} for name in dr._REQUIRED_RULESET_CHECKS
    ]
    required_jobs.append({"name": "CI gate", "status": "completed", "conclusion": "success"})

    # 1. CodeQL passing alone must NOT short-circuit _inspect_and_sync_issue_pr_ci:
    #    (a) failing workflow_dispatch ci.yml must still fail loudly;
    def fake_codeql_plus_ci_fail(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CodeQL", "state": "SUCCESS", "bucket": "pass"}]), ""
        if argv[:3] == ["gh", "run", "list"]:
            return (
                0,
                json.dumps(
                    [
                        {
                            "databaseId": 9601,
                            "headSha": head_sha,
                            "status": "completed",
                            "conclusion": "failure",
                            "event": "workflow_dispatch",
                            "url": "https://github.com/pmgraham/datagrunt/actions/runs/9601",
                        }
                    ]
                ),
                "",
            )
        if argv[:2] == ["gh", "api"] and "/actions/runs/9601/jobs" in argv[-1]:
            return 0, json.dumps({"jobs": [{"name": "cargo + pytest (both backends)", "conclusion": "failure"}]}), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_codeql_plus_ci_fail)
    st_fail, det_fail = dr._inspect_and_sync_issue_pr_ci("pmgraham/datagrunt", 830, issue_pr, gh_env={}, dry_run=False)
    assert st_fail == "fail"
    assert "cargo + pytest" in det_fail

    #    (b) passing workflow_dispatch ci.yml + CodeQL passing must still publish the 6 ruleset commit statuses;
    sync_calls: list[list[str]] = []

    def fake_codeql_plus_ci_pass(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        sync_calls.append(argv)
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CodeQL", "state": "SUCCESS", "bucket": "pass"}]), ""
        if argv[:3] == ["gh", "run", "list"]:
            return (
                0,
                json.dumps(
                    [
                        {
                            "databaseId": 9602,
                            "headSha": head_sha,
                            "status": "completed",
                            "conclusion": "success",
                            "event": "workflow_dispatch",
                            "url": "https://github.com/pmgraham/datagrunt/actions/runs/9602",
                        }
                    ]
                ),
                "",
            )
        if argv[:2] == ["gh", "api"] and "/actions/runs/9602/jobs" in argv[-1]:
            return 0, json.dumps({"jobs": required_jobs}), ""
        if argv[:2] == ["gh", "api"] and f"/statuses/{head_sha}" in argv[-1]:
            return 0, "{}", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_codeql_plus_ci_pass)
    st_pass, _ = dr._inspect_and_sync_issue_pr_ci("pmgraham/datagrunt", 830, issue_pr, gh_env={}, dry_run=False)
    assert st_pass == "pass"
    posted = [c for c in sync_calls if c[:2] == ["gh", "api"] and f"/statuses/{head_sha}" in c[-1]]
    assert len(posted) == len(dr._REQUIRED_RULESET_CHECKS)

    #    (c) orphaned fix/dependabot-issue-* PR with CodeQL passing and 0 ci.yml runs must still signal missing ci.yml;
    def fake_codeql_orphan(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CodeQL", "state": "SUCCESS", "bucket": "pass"}]), ""
        if argv[:3] == ["gh", "run", "list"]:
            return 0, "[]", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_codeql_orphan)
    st_orph, det_orph = dr._inspect_and_sync_issue_pr_ci("pmgraham/datagrunt", 830, issue_pr, gh_env={}, dry_run=False)
    assert st_orph == "pending"
    assert det_orph.startswith("No ci.yml run found for commit ")

    # 2. Transient DIRTY/UNKNOWN mergeStateStatus immediately after pushing refreshed issue PR must settle cleanly
    issue_221 = {
        "number": 221,
        "title": "Bump duckdb from 1.5.3 to 1.6.0",
        "body": "Update duckdb",
        "author": {"login": "dependabot[bot]"},
        "labels": [],
        "state": "OPEN",
    }
    dirty_pr_221 = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 831,
        "title": "fix(deps): resolve #221 (duckdb 1.6.0)",
        "body": "Closes #221",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-221",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "DIRTY",
        "files": [{"path": "pyproject.toml"}],
        "autoMergeRequest": None,
        "labels": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/831",
    }
    post_push_views = {"n": 0}
    calls_221: list[list[str]] = []

    def fake_settle_issue(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["diff", "--name-only"]:
                return 0, "pyproject.toml\n", ""
            if argv[1:3] == ["ls-files", "--others"]:
                return 0, "", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            if argv[1:2] == ["rev-parse"]:
                return 0, base_sha, ""
            return 0, "", ""
        calls_221.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([dirty_pr_221]), ""
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/comments"):
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(issue_221), ""
        if argv[:3] == ["gh", "pr", "view"]:
            post_push_views["n"] += 1
            # First view right after force-push still reports stale DIRTY; 2nd settles to BLOCKED
            state_val = "DIRTY" if post_push_views["n"] == 1 else "BLOCKED"
            return 0, json.dumps({**dirty_pr_221, "mergeStateStatus": state_val}), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "pr", "merge"]:
            return (0, "auto-merge enabled", "") if "--auto" in argv else (1, "", "Required status checks")
        return 0, "", ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "Updated duckdb"))
    monkeypatch.setattr(
        dr, "capture_snapshot", lambda wt, label, **kw: _make_snapshot(dr, label=label, commit_sha=base_sha)
    )
    monkeypatch.setattr(dr, "run_command", fake_settle_issue)
    rc_221 = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "221",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_221 == 0
    out_221 = json.loads(capsys.readouterr().out)
    assert out_221[0]["action"] == "verified"
    assert out_221[0]["details"].get("auto_merge") is True
    assert not any(c[:4] == ["gh", "issue", "edit"] and "--add-label" in c for c in calls_221)

    #    (b) Newly created PR with CodeQL passing still dispatches ci.yml
    calls_222: list[list[str]] = []
    issue_222 = {**issue_221, "number": 222}

    def fake_new_pr_codeql(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["diff", "--name-only"]:
                return 0, "pyproject.toml\n", ""
            if argv[1:3] == ["ls-files", "--others"]:
                return 0, "", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            if argv[1:2] == ["rev-parse"]:
                return 0, base_sha, ""
            return 0, "", ""
        calls_222.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(issue_222), ""
        if argv[:3] == ["gh", "pr", "create"]:
            return 0, "https://github.com/pmgraham/datagrunt/pull/835", ""
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({**dirty_pr_221, "number": 835, "mergeStateStatus": "BLOCKED"}), ""
        if argv[:3] == ["gh", "pr", "checks"]:
            return 0, json.dumps([{"name": "CodeQL", "state": "SUCCESS", "bucket": "pass"}]), ""
        if argv[:3] == ["gh", "run", "list"]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "pr", "merge"]:
            return (0, "auto-merge enabled", "") if "--auto" in argv else (1, "", "Required status checks")
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_new_pr_codeql)
    rc_222 = dr.main(
        [
            "resolve-issue",
            "--repo",
            "pmgraham/datagrunt",
            "--issue",
            "222",
            "--repo-dir",
            str(tmp_path),
            "--fail-on-blocked",
        ]
    )
    assert rc_222 == 0
    capsys.readouterr()
    assert any(c[:3] == ["gh", "workflow", "run"] for c in calls_222)

    # 3. PR closed without merging inside merge_lock returns skipped (closed=True) without blocking
    pr_832 = {
        "number": 832,
        "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
        "body": "Patch",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefName": "dependabot/cargo/rust/libc-0.2.191",
        "headRefOid": head_sha,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }
    views_832 = {"n": 0}
    calls_832: list[list[str]] = []

    def fake_832_closed(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:3] == ["rev-parse", "refs/remotes/origin/main"] or argv[1:3] == ["rev-parse", "origin/main"]:
                return 0, base_sha, ""
            if len(argv) >= 3 and argv[1] == "rev-parse" and argv[2].startswith("refs/remotes/origin/dg-pr-"):
                return 0, head_sha, ""
            if argv[1:2] == ["diff"]:
                return (0, "rust/Cargo.lock\x00", "") if "--name-only" in argv else (0, "+patch\n", "")
            return 0, "", ""
        calls_832.append(argv)
        if argv[:3] == ["gh", "pr", "view"]:
            views_832["n"] += 1
            return 0, json.dumps({**pr_832, "state": "OPEN" if views_832["n"] == 1 else "CLOSED"}), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda *a, **kw: (True, ""))
    monkeypatch.setattr(dr, "run_command", fake_832_closed)
    res_832 = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [832], tmp_path, max_workers=1)[0]
    assert res_832.action == "skipped" and res_832.closed is True and res_832.merged is False
    assert not any(c[:3] in (["gh", "pr", "review"], ["gh", "pr", "merge"]) for c in calls_832)

    # 4. --auto already-enabled, transient mergeability retry & github-actions workflows permission error handling
    monkeypatch.setattr(dr, "_wait_for_pr_checks", lambda *a, **kw: (False, "Timed out waiting for CI checks: CI gate"))
    monkeypatch.setattr(
        dr,
        "run_command",
        lambda cmd, **_kw: (
            (1, "", "Auto merge is already enabled on this pull request")
            if cmd[:3] == ["gh", "pr", "merge"]
            else (0, json.dumps({"state": "OPEN", "headRefOid": head_sha}), "")
        ),
    )
    _, merged_ae, _, err_ae = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        833,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "BLOCKED", "headRefOid": head_sha, "comments": []},
        "audit",
        gh_env={},
        allow_auto_merge=True,
    )
    assert merged_ae is False and err_ae == dr._AUTO_MERGE_ARMED_SENTINEL

    calc_attempts = {"n": 0}

    def fake_calc_retry(cmd, **_kw: object) -> tuple[int, str, str]:
        if cmd[:3] == ["gh", "pr", "merge"]:
            calc_attempts["n"] += 1
            if calc_attempts["n"] == 1:
                return 1, "", "Pull request mergeability is still being calculated"
            return 0, "auto-merge enabled", ""
        return 0, json.dumps({"state": "OPEN", "headRefOid": head_sha}), ""

    monkeypatch.setattr(dr, "run_command", fake_calc_retry)
    _, merged_calc, _, err_calc = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        835,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "BLOCKED", "headRefOid": head_sha, "comments": []},
        "audit",
        gh_env={},
        allow_auto_merge=True,
    )
    assert merged_calc is False and err_calc == dr._AUTO_MERGE_ARMED_SENTINEL and calc_attempts["n"] == 2

    monkeypatch.setattr(
        dr,
        "run_command",
        lambda cmd, **_kw: (
            (1, "", "refusing to allow integration to update workflow `.github/workflows/ci.yml` without workflows")
            if cmd[:3] == ["gh", "pr", "merge"]
            else (0, json.dumps({"state": "OPEN", "headRefOid": head_sha}), "")
        ),
    )
    _, merged_wf, _, err_wf = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        834,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "BLOCKED", "headRefOid": head_sha, "comments": []},
        "audit",
        gh_env={},
        ecosystem="github-actions",
        allow_auto_merge=True,
    )
    assert merged_wf is False and err_wf is not None and "workflows' permission" in err_wf


def test_edge_cases_issue_pr_refresh_mergeability_rebase_matching_and_py_drop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    base_sha = "a" * 40
    old_head = "b" * 40
    new_head = "c" * 40

    # 1a. Stale head refreshed inside merge_lock -> new head fails CI -> PR MUST be labeled
    issue_301 = {
        "number": 301,
        "title": "Bump duckdb to 1.6.0",
        "body": "pip update",
        "user": {"login": "dependabot[bot]"},
        "labels": [],
        "state": "OPEN",
    }
    pr_301_old = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 901,
        "title": "fix(deps): resolve #301 (duckdb 1.6.0)",
        "body": "Closes #301",
        "author": {"login": "github-actions[bot]"},
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/901",
        "headRefName": "fix/dependabot-issue-301",
        "headRefOid": old_head,
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "labels": [],
        "autoMergeRequest": None,
        "files": [{"path": "pyproject.toml"}],
    }
    pr_301_new_fail = {**pr_301_old, "headRefOid": new_head, "comments": []}
    ci_calls_301 = {"n": 0}
    gh_calls_301: list[list[str]] = []

    def fake_inspect_301(_repo: str, _pr: int, pr_meta: dict[str, object], **_kw: object) -> tuple[str, str]:
        ci_calls_301["n"] += 1
        if ci_calls_301["n"] == 1:
            return "pass", "old head passed"
        assert pr_meta.get("headRefOid") == new_head
        return "fail", "new head failed"

    def fake_run_301(cmd, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        gh_calls_301.append(argv)
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/issues/301"):
            return 0, json.dumps(issue_301), ""
        if argv[:2] == ["gh", "api"] and "/comments" in argv[-1]:
            return 0, "[]", ""
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(pr_301_new_fail), ""
        return 0, "", ""

    monkeypatch.setattr(dr, "_inspect_and_sync_issue_pr_ci", fake_inspect_301)
    monkeypatch.setattr(dr, "run_command", fake_run_301)
    res_301 = dr._evaluate_and_resolve_single_issue(
        "pmgraham/datagrunt",
        301,
        tmp_path,
        [pr_301_old],
        dry_run=False,
        use_ai=False,
        merge_lock=threading.Lock(),
        gh_env={},
    )
    assert res_301.action == "blocked"
    assert any(c[:4] == ["gh", "pr", "edit", "901"] and "--add-label" in c for c in gh_calls_301)

    # 1b. Stale head refreshed inside merge_lock -> new head pending without ci.yml run -> uses new_head marker
    old_dispatch_marker = dr._issue_blocked_marker(old_head, reason_tag="ci-dispatch")
    new_dispatch_marker = dr._issue_blocked_marker(new_head, reason_tag="ci-dispatch")
    ci_calls_302 = {"n": 0}
    gh_calls_302: list[list[str]] = []
    pr_302_new = {
        **pr_301_old,
        "number": 902,
        "headRefName": "fix/dependabot-issue-302",
        "headRefOid": new_head,
        "autoMergeRequest": {"enabledAt": "2026-12-19T00:00:00Z"},
        "comments": [],
    }
    issue_302 = {**issue_301, "number": 302}
    pr_302_old = {
        **pr_301_old,
        "number": 902,
        "headRefName": "fix/dependabot-issue-302",
        "headRefOid": old_head,
        "autoMergeRequest": None,
    }

    def fake_inspect_302(_repo: str, _pr: int, pr_meta: dict[str, object], **_kw: object) -> tuple[str, str]:
        ci_calls_302["n"] += 1
        if ci_calls_302["n"] == 1:
            return "pass", "old head passed"
        return "pending", f"No ci.yml run found for commit {pr_meta.get('headRefOid')}"

    def fake_run_302(cmd, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        gh_calls_302.append(argv)
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/issues/302"):
            return 0, json.dumps(issue_302), ""
        if argv[:2] == ["gh", "api"] and "/comments" in argv[-1]:
            return 0, json.dumps([{"body": f"Dispatched.\n\n{old_dispatch_marker}"}]), ""
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(pr_302_new), ""
        return 0, "", ""

    monkeypatch.delenv("DEPENDABOT_APP_TOKEN_ACTIVE", raising=False)
    monkeypatch.setattr(dr, "_inspect_and_sync_issue_pr_ci", fake_inspect_302)
    monkeypatch.setattr(dr, "run_command", fake_run_302)
    res_302 = dr._evaluate_and_resolve_single_issue(
        "pmgraham/datagrunt",
        302,
        tmp_path,
        [pr_302_old],
        dry_run=False,
        use_ai=False,
        merge_lock=threading.Lock(),
        gh_env={},
    )
    assert res_302.action == "linked"
    assert any(c[:4] == ["gh", "workflow", "run", "ci.yml"] for c in gh_calls_302)
    assert any(c[:3] == ["gh", "issue", "comment"] and new_dispatch_marker in c[-1] for c in gh_calls_302)
    assert not any(c[:3] == ["gh", "pr", "merge"] for c in gh_calls_302)

    # 2. Immediate squash-merge retries transient mergeability calculation even when ci_verified=False
    monkeypatch.setattr(dr.time, "sleep", lambda *_a, **_kw: None)
    monkeypatch.setattr(dr, "_wait_for_pr_checks", lambda *a, **kw: (True, "All checks passing"))
    imm_attempts = {"n": 0}

    def fake_imm_retry(cmd, **_kw: object) -> tuple[int, str, str]:
        if cmd[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": new_head, "labels": []}), ""
        if cmd[:3] == ["gh", "pr", "merge"]:
            imm_attempts["n"] += 1
            if imm_attempts["n"] == 1:
                return 1, "", "Pull request mergeability is still being calculated, please try again"
            return 0, "merged", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_imm_retry)
    _, merged_imm, _, err_imm = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        903,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "UNKNOWN", "headRefOid": new_head, "comments": []},
        "audit",
        gh_env={},
    )
    assert merged_imm is True and err_imm is None and imm_attempts["n"] == 2

    # 3. Failed `gh pr comment` for `@dependabot rebase` must NOT claim rebased=True or silence errors
    monkeypatch.setattr(dr, "run_command", lambda *_a, **_kw: (1, "", "HTTP 502 Bad Gateway"))
    rebase_msg = dr._request_dependabot_rebase_once(
        "pmgraham/datagrunt", 904, new_head, (), "PR has merge conflicts", gh_env={}
    )
    assert "triggered @dependabot rebase" not in rebase_msg
    assert "failed to post @dependabot rebase comment" in rebase_msg

    pr_905 = {
        "number": 905,
        "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
        "body": "Patch",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefName": "dependabot/cargo/rust/libc-0.2.191",
        "headRefOid": new_head,
        "mergeStateStatus": "DIRTY",
        "files": [{"path": "rust/Cargo.lock"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }

    def fake_905(cmd, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(pr_905), ""
        if argv[:3] == ["gh", "pr", "comment"]:
            return 1, "", "HTTP 502"
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_905)
    monkeypatch.setattr(
        dr,
        "_verify_pr_against_base",
        lambda **_kw: (None, None, None, None, "Trial merge failed (conflict)"),
    )
    res_905 = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [905], tmp_path, max_workers=1)[0]
    assert res_905.action == "blocked" and not res_905.details.get("rebased")
    assert res_905.details.get("deferred") is True
    assert dr._is_blocking_attention_result(res_905) is False

    snap_dir = tmp_path / "snaps"
    snap_dir.mkdir()
    (snap_dir / "result-905.json").write_text(
        json.dumps(
            {
                "kind": "pr",
                "number": 905,
                "action": "blocked",
                "approved": False,
                "merged": False,
                "closed": False,
                "summary": "Trial merge failed (conflict)",
                "details": {
                    "pr_head_sha": new_head,
                    "base_commit_sha": base_sha,
                    "needs_rebase": True,
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(dr, "_fetch_base_ref", lambda *_a, **_kw: (True, base_sha))
    rc_merge_905 = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--prs-json",
            "[905]",
            "--repo-dir",
            str(tmp_path),
            "--snapshot-dir",
            str(snap_dir),
            "--fail-on-blocked",
        ]
    )
    assert rc_merge_905 == 0

    # 4. Upstream <details> release notes and cross-ecosystem PRs must NOT falsely match issues
    nested_body = (
        "Bumps regex from 1.13.1 to 1.13.2.\n"
        "<details><summary>Release notes</summary>\n"
        "<details><summary>1.13.2</summary>Fixes #42 upstream</details>\n"
        "Also addresses (#42)\n"
        "</details>\n"
    )
    unrelated_pr = {
        "number": 906,
        "title": "chore(deps): bump regex from 1.13.1 to 1.13.2 in /rust",
        "body": nested_body,
        "author": {"login": "dependabot[bot]"},
        "state": "MERGED",
        "files": [{"path": "rust/Cargo.lock"}],
    }
    issue_42_upd = dr.DependencyUpdate("pillow", "13.0.0", "13.1.0", "pip", "minor")
    assert dr._find_matching_dependabot_pr(42, issue_42_upd, [unrelated_pr]) is None

    pip_maturin_pr = {
        "number": 907,
        "title": "chore(deps): bump maturin from 1.14.1 to 1.15.0",
        "body": "pip update",
        "author": {"login": "dependabot[bot]"},
        "state": "MERGED",
        "files": [{"path": "pyproject.toml"}],
    }
    cargo_maturin_upd = dr.DependencyUpdate("maturin", "1.14.1", "1.15.0", "cargo", "minor")
    assert dr._find_matching_dependabot_pr(43, cargo_maturin_upd, [pip_maturin_pr]) is None

    # 5. Past-tense "Dropped support for Python 3.11" / "Dropped Python 3.11 support" are hard failures
    (tmp_path / "pyproject.toml").write_text('[project]\nrequires-python = ">=3.11"\n', encoding="utf-8")
    upd_py = dr.DependencyUpdate("duckdb", "1.5.3", "1.6.0", "pip", "minor")
    for text in ("Dropped support for Python 3.11.", "Dropped Python 3.11 support."):
        rep = dr.detect_breaking_changes(upd_py, text, "", tmp_path, use_ai=False)
        assert rep.has_breaking_changes is True
        assert "drops_supported_python_version" in rep.signals

    ok_drop = dr.detect_breaking_changes(upd_py, "Dropped support for Python 3.10.", "", tmp_path, use_ai=False)
    assert "drops_supported_python_version" not in ok_drop.signals


def test_issue_577_safety_toctou_races_and_deterministic_updates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    base_sha = "a" * 40
    head_sha = "b" * 40
    other_sha = "c" * 40

    # 1. Cross-ecosystem PR touching both pyproject.toml and a workflow MUST still run _check_workflow_files
    cross_diff = (
        "diff --git a/pyproject.toml b/pyproject.toml\n"
        '+"mypy>=1.14,<2.6"\n'
        "diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml\n"
        "+++ b/.github/workflows/ci.yml\n"
        "+      - uses: evil/pwn@main\n"
    )
    cross_upd = dr.parse_dependency_update(
        "chore(deps): mixed update",
        "",
        ["pyproject.toml", ".github/workflows/ci.yml"],
        repo_dir=tmp_path,
    )
    assert cross_upd.ecosystem == "unknown"
    cross_rep = dr.detect_breaking_changes(cross_upd, "", cross_diff, tmp_path, use_ai=False)
    assert cross_rep.has_breaking_changes is True
    assert any("unpinned" in r.lower() or "allowlist" in r.lower() for r in cross_rep.reasons)

    # 2. _verify_pr_against_base rejects trial-merged diff violating containment
    def fake_bad_diff(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:2] == ["git", "diff"] and argv[-1] == "HEAD":
            return 0, "diff --git a/src/datagrunt/evil.py b/src/datagrunt/evil.py\n+x = 1\n", ""
        if argv[:3] == ["git", "rev-parse", "refs/remotes/origin/main"]:
            return 0, base_sha, ""
        return 0, head_sha, ""

    monkeypatch.setattr(dr, "_create_isolated_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_remove_worktree", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "_trial_merge_pr_head", lambda *a, **kw: (True, ""))
    monkeypatch.setattr(dr, "_fetch_base_ref", lambda *a, **kw: (True, base_sha))
    monkeypatch.setattr(dr, "_fetch_pr_head_ref", lambda *a, **kw: ("refs/remotes/origin/dg-pr-1", head_sha))
    monkeypatch.setattr(dr, "_cleanup_ref", lambda *a, **kw: None)
    monkeypatch.setattr(dr, "run_command", fake_bad_diff)
    monkeypatch.setattr(dr, "capture_snapshot", lambda *a, **kw: _make_snapshot(dr, label="after"))
    pip_upd = dr.DependencyUpdate("duckdb", "1.5.0", "1.6.0", "pip", "minor")
    _, _, _, _, prep_err = dr._verify_pr_against_base(
        repo_dir=tmp_path,
        pr_number=1,
        base_ref="main",
        update=pip_upd,
        body="",
        use_ai=False,
        gh_env={},
    )
    assert prep_err is not None and "containment" in prep_err.lower()

    # 3. _query_pr_checks treats transient 502/rate-limit as pending; _approve_and_merge_pr pins --match-head-commit
    #    and refuses --auto merge when timeout came from transient check query error
    monkeypatch.setattr(dr, "run_command", lambda *a, **kw: (1, "", "HTTP 502 Bad Gateway"))
    st_502, det_502 = dr._check_pr_ci_status("pmgraham/datagrunt", 10, gh_env={})
    assert st_502 == "pending" and "transient" in det_502.lower()

    merge_cmds: list[list[str]] = []

    def fake_merge_pin(cmd, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": head_sha, "labels": []}), ""
        if argv[:3] == ["gh", "pr", "merge"]:
            merge_cmds.append(argv)
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_merge_pin)
    monkeypatch.setattr(dr, "_wait_for_pr_checks", lambda *a, **kw: (True, "ok"))
    _, merged_pin, _, _ = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        10,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": head_sha},
        "audit",
        gh_env={},
    )
    assert merged_pin is True
    assert merge_cmds and "--match-head-commit" in merge_cmds[0] and head_sha in merge_cmds[0]

    merge_cmds.clear()
    monkeypatch.setattr(
        dr,
        "_wait_for_pr_checks",
        lambda *a, **kw: (False, "Timed out waiting for CI checks: Transient gh pr checks error: HTTP 502"),
    )
    _, merged_tr, _, err_tr = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        10,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": head_sha},
        "audit",
        gh_env={},
        allow_auto_merge=True,
    )
    assert merged_tr is False and err_tr != dr._AUTO_MERGE_ARMED_SENTINEL and not merge_cmds

    # 4. Head-scoped breaking=1 marker on workflow-permission block & deadline deferral on retry
    wf_pr = {
        "number": 77,
        "title": "chore(deps): bump actions/checkout from 4 to 5",
        "body": "",
        "author": {"login": "dependabot[bot]"},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefOid": head_sha,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": ".github/workflows/ci.yml"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }
    posted_comments: list[str] = []

    def fake_wf_perm_block(cmd, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(wf_pr), ""
        if argv[:3] == ["gh", "pr", "comment"]:
            posted_comments.append(argv[argv.index("--body") + 1])
            return 0, "", ""
        if argv[:3] == ["gh", "pr", "edit"]:
            raise AssertionError("workflow-permission block must not add blocked label")
        return 0, "", ""

    monkeypatch.setattr(dr, "_fetch_base_ref", lambda *a, **kw: (True, base_sha))
    monkeypatch.setattr(
        dr,
        "_verify_pr_against_base",
        lambda **kw: (
            _make_snapshot(dr, label="before", commit_sha=base_sha),
            _make_snapshot(dr, label="after", commit_sha=base_sha),
            dr.compare_before_after_snapshots(
                _make_snapshot(dr, label="before", commit_sha=base_sha),
                _make_snapshot(dr, label="after", commit_sha=base_sha),
            ),
            dr.BreakingChangeReport(False, "high", (), (), False, None),
            None,
        ),
    )
    monkeypatch.setattr(
        dr,
        "_approve_and_merge_pr",
        lambda *a, **kw: (
            True,
            False,
            None,
            "GitHub Actions token lacks 'workflows' permission to merge .github/workflows/ updates;",
        ),
    )
    monkeypatch.setattr(dr, "run_command", fake_wf_perm_block)
    res_wf = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [77], tmp_path, max_workers=1)[0]
    assert res_wf.action == "blocked"
    assert any(dr._blocked_marker(head_sha, workflows_perm=True) in c for c in posted_comments)
    wf_pr_blocked = {
        "headRefOid": head_sha,
        "labels": [],
        "comments": [{"author": {"login": "github-actions[bot]"}, "body": c} for c in posted_comments],
    }
    monkeypatch.delenv("DEPENDABOT_APP_TOKEN_ACTIVE", raising=False)
    assert dr._is_pr_already_blocked(wf_pr_blocked, base_sha=base_sha) is True
    monkeypatch.setenv("DEPENDABOT_APP_TOKEN_ACTIVE", "true")
    assert dr._is_pr_already_blocked(wf_pr_blocked, base_sha=base_sha) is False
    monkeypatch.delenv("DEPENDABOT_APP_TOKEN_ACTIVE", raising=False)

    # _cmd_evaluate_pr defers on expected SHA mismatch
    before_path = tmp_path / "b.json"
    after_path = tmp_path / "a.json"
    before_path.write_text(json.dumps(_make_snapshot(dr, label="before", commit_sha=base_sha).to_dict()))
    after_path.write_text(json.dumps(_make_snapshot(dr, label="after", commit_sha=base_sha).to_dict()))
    out_eval = tmp_path / "eval.json"
    rc_stale = dr._cmd_evaluate_pr(
        dr.argparse.Namespace(
            repo="pmgraham/datagrunt",
            pr=77,
            repo_dir=str(tmp_path),
            before_snapshot=str(before_path),
            after_snapshot=str(after_path),
            skip_smoke=False,
            use_ai=False,
            approve_and_merge=True,
            dry_run=False,
            out_json=str(out_eval),
            breaking_report_json="",
            expected_head_sha=other_sha,
            expected_base_sha=base_sha,
            quiet=True,
        )
    )
    assert rc_stale == 1
    assert json.loads(out_eval.read_text())["details"].get("deferred") is True

    # Failed _fetch_base_ref inside merge_lock defers instead of merging
    monkeypatch.setattr(dr, "_fetch_base_ref", lambda *a, **kw: (False, "origin/main"))
    monkeypatch.setattr(dr, "_approve_and_merge_pr", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("no merge")))
    res_defer = dr.resolve_dependabot_prs_parallel("pmgraham/datagrunt", [77], tmp_path, max_workers=1)[0]
    assert res_defer.details.get("deferred") is True

    # 5. _classify_bump takes max severity across multi-clause specs
    assert dr._classify_bump(">=1.14,<2.5", ">=2.0,<2.6") == "major"
    assert dr._classify_bump(">=1.14,<2.5", ">=1.14,<2.6") == "minor"

    # 6. _check_pillow_spec and _check_datagrunt_manifest_invariants ignore extras and env markers
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nrequires-python = ">=3.11"\n'
        "dependencies = [\"Pillow[webp]>=13.0.0; python_version < '3.16'\", "
        "\"duckdb>=1.5.0; python_version < '3.16'\"]\n",
        encoding="utf-8",
    )
    mf_fail, _ = dr._check_datagrunt_manifest_invariants(
        tmp_path, "    \"Pillow[webp]>=13.0.0; python_version < '3.16'\",\n", "pip"
    )
    assert mf_fail == []
    bad_fail, _ = dr._check_datagrunt_manifest_invariants(tmp_path, '    "Pillow[webp]>=12.0.0",\n', "pip")
    assert bad_fail

    # Retry deadline defers instead of launching a second full verification pass
    fetch_calls = {"n": 0}

    def fake_moved_base(*a, **kw) -> tuple[bool, str]:
        fetch_calls["n"] += 1
        return True, other_sha

    monkeypatch.setattr(dr, "_fetch_base_ref", fake_moved_base)
    res_budget = dr.resolve_dependabot_prs_parallel(
        "pmgraham/datagrunt",
        [77],
        tmp_path,
        max_workers=1,
        deadline_monotonic=0.0,
    )[0]
    assert res_budget.details.get("deferred") is True
    assert fetch_calls["n"] == 1

    # _cmd_merge_prs refuses fast-path reuse when meta.json omits pr_head_sha
    snap_root = tmp_path / "merge-snaps"
    (snap_root / "pr-77").mkdir(parents=True)
    (snap_root / "pr-77" / "after.json").write_text(
        json.dumps(_make_snapshot(dr, label="after", commit_sha=base_sha).to_dict())
    )
    (snap_root / "pr-77" / "meta.json").write_text(json.dumps({"base_commit_sha": base_sha}))
    base_json = tmp_path / "baseline.json"
    base_json.write_text(json.dumps(_make_snapshot(dr, label="before", commit_sha=base_sha).to_dict()))
    monkeypatch.setattr(dr, "_fetch_base_ref", lambda *a, **kw: (True, base_sha))
    monkeypatch.setattr(
        dr,
        "_cmd_evaluate_pr",
        lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("must not fast-path without pr_head_sha")),
    )
    fallback_called = {"n": 0}
    monkeypatch.setattr(
        dr,
        "resolve_dependabot_prs_parallel",
        lambda *a, **kw: (
            fallback_called.__setitem__("n", fallback_called["n"] + 1)
            or [dr.ResolutionResult("pr", 77, "blocked", False, False, False, "deferred", {"deferred": True})]
        ),
    )
    rc_mp = dr.main(
        [
            "merge-prs",
            "--repo",
            "pmgraham/datagrunt",
            "--prs-json",
            "[77]",
            "--repo-dir",
            str(tmp_path),
            "--snapshot-dir",
            str(snap_root),
            "--baseline-snapshot",
            str(base_json),
        ]
    )
    assert rc_mp == 0 and fallback_called["n"] == 1

    # 7. _iter_dropped_python_versions handles multi-version lists, alt phrasing, and negation
    assert "3.11" in dr._iter_dropped_python_versions("Drops support for Python 3.9, 3.10, and 3.11.")
    assert "3.11" in dr._iter_dropped_python_versions("Python 3.10 and 3.11 are no longer supported.")
    assert "3.11" in dr._iter_dropped_python_versions("No longer supports Python 3.11.")
    assert "3.11" in dr._iter_dropped_python_versions("Removes support for Python 3.11.")
    assert dr._iter_dropped_python_versions("We have not dropped support for Python 3.11.") == []

    # 8. _prioritize_diff_for_ai puts Cargo.toml ahead of oversized Cargo.lock
    huge_lock = "diff --git a/rust/Cargo.lock b/rust/Cargo.lock\n" + ("+line\n" * 6000)
    toml_diff = "diff --git a/rust/datagrunt-python/Cargo.toml b/rust/datagrunt-python/Cargo.toml\n+pyo3 = '0.25'\n"
    prioritized = dr._prioritize_diff_for_ai(huge_lock + toml_diff, max_chars=500)
    assert "datagrunt-python/Cargo.toml" in prioritized

    # 9. _rewrite_pyproject_pip_requirement fixes all 4 bugs
    multi_txt = 'dependencies = ["baz~=1.0", "baz>=2.0"]\n'
    rewritten_m, count_m, sat_m = dr._rewrite_pyproject_pip_requirement(multi_txt, "baz", "2.0")
    assert count_m == 2 and sat_m is False and rewritten_m == multi_txt

    upper_txt = 'dev = ["mypy>=1.14,<2.5"]\n'
    rewritten_u, count_u, sat_u = dr._rewrite_pyproject_pip_requirement(upper_txt, "mypy", "<2.6")
    assert count_u == 1 and sat_u is False and '"mypy>=1.14,<2.6"' in rewritten_u

    ws_marker_txt = '[project]\ndependencies = ["bar >= 1.0, < 2.0", "foo>=1.0; python_version >= \'3.11\'"]\n'
    rewritten_w, count_w, _ = dr._rewrite_pyproject_pip_requirement(ws_marker_txt, "foo", "2.0")
    assert count_w == 1 and "\"foo>=2.0; python_version >= '3.11'\"" in rewritten_w
    rewritten_b, count_b, _ = dr._rewrite_pyproject_pip_requirement(ws_marker_txt, "bar", ">=1.5,<2.5")
    assert count_b == 1 and '"bar >=1.5"' in rewritten_b and "<2.5" not in rewritten_b

    # 10. Cargo multi-version does not silently update wrong version when from_version fails;
    #     GitHub Actions regex matches case-insensitively and preserves quotes
    rust_dir = tmp_path / "rust"
    rust_dir.mkdir(exist_ok=True)
    (rust_dir / "Cargo.toml").write_text("[workspace]\nmembers = []\n", encoding="utf-8")
    (rust_dir / "Cargo.lock").write_text(
        '[[package]]\nname = "foo"\nversion = "0.10.0"\n\n[[package]]\nname = "foo"\nversion = "0.11.0"\n',
        encoding="utf-8",
    )
    cargo_cmds: list[list[str]] = []
    monkeypatch.setattr(dr.shutil, "which", lambda name: f"/usr/bin/{name}")

    def fake_cargo_fail_old(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        cargo_cmds.append(argv)
        if "foo@0.10.0" in argv:
            return 1, "", "locked"
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_cargo_fail_old)
    ok_cargo, _ = dr._apply_deterministic_issue_update(
        tmp_path, dr.DependencyUpdate("foo", "0.10.0", "0.11.1", "cargo", "minor"), repo="o/r", gh_env={}
    )
    assert ok_cargo is False and not any("foo@0.11.0" in c for c in cargo_cmds)

    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True, exist_ok=True)
    wf_file = wf_dir / "build.yml"
    old_sha = "1" * 40
    new_sha = "2" * 40
    wf_file.write_text(f'      - uses: "PyO3/maturin-action@{old_sha}" # v1.0\n', encoding="utf-8")
    monkeypatch.setattr(dr, "_resolve_github_action_commit_sha", lambda *a, **kw: new_sha)
    ok_wf, _ = dr._apply_deterministic_issue_update(
        tmp_path,
        dr.DependencyUpdate("pyo3/maturin-action", old_sha, "v2.0", "github-actions", "major"),
        repo="o/r",
        gh_env={},
    )
    assert ok_wf is True and f'uses: "PyO3/maturin-action@{new_sha}" # v2.0' in wf_file.read_text(encoding="utf-8")

    # 11. _find_branch_pr requests headRepositoryOwner and _recover_concurrent_branch_pr checks close rc
    fb_cmds: list[list[str]] = []

    def fake_fb(cmd, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        fb_cmds.append(argv)
        if argv[:3] == ["gh", "pr", "list"]:
            return (
                0,
                json.dumps(
                    [
                        {
                            "number": 9,
                            "state": "MERGED",
                            "isCrossRepository": False,
                            "author": {"login": "github-actions[bot]"},
                            "headRepositoryOwner": {"login": "pmgraham"},
                        }
                    ]
                ),
                "",
            )
        if argv[:3] == ["gh", "issue", "close"]:
            return 1, "", "api error"
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_fb)
    rec = dr._recover_concurrent_branch_pr("pmgraham/datagrunt", 9, "fix/dependabot-issue-9", gh_env={})
    assert rec is not None and rec.merged is True and rec.closed is False
    assert any("headRepositoryOwner" in " ".join(c) for c in fb_cmds if c[:3] == ["gh", "pr", "list"])

    # 12. "Base branch was modified" defers cleanly without force-pushing (I7);
    #     actual merge conflict triggers refresh, defers dirty-refresh comment until push,
    #     and recovers cleanly on stale-lease push failure even when existing_pr_num is set
    issue_pr = {
        "headRepositoryOwner": {"login": "pmgraham"},
        "number": 950,
        "title": "fix(deps): resolve #950 (duckdb 1.6.0)",
        "body": "Closes #950",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-950",
        "headRefOid": head_sha,
        "isCrossRepository": False,
        "mergeStateStatus": "CLEAN",
        "files": [{"path": "pyproject.toml"}],
        "autoMergeRequest": None,
        "labels": [],
        "comments": [],
        "state": "OPEN",
        "url": "https://github.com/pmgraham/datagrunt/pull/950",
    }
    issue_meta = {
        "number": 950,
        "title": "Bump duckdb from 1.5.0 to 1.6.0",
        "body": "Update duckdb",
        "author": {"login": "dependabot[bot]"},
        "labels": [],
        "state": "OPEN",
    }
    issue_comments: list[str] = []
    push_attempts = {"n": 0}

    def fake_base_mod_race(cmd, cwd=None, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        if argv[0] == "git":
            if argv[1:2] == ["push"]:
                push_attempts["n"] += 1
                return 1, "", "error: failed to push some refs (stale info)"
            if argv[1:2] == ["diff"] and "--name-only" in argv:
                return 0, "pyproject.toml\n", ""
            if argv[1:2] == ["diff"]:
                return 0, '+    "duckdb>=1.6.0",\n', ""
            return 0, "", ""
        if argv[:3] == ["gh", "pr", "list"] and "--head" in argv:
            return 0, json.dumps([{**issue_pr, "headRefOid": other_sha}]), ""
        if argv[:3] == ["gh", "pr", "list"]:
            return 0, json.dumps([issue_pr]), ""
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps(issue_pr), ""
        if argv[:2] == ["gh", "api"] and argv[-1].endswith("/comments"):
            return 0, "[]", ""
        if argv[:2] == ["gh", "api"] and "/issues/" in argv[-1]:
            return 0, json.dumps(issue_meta), ""
        if argv[:3] == ["gh", "issue", "comment"]:
            issue_comments.append(argv[argv.index("--body") + 1])
            return 0, "", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "_inspect_and_sync_issue_pr_ci", lambda *a, **kw: ("pass", "ok"))
    monkeypatch.setattr(dr, "_approve_and_merge_pr", lambda *a, **kw: (False, False, None, "Base branch was modified"))
    monkeypatch.setattr(dr, "_apply_deterministic_issue_update", lambda *a, **kw: (True, "ok"))
    monkeypatch.setattr(dr, "_list_worktree_changed_files", lambda *a, **kw: ["pyproject.toml"])
    monkeypatch.setattr(dr, "_fetch_base_ref", lambda *a, **kw: (True, base_sha))
    monkeypatch.setattr(dr, "run_command", fake_base_mod_race)
    res_mod = dr.resolve_dependabot_issues_parallel(
        "pmgraham/datagrunt",
        [950],
        tmp_path,
        max_workers=1,
        before_snapshot=_make_snapshot(dr, label="before", commit_sha=base_sha),
    )[0]
    assert res_mod.details.get("deferred") is True and res_mod.details.get("needs_attention") is False
    assert push_attempts["n"] == 0 and not any("dirty-refresh" in c for c in issue_comments)

    monkeypatch.setattr(
        dr,
        "_approve_and_merge_pr",
        lambda *a, **kw: (False, False, None, "PR has merge conflicts (mergeStateStatus=DIRTY)"),
    )
    res_race = dr.resolve_dependabot_issues_parallel(
        "pmgraham/datagrunt",
        [950],
        tmp_path,
        max_workers=1,
        before_snapshot=_make_snapshot(dr, label="before", commit_sha=base_sha),
    )[0]
    assert res_race.action == "linked" and res_race.details.get("linked_pr") == 950
    assert push_attempts["n"] == 1 and not any("dirty-refresh" in c for c in issue_comments)


def test_issue_579_stale_labels_secrets_workflow_bypasses_and_races(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dr = _load_resolver_module()
    old_base = "1" * 40
    new_base = "2" * 40
    old_head = "3" * 40
    cur_head = "4" * 40

    # 1. PR #575 live stale-label trap + spoofed marker + GraphQL bot login
    stale_base_pr = {
        "headRefOid": cur_head,
        "labels": [{"name": "blocked"}],
        "comments": [
            {
                "author": {"login": "github-actions"},
                "body": f"<!-- dependabot-resolver:blocked:head={cur_head}:base={old_base} -->",
            }
        ],
    }
    assert dr._is_pr_already_blocked(stale_base_pr, base_sha=old_base) is True
    assert dr._is_pr_already_blocked(stale_base_pr, base_sha=new_base) is False
    assert dr._is_pr_already_blocked({**stale_base_pr, "headRefOid": "5" * 40}, base_sha=old_base) is False

    manual_block_pr = {"headRefOid": cur_head, "labels": [{"name": "blocked"}], "comments": []}
    assert dr._is_pr_already_blocked(manual_block_pr, base_sha=new_base) is True

    breaking_label_pr = {
        "headRefOid": cur_head,
        "labels": [{"name": "blocked"}],
        "comments": [
            {
                "author": {"login": "github-actions[bot]"},
                "body": f"<!-- dependabot-resolver:blocked:head={cur_head}:breaking -->",
            }
        ],
    }
    assert dr._is_pr_already_blocked(breaking_label_pr, base_sha=new_base) is True

    spoofed_pr = {
        "headRefOid": cur_head,
        "labels": [],
        "comments": [
            {
                "author": {"login": "evil-attacker"},
                "authorAssociation": "NONE",
                "body": f"<!-- dependabot-resolver:blocked:head={cur_head}:breaking -->",
            }
        ],
    }
    assert dr._is_pr_already_blocked(spoofed_pr, base_sha=new_base) is False

    audit = dr._format_audit_comment(
        kind="pr",
        number=1,
        update=dr.DependencyUpdate(f"pkg<!-- {old_head} -->", "1.0.0", "1.0.1", "pip", "patch"),
        loss_report=dr.FunctionalLossReport(False, (), (), (), (), (), (), ()),
        breaking_report=dr.BreakingChangeReport(False, "high", (), (), False, None),
    )
    assert "<!--" not in audit and "-->" not in audit

    # 2. Secret scrubbing for untrusted dependency build/test subprocesses
    monkeypatch.setenv("GH_TOKEN", "secret-gh")
    monkeypatch.setenv("GITHUB_TOKEN", "secret-gha")
    monkeypatch.setenv("GEMINI_API_KEY", "secret-ai")
    monkeypatch.setenv("ACTIONS_RUNTIME_TOKEN", "secret-rt")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "http.extraheader")
    monkeypatch.setenv("VIRTUAL_ENV", "/tmp/outer-venv")
    exec_env = dr._build_scrubbed_exec_env()
    for key in (
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "GEMINI_API_KEY",
        "ACTIONS_RUNTIME_TOKEN",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_KEY_0",
        "VIRTUAL_ENV",
    ):
        assert key not in exec_env
    assert "PATH" in exec_env

    # 3. Workflow uses: bypasses, traversal, block-scalar tab, and diff header extraction
    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    for name, body in (
        ("flow.yml", "on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - {uses: evil/act@main}\n"),
        (
            "quoted.yml",
            'on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - "uses": evil/act@main\n',
        ),
        ("spaced.yml", "on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - uses : evil/act@main\n"),
        (
            "trav.yml",
            "on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: ./.github/../scripts/evil\n",
        ),
    ):
        (wf_dir / name).write_text(body, encoding="utf-8")
        fails, _ = dr._check_workflow_files(
            tmp_path, f"diff --git a/.github/workflows/{name} b/.github/workflows/{name}\n"
        )
        assert fails, f"Expected failure for {name}"

    tab_wf = "on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - run: |\n          \techo ok\n"
    assert dr._check_yaml_structure(tab_wf, "tab.yml") == []

    spoof_diff = (
        "diff --git a/README.md b/README.md\n"
        "+++ b/README.md\n"
        "+++ b/.github/workflows/fake.yml\n"
        "diff --git a/old.yml b/.github/workflows/renamed.yml\n"
        "rename to .github/workflows/renamed.yml\n"
        'diff --git "a/x" "b/.github/workflows/my wf.yml"\n'
    )
    assert dr._extract_changed_workflow_paths(spoof_diff) == [
        ".github/workflows/renamed.yml",
        ".github/workflows/my wf.yml",
    ]

    # 4. Python floor and Pillow invariants
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "datagrunt"\n', encoding="utf-8")
    mf_missing, _ = dr._check_datagrunt_manifest_invariants(tmp_path, "", "pip")
    assert any("requires-python" in f for f in mf_missing)

    (tmp_path / "pyproject.toml").write_text('[project]\nrequires-python = ">=3.11"\n', encoding="utf-8")
    upd_pip = dr.DependencyUpdate("demo", "1.0.0", "2.0.0", "pip", "major")
    assert dr.detect_breaking_changes(upd_pip, 'requires-python = ">3.11"', "", tmp_path).has_breaking_changes is True
    assert dr.detect_breaking_changes(upd_pip, "Requires-Python: >=3.12", "", tmp_path).has_breaking_changes is True
    assert dr.detect_breaking_changes(upd_pip, "Drops support for Python 3.9-3.11", "", tmp_path).has_breaking_changes
    assert dr.detect_breaking_changes(upd_pip, "Drops support for Python < 3.12", "", tmp_path).has_breaking_changes

    p_fails: list[str] = []
    p_sigs: list[str] = []
    dr._check_pillow_spec("pillow-heif>=0.18.0", p_fails, p_sigs)
    assert p_fails == []
    dr._check_pillow_spec('Pillow>=13.0.0; python_version >= "3.14"', p_fails, p_sigs)
    assert len(p_fails) == 1
    p_fails.clear()
    dr._check_pillow_spec("Pillow>=13.0.0a1", p_fails, p_sigs)
    assert len(p_fails) == 1

    # 5. AI JSON verdict conflict, priority excerpt, JUnit XML traceback, and Rust doc-test
    conflict_out = (
        '```json\n{"has_breaking_changes": false, "confidence": "high"}\n```\n'
        '```json\n{"has_breaking_changes": true, "confidence": "high"}\n```'
    )
    assert dr._extract_json_verdict(conflict_out) is None
    agree_out = (
        '```json\n{"has_breaking_changes": true, "confidence": "low"}\n```\n'
        '```json\n{"has_breaking_changes": true, "confidence": "high"}\n```'
    )
    assert dr._extract_json_verdict(agree_out) == {"has_breaking_changes": True, "confidence": "high"}

    long_body = ("head " * 1400) + ("deprecated note\n" * 600) + "BREAKING CHANGE: removed foo()"
    excerpt = dr._prepare_ai_body_excerpt(long_body, max_chars=2000)
    assert "BREAKING CHANGE: removed foo()" in excerpt

    xml_ok = tmp_path / "ok.xml"
    xml_ok.write_text(
        '<testsuite><testcase classname="tests.test_x" name="test_a">'
        "<failure>saw &lt;!DOCTYPE html&gt; in traceback</failure></testcase></testsuite>",
        encoding="utf-8",
    )
    _, f_xml, _ = dr.parse_pytest_junitxml(xml_ok)
    assert f_xml == ("tests.test_x::test_a",)

    xml_dtd = tmp_path / "dtd.xml"
    xml_dtd.write_text('<!DOCTYPE foo [<!ENTITY x "y">]><testsuite/>', encoding="utf-8")
    with pytest.raises(ValueError):
        dr.parse_pytest_junitxml(xml_dtd)

    r_pass, _, _ = dr.parse_cargo_test_output("test src/lib.rs - demo (line 10) ... ok\n")
    assert r_pass == ("src/lib.rs - demo (line 10)",)

    # 6. Pending check error exclusion, trial-merge non-conflict, comment API failure, matcher, updaters
    assert dr._is_pending_checks_merge_error("Required status checks failed") is False
    assert dr._is_pending_checks_merge_error("Required status check is expected") is True

    monkeypatch.setattr(dr, "run_command", lambda *a, **kw: (124, "", "Command timed out"))
    ok_m, err_m = dr._trial_merge_pr_head(tmp_path, cur_head)
    assert ok_m is False and "(conflict)" not in err_m

    monkeypatch.setattr(dr, "run_command", lambda *a, **kw: (1, "", "HTTP 502"))
    assert dr._issue_already_has_comment("pmgraham/datagrunt", 1, "marker", gh_env={}) is None

    edit_called = {"n": 0}

    def fake_fail_comment(cmd, **_kw: object) -> tuple[int, str, str]:
        if cmd[:3] == ["gh", "pr", "comment"]:
            return 1, "", "rate limited"
        if cmd[:3] == ["gh", "pr", "edit"]:
            edit_called["n"] += 1
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_fail_comment)
    dr._post_pr_block("pmgraham/datagrunt", 9, "body", gh_env={}, add_label=True)
    assert edit_called["n"] == 0

    upd_match = dr.DependencyUpdate("foo", "1.1.0", "1.2.3", "pip", "minor")
    matched = dr._find_matching_dependabot_pr(
        99,
        upd_match,
        [
            {
                "number": 1,
                "title": "revert: bump foo from 1.2.3 to 1.1.0",
                "body": "",
                "author": {"login": "dependabot[bot]"},
                "state": "MERGED",
                "isDraft": False,
                "isCrossRepository": False,
                "headRepositoryOwner": {"login": "pmgraham"},
            },
            {
                "number": 2,
                "title": "chore(deps): bump foo from 1.1.0 to v1.2.3",
                "body": "",
                "author": {"login": "dependabot[bot]"},
                "state": "OPEN",
                "isDraft": False,
                "isCrossRepository": False,
                "headRepositoryOwner": {"login": "pmgraham"},
            },
        ],
        repo="pmgraham/datagrunt",
    )
    assert matched is not None and matched["number"] == 2

    # Runtime floor never downgraded; dev upper bound preserved; <= does not clobber lower bound
    rt_text = '[project]\ndependencies = ["duckdb>=1.6.0,<2.0"]\n'
    rt_out, _, _ = dr._rewrite_pyproject_pip_requirement(rt_text, "duckdb", ">=1.5.3,<2.1")
    assert '"duckdb>=1.6.0"' in rt_out

    dev_text = '[project.optional-dependencies]\ndev = ["ruff>=0.15.17,<0.18"]\n'
    dev_out, _, _ = dr._rewrite_pyproject_pip_requirement(dev_text, "ruff", ">=0.16.0")
    assert '"ruff>=0.16.0,<0.18"' in dev_out
    le_out, _, _ = dr._rewrite_pyproject_pip_requirement(dev_text, "ruff", "<=0.19.0")
    assert '"ruff>=0.15.17,<0.18"' in le_out

    # Prerelease never falsely satisfies release version
    pre_text = '[project.optional-dependencies]\ndev = ["ruff>=1.2.3rc1"]\n'
    _, _, pre_sat = dr._rewrite_pyproject_pip_requirement(pre_text, "ruff", "1.2.3")
    assert pre_sat is False
    rust_dir = tmp_path / "rust"
    rust_dir.mkdir()
    (rust_dir / "Cargo.lock").write_text(
        '[[package]]\nname = "serde"\nversion = "1.2.3-alpha.1"\n',
        encoding="utf-8",
    )
    assert dr._cargo_lock_satisfies_version(rust_dir, "serde", "1.2.3") is False

    # Permanent 403 commit-status failure classified distinctly
    monkeypatch.setattr(dr, "run_command", lambda *a, **kw: (1, "", "HTTP 403: Resource not accessible by integration"))
    synced, sync_err = dr._sync_verified_commit_statuses("pmgraham/datagrunt", cur_head, run_url="", gh_env={})
    assert synced is False and sync_err is not None and sync_err.startswith("Permanent failure publishing")

    # 7. Workflow concurrency, discover permissions, and snapshot upload !cancelled()
    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    discover_perms = wf["jobs"]["discover"]["permissions"]
    assert discover_perms["pull-requests"] == "read"
    assert discover_perms["issues"] == "read"
    assert discover_perms["actions"] == "read"
    sweep_issues_conc = wf["jobs"]["sweep-issues"].get("concurrency", {})
    assert sweep_issues_conc.get("group") == "dependabot-issue-${{ matrix.issue }}"
    assert sweep_issues_conc.get("cancel-in-progress") is False
    upload_step = next(
        s for s in wf["jobs"]["sweep-prs"]["steps"] if s.get("name") == "Upload PR verification snapshots"
    )
    assert "!cancelled()" in str(upload_step.get("if", ""))


def test_issue_579_review_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dr = _load_resolver_module()
    old_base = "1" * 40
    new_base = "2" * 40
    head_sha = "4" * 40

    # C1: GraphQL bare github-actions login and custom App bot on exact issue branch
    assert (
        dr._is_trusted_candidate_pr_for_issue(
            {
                "author": {"login": "github-actions"},
                "isDraft": False,
                "isCrossRepository": False,
                "headRepositoryOwner": {"login": "pmgraham"},
                "headRefName": "fix/dependabot-issue-12",
            },
            12,
            repo="pmgraham/datagrunt",
        )
        is True
    )
    monkeypatch.setenv("DEPENDABOT_APP_BOT_LOGIN", "my-dg-bot")
    assert (
        dr._is_trusted_candidate_pr_for_issue(
            {
                "author": {"login": "app/my-dg-bot", "is_bot": True},
                "isDraft": False,
                "isCrossRepository": False,
                "headRepositoryOwner": {"login": "pmgraham"},
                "headRefName": "fix/dependabot-issue-12",
            },
            12,
            repo="pmgraham/datagrunt",
        )
        is True
    )
    assert (
        dr._is_trusted_candidate_pr_for_issue(
            {
                "author": {"login": "app/my-dg-bot", "is_bot": True},
                "isDraft": False,
                "isCrossRepository": False,
                "headRefName": "fix/dependabot-issue-12",
            },
            12,
            repo="pmgraham/datagrunt",
        )
        is False
    )
    assert (
        dr._is_trusted_candidate_pr_for_issue(
            {
                "author": {"login": "app/random-other-bot", "is_bot": True},
                "isDraft": False,
                "isCrossRepository": False,
                "headRepositoryOwner": {"login": "pmgraham"},
                "headRefName": "fix/dependabot-issue-12",
            },
            12,
            repo="pmgraham/datagrunt",
        )
        is False
    )
    monkeypatch.delenv("DEPENDABOT_APP_BOT_LOGIN", raising=False)
    assert (
        dr._is_trusted_candidate_pr_for_issue(
            {
                "author": {"login": "random-human"},
                "isDraft": False,
                "isCrossRepository": False,
                "headRefName": "fix/dependabot-issue-12",
            },
            12,
            repo="pmgraham/datagrunt",
        )
        is False
    )

    # C2 & I9: pip requirement rewriting without contradictory bounds + <= + runtime stripping
    dev_toml = '[project.optional-dependencies]\ndev = ["ruff>=1.0,<2.0"]\n'
    out_eq, _, _ = dr._rewrite_pyproject_pip_requirement(dev_toml, "ruff", ">=2.0")
    assert '"ruff>=2.0"' in out_eq and "<2.0" not in out_eq
    out_gt, _, _ = dr._rewrite_pyproject_pip_requirement(dev_toml, "ruff", ">=2.1")
    assert '"ruff>=2.1"' in out_gt and "<2.0" not in out_gt
    out_le, _, sat_le = dr._rewrite_pyproject_pip_requirement(dev_toml, "ruff", ">=1.5,<=1.8")
    assert '"ruff>=1.5,<=1.8"' in out_le and sat_le is False

    rt_toml = '[project]\ndependencies = ["duckdb>=1.6.0,<2.0"]\n'
    out_rt, _, sat_rt = dr._rewrite_pyproject_pip_requirement(rt_toml, "duckdb", ">=1.6.0")
    assert '"duckdb>=1.6.0"' in out_rt and "<2.0" not in out_rt and sat_rt is False

    # C3: Pillow env markers, trailing exclusions, prereleases, and quoted TOML diff scan
    assert dr._is_prerelease_version("13.0.0rc1.post1") is True
    assert dr._is_prerelease_version("1.2.3-0") is True
    assert dr._is_prerelease_version("13.0.0.post1") is False

    for bad_marker in (
        'python_version < "3.12"',
        'python_version == "3.11"',
        'python_version <= "3.11"',
        'python_version >= "3.11" and python_version < "3.12"',
        'python_full_version != "3.11.1"',
        'python_full_version != "3.11.7"',
        'python_full_version == "3.11.0"',
        'python_version >= "3.11" == "false"',
        "python_version < '3.15'",
        'python_version != "3.11.0"',
        'python_full_version <= "3.14.5"',
    ):
        assert dr._env_marker_excludes_py311(bad_marker) is True, bad_marker

    for good_marker in (
        "python_version < '3.16'",
        'python_version == "3.11" or python_version >= "3.12"',
        '(python_version >= "3.11" and python_version < "3.16")',
    ):
        assert dr._env_marker_excludes_py311(good_marker) is False, good_marker

    p_fails: list[str] = []
    p_sigs: list[str] = []
    dr._check_pillow_spec("Pillow>=13.0.0,!=13.0.0", p_fails, p_sigs)
    assert p_fails
    (tmp_path / "pyproject.toml").write_text('[project]\nrequires-python = ">=3.11"\n', encoding="utf-8")
    diff_fails, _ = dr._check_datagrunt_manifest_invariants(
        tmp_path, "    \"pillow>=13.0.0; python_version >= '3.14'\",\n", "pip"
    )
    assert diff_fails

    # C4: _wait_for_bump_version_settle returns immediately on permanent 403/404
    settle_calls = {"n": 0}

    def fake_403(*_a: object, **_kw: object) -> tuple[int, str, str]:
        settle_calls["n"] += 1
        return 1, "", "HTTP 403: Resource not accessible by integration"

    monkeypatch.setattr(dr, "run_command", fake_403)
    dr._wait_for_bump_version_settle("pmgraham/datagrunt", gh_env={}, max_wait_seconds=30.0)
    assert settle_calls["n"] == 1

    # I1: Manual blocked label is honored when only :transient markers exist
    transient_labeled_pr = {
        "headRefOid": head_sha,
        "labels": [{"name": "blocked"}],
        "comments": [
            {
                "author": {"login": "github-actions[bot]"},
                "body": f"<!-- dependabot-resolver:blocked:head={head_sha}:transient -->",
            }
        ],
    }
    assert dr._is_pr_already_blocked(transient_labeled_pr, base_sha=new_base) is True
    mixed_stale_pr = {
        "headRefOid": head_sha,
        "labels": [{"name": "blocked"}],
        "comments": [
            {
                "author": {"login": "github-actions[bot]"},
                "body": f"<!-- dependabot-resolver:blocked:head={head_sha}:base={old_base} -->",
            },
            {
                "author": {"login": "github-actions[bot]"},
                "body": f"<!-- dependabot-resolver:blocked:head={head_sha}:transient -->",
            },
        ],
    }
    assert dr._is_pr_already_blocked(mixed_stale_pr, base_sha=new_base) is False

    # I2: octal >255 guarded, trailing space preserved on unquoted path, mixed & symmetric headers
    with pytest.raises(ValueError):
        dr._unescape_git_path('".github/workflows/\\777.yml"')
    assert dr._unescape_git_path(".github/workflows/space.yml ") == ".github/workflows/space.yml "
    mixed_diff = (
        'diff --git "a/.github/workflows/\\777.yml" "b/.github/workflows/\\777.yml"\n'
        'diff --git a/old.yml "b/.github/workflows/mixed q.yml"\n'
        'diff --git "a/old q.yml" b/.github/workflows/mixed_u.yml\n'
        "diff --git a/.github/actions/x b/action.yml b/.github/actions/x b/action.yml\n"
    )
    assert dr._extract_changed_workflow_paths(mixed_diff) == [
        ".github/workflows/mixed q.yml",
        ".github/workflows/mixed_u.yml",
        ".github/actions/x b/action.yml",
    ]

    # I3: author=None does not shadow user; REST github-actions requires type=Bot
    assert dr._is_trusted_comment_author({"author": None, "user": {"login": "github-actions[bot]"}}) is True
    assert dr._is_trusted_comment_author({"user": {"login": "github-actions"}, "author_association": "NONE"}) is False
    assert (
        dr._is_trusted_comment_author(
            {"user": {"login": "github-actions", "type": "Bot"}, "author_association": "NONE"}
        )
        is True
    )

    # I4: strict bool and fenced+bare contradiction checks
    assert dr._extract_json_verdict('{"has_breaking_changes": "false"}') is None
    assert dr._extract_json_verdict('{"has_breaking_changes": 0}') is None
    assert (
        dr._extract_json_verdict('```json\n{"has_breaking_changes": false}\n```\nNote: {"has_breaking_changes": true}')
        is None
    )
    assert dr._extract_json_verdict(
        '```json\n{"has_breaking_changes": true}\n```\nNote: {"has_breaking_changes": true}'
    ) == {"has_breaking_changes": True}

    # I5: _detect_breaking_in_pr_worktree fails closed on missing local base even if fetched_ok=True
    git_dir = tmp_path / "repo"
    (git_dir / ".git").mkdir(parents=True)
    upd = dr.DependencyUpdate("ruff", "0.15.0", "0.16.0", "pip", "minor")
    monkeypatch.setattr(dr, "_fetch_base_ref", lambda *a, **kw: (True, new_base))
    monkeypatch.setattr(dr, "run_command", lambda *a, **kw: (1, "", "missing commit"))
    rep_missing = dr._detect_breaking_in_pr_worktree(
        repo_dir=git_dir,
        pr_number=10,
        base_ref="main",
        update=upd,
        body="",
        diff_text="",
        use_ai=False,
        gh_env={},
        expected_base_sha=old_base,
        expected_head_sha=head_sha,
    )
    assert rep_missing.has_breaking_changes is True and "ai_review_inconclusive" in rep_missing.signals

    # I5: merge_conflict in _cmd_evaluate_pr must not set :breaking or add label
    before_p = tmp_path / "b.json"
    after_p = tmp_path / "a.json"
    out_p = tmp_path / "ev.json"
    before_p.write_text(json.dumps(_make_snapshot(dr, label="before", commit_sha=old_base).to_dict()))
    after_p.write_text(json.dumps(_make_snapshot(dr, label="after", commit_sha=old_base).to_dict()))
    eval_calls: list[list[str]] = []

    def fake_gh_eval(cmd: list[str], **_kw: object) -> object:
        if cmd[:2] == ["pr", "view"]:
            return {
                "number": 77,
                "title": "Bump ruff from 0.15.0 to 0.16.0",
                "body": "",
                "author": {"login": "dependabot[bot]"},
                "isDraft": False,
                "isCrossRepository": False,
                "headRepositoryOwner": {"login": "pmgraham"},
                "baseRefName": "main",
                "baseRefOid": old_base,
                "headRefName": "dependabot/pip/ruff-0.16.0",
                "headRefOid": head_sha,
                "mergeStateStatus": "DIRTY",
                "mergeable": "CONFLICTING",
                "files": [{"path": "pyproject.toml"}],
                "labels": [],
                "comments": [],
                "state": "OPEN",
                "url": "https://github.com/pmgraham/datagrunt/pull/77",
            }
        return {}

    def fake_rc_eval(cmd: list[str], **_kw: object) -> tuple[int, str, str]:
        eval_calls.append(cmd)
        return 0, "", ""

    monkeypatch.setattr(dr, "_gh_json", fake_gh_eval)
    monkeypatch.setattr(dr, "run_command", fake_rc_eval)
    monkeypatch.setattr(
        dr,
        "_detect_breaking_in_pr_worktree",
        lambda **kw: dr.BreakingChangeReport(True, "high", ("merge conflict",), ("merge_conflict",), False, None),
    )
    dr._cmd_evaluate_pr(
        dr.argparse.Namespace(
            repo="pmgraham/datagrunt",
            pr=77,
            repo_dir=str(git_dir),
            before_snapshot=str(before_p),
            after_snapshot=str(after_p),
            skip_smoke=False,
            use_ai=False,
            approve_and_merge=True,
            dry_run=False,
            out_json=str(out_p),
            breaking_report_json="",
            expected_head_sha=head_sha,
            expected_base_sha=old_base,
            quiet=True,
        )
    )
    comment_cmds = [c for c in eval_calls if c[:3] == ["gh", "pr", "comment"]]
    edit_cmds = [c for c in eval_calls if c[:3] == ["gh", "pr", "edit"]]
    assert comment_cmds and ":breaking" not in " ".join(comment_cmds[0])
    assert edit_cmds == []

    # I8: spaces after requires-python operator and mixed comparator/version list
    assert dr.detect_breaking_changes(upd, 'requires-python = ">= 3.12"', "", tmp_path).has_breaking_changes is True
    assert set(dr._iter_dropped_python_versions("Drops support for Python 3.10 and < 3.12")) >= {"3.10", "3.11"}

    # M5: unsuccessful and non-CI pending strings excluded
    assert dr._is_pending_checks_merge_error("Required status checks were unsuccessful") is False
    assert dr._is_pending_checks_merge_error("review is pending") is False
    assert dr._is_pending_checks_merge_error("checks are pending") is True


def test_issue_585_merge_safety_secrets_markers_and_updaters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    base_sha = "1" * 40
    new_base = "2" * 40
    head_sha = "3" * 40

    # 1. Fail closed on missing/invalid headRefOid in _approve_and_merge_pr
    monkeypatch.setattr(dr, "_wait_for_pr_checks", lambda *a, **kw: (True, "All passing"))
    _, merged_bad, _, err_bad = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        10,
        {"author": {"login": "dependabot[bot]"}, "headRefOid": ""},
        "audit",
        gh_env={},
    )
    assert merged_bad is False and err_bad is not None and "40-char headRefOid" in err_bad

    # 2. _query_pr_checks fails closed when rc==1 has only passing buckets
    monkeypatch.setattr(
        dr,
        "run_command",
        lambda *a, **kw: (1, json.dumps([{"name": "CI gate", "bucket": "pass"}]), ""),
    )
    st_rc1, _, _ = dr._query_pr_checks("pmgraham/datagrunt", 11, gh_env={})
    assert st_rc1 == "fail"

    # 3. Error classifiers
    for msg in (
        "Required status check 'x' is in error state",
        "Required status check has not succeeded",
        "Check concluded stale",
        "Check action_required",
        "Check startup_failure",
        "Check skipped",
        "Check neutral",
    ):
        assert dr._is_pending_checks_merge_error(msg) is False, msg
    assert dr._is_transient_or_waiting_merge_error("Command timed out after 60.0s") is True
    assert dr._is_transient_or_waiting_merge_error("Temporary failure in name resolution") is True

    # 4. Allowlist exec env scrubbing drops unlisted secrets and workflow-command paths
    for secret_key in (
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "PYPI_API_TOKEN",
        "CARGO_REGISTRY_TOKEN",
        "UV_PUBLISH_TOKEN",
        "GITHUB_ENV",
        "GITHUB_PATH",
        "GITHUB_OUTPUT",
        "GITHUB_STATE",
        "GITHUB_STEP_SUMMARY",
        "DEPENDABOT_APP_ID",
        "SSH_AUTH_SOCK",
    ):
        monkeypatch.setenv(secret_key, "leak-me")
    monkeypatch.setenv("CARGO_TERM_COLOR", "always")
    monkeypatch.setenv("CARGO_REGISTRY_DEFAULT", "crates-io")
    exec_env = dr._build_scrubbed_exec_env()
    for secret_key in (
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "PYPI_API_TOKEN",
        "CARGO_REGISTRY_TOKEN",
        "UV_PUBLISH_TOKEN",
        "GITHUB_ENV",
        "GITHUB_PATH",
        "GITHUB_OUTPUT",
        "GITHUB_STATE",
        "GITHUB_STEP_SUMMARY",
        "DEPENDABOT_APP_ID",
        "SSH_AUTH_SOCK",
    ):
        assert secret_key not in exec_env, secret_key
    assert exec_env.get("CARGO_TERM_COLOR") == "always"
    assert "PATH" in exec_env

    # 5. Strict snapshot booleans and full 3-suite baseline requirement
    bad_snap_dict = _make_snapshot(dr, label="before", commit_sha=base_sha).to_dict()
    bad_snap_dict["ruff_ok"] = "false"
    with pytest.raises(ValueError, match="boolean"):
        dr.VerificationSnapshot.from_dict(bad_snap_dict)

    good_after = _make_snapshot(dr, label="after", commit_sha=base_sha)
    rust_only_before = dr.VerificationSnapshot(
        label="before",
        commit_sha=base_sha,
        cargo_clippy_ok=True,
        cargo_fmt_ok=True,
        rust_tests_passed=("test_a",),
        rust_tests_failed=(),
        rust_tests_skipped=(),
        py_rust_tests_passed=(),
        py_rust_tests_failed=(),
        py_rust_tests_skipped=(),
        py_fallback_tests_passed=(),
        py_fallback_tests_failed=(),
        py_fallback_tests_skipped=(),
        ruff_ok=True,
        mypy_ok=True,
        smoke_ok=True,
        errors=(),
    )
    assert dr.compare_before_after_snapshots(rust_only_before, good_after).has_functional_loss is True

    # 6. pytest verbose spaces in param IDs and unnamed JUnit XML failures
    pv_out = (
        "tests/test_csv.py::test_delim[comma separator] PASSED [ 10%]\n"
        "[gw0] [ 20%] PASSED tests/test_csv.py::test_delim[tab separator]\n"
        "FAILED tests/test_csv.py::test_delim[pipe separator] - AssertionError\n"
    )
    pv_pass, pv_fail, _ = dr.parse_pytest_verbose(pv_out)
    assert "tests/test_csv.py::test_delim[comma separator]" in pv_pass
    assert "tests/test_csv.py::test_delim[tab separator]" in pv_pass
    assert "tests/test_csv.py::test_delim[pipe separator]" in pv_fail

    xml_path = tmp_path / "junit.xml"
    xml_path.write_text(
        '<testsuite><testcase classname="suite" name=""><failure message="boom"/></testcase></testsuite>',
        encoding="utf-8",
    )
    _, x_fail, _ = dr.parse_pytest_junitxml(xml_path)
    assert x_fail == ("suite::<unnamed>",)

    # 7. Workflow YAML duplicate keys, traversal in remote slug, symlink guard, and run-block false-positive fix
    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    dup_wf = wf_dir / "dup.yml"
    dup_wf.write_text(
        "on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n"
        f'      - {{ "uses": "evil/act@main", "uses": "actions/checkout@{base_sha}" }}\n',
        encoding="utf-8",
    )
    dup_fails, _ = dr._check_workflow_files(
        tmp_path, "diff --git a/.github/workflows/dup.yml b/.github/workflows/dup.yml\n"
    )
    assert any("duplicate key" in f.lower() for f in dup_fails)

    run_wf = wf_dir / "echo.yml"
    run_wf.write_text(
        f"on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n"
        f"      - uses: actions/checkout@{base_sha}\n"
        f"      - run: |\n          cat <<'EOF'\n          uses: foo/bar@v1\n          EOF\n",
        encoding="utf-8",
    )
    run_fails, _ = dr._check_workflow_files(
        tmp_path,
        "diff --git a/.github/workflows/echo.yml b/.github/workflows/echo.yml\n+          uses: foo/bar@v1\n",
    )
    assert run_fails == []

    trav_fails: list[str] = []
    trav_sigs: list[str] = []
    dr._validate_uses_ref(f"actions/../../evil/act@{base_sha}", "wf.yml", trav_fails, trav_sigs)
    assert trav_fails

    sym_wf = wf_dir / "sym.yml"
    sym_wf.symlink_to(run_wf)
    sym_fails, _ = dr._check_workflow_files(
        tmp_path, "diff --git a/.github/workflows/sym.yml b/.github/workflows/sym.yml\n"
    )
    assert any("symlink" in f.lower() for f in sym_fails)

    # 8. tomllib requires-python, Python regex improvements, prose false-positive fix, and abi3 non-list fail-closed
    (tmp_path / "pyproject.toml").write_text(
        '# requires-python = ">=3.14"\n[project]\nrequires-python = ">=3.11"\n',
        encoding="utf-8",
    )
    assert dr._read_repo_python_min_version(tmp_path) == (3, 11, 0)
    upd_pip = dr.DependencyUpdate("demo", "1.0.0", "2.0.0", "pip", "minor")
    assert dr.detect_breaking_changes(upd_pip, "Requires Python >=3.10, !=3.11", "", tmp_path).has_breaking_changes
    assert dr.detect_breaking_changes(upd_pip, "requires-python = '<3.12'", "", tmp_path).has_breaking_changes
    assert dr.detect_breaking_changes(upd_pip, "Support for Python 3.11 was dropped", "", tmp_path).has_breaking_changes
    assert dr.detect_breaking_changes(upd_pip, "Fix crash on Python >=3.12", "", tmp_path).has_breaking_changes is False
    assert (
        dr.detect_breaking_changes(
            upd_pip, "No  breaking changes. 0 breaking changes.", "", tmp_path
        ).has_breaking_changes
        is False
    )

    py_cargo_dir = tmp_path / "rust" / "datagrunt-python"
    py_cargo_dir.mkdir(parents=True)
    (py_cargo_dir / "Cargo.toml").write_text('[dependencies]\npyo3 = { version = "0.30", features = "abi3-py311" }\n')
    mf_fails, mf_sigs = dr._check_datagrunt_manifest_invariants(tmp_path, "", "cargo")
    assert "abi3_py311_missing" in mf_sigs and mf_fails

    # 9. PEP 440 c alias, file:// URI decoding, JSON verdict hardening, and body excerpt merging
    assert dr._is_prerelease_version("13.0.0c1") is True
    assert dr._is_allowed_read_path({"AbsolutePath": f"file://{tmp_path.resolve()}/%2eenv"}, repo_dir=tmp_path) is False
    assert (
        dr._extract_json_verdict('{"has_breaking_changes": true, "has_breaking_changes": false, "confidence": "high"}')
        is None
    )
    assert (
        dr._extract_json_verdict(
            '```json\n{"has_breaking_changes": true, "confidence": "high",}\n```\n'
            '{"has_breaking_changes": false, "confidence": "high"}'
        )
        is None
    )
    assert (
        dr._extract_json_verdict(
            '{"has_breaking_changes": false, "confidence": "low"}\n'
            '```json\n{"has_breaking_changes": false, "confidence": "high"}\n```'
        )
        is None
    )
    long_body = ("a" * 6200) + ("breaking change minor note\n" * 60) + "BREAKING CHANGE: drops Python 3.11\n"
    excerpt = dr._prepare_ai_body_excerpt(long_body)
    assert "drops Python 3.11" in excerpt

    # 10. Ecosystem inference avoids 'actions/' URL false positive
    assert (
        dr._infer_ecosystem_from_files(
            [],
            "Bump pillow from 13.0.0 to 13.1.0",
            "See https://github.com/python-pillow/Pillow/actions/runs/12345",
            repo_dir=tmp_path,
        )
        == "pip"
    )

    # 11. Cargo & pip updaters version precision, strict >, <= and != preservation
    rust_dir = tmp_path / "rust"
    (rust_dir / "Cargo.lock").write_text(
        '[[package]]\nname = "foo"\nversion = "1.2.3-alpha.1"\n',
        encoding="utf-8",
    )
    assert dr._cargo_lock_satisfies_version(rust_dir, "foo", "1.2.3-beta.1") is False

    (rust_dir / "Cargo.lock").write_text(
        '[[package]]\nname = "bar"\nversion = "0.9.0"\n\n[[package]]\nname = "bar"\nversion = "1.5.0"\n',
        encoding="utf-8",
    )
    assert dr._cargo_lock_satisfies_version(rust_dir, "bar", "1.5.0") is False

    toml_post = '[project.optional-dependencies]\ndev = ["demo>=1.2.3"]\n'
    _, _, sat_post = dr._rewrite_pyproject_pip_requirement(toml_post, "demo", "1.2.3.post1")
    assert sat_post is False
    out_gt, _, sat_gt = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["demo>=1.5"]\n', "demo", ">1.5"
    )
    assert sat_gt is False and '">1.5"' in out_gt or "demo>1.5" in out_gt
    out_le_ne, _, _ = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["demo>=1.0,<=1.5,!=1.1"]\n', "demo", "1.2"
    )
    assert "<=1.5" in out_le_ne and "!=1.1" in out_le_ne

    # 12. Issue PR match prefers OPEN over older branch_merged and rejects unknown-ecosystem pkg_merged
    open_ref_pr = {
        "number": 202,
        "title": "Fix #77",
        "body": "Fixes #77",
        "author": {"login": "github-actions[bot]"},
        "state": "OPEN",
        "headRefName": "fix/other-77",
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "isDraft": False,
        "files": [],
    }
    old_merged_branch_pr = {
        "number": 201,
        "title": "Old fix",
        "body": "",
        "author": {"login": "github-actions[bot]"},
        "state": "MERGED",
        "headRefName": "fix/dependabot-issue-77",
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "isDraft": False,
        "files": [],
    }
    matched = dr._find_matching_dependabot_pr(
        77,
        dr.DependencyUpdate("demo", "1.0.0", "1.1.0", "pip", "minor"),
        [old_merged_branch_pr, open_ref_pr],
        repo="pmgraham/datagrunt",
    )
    assert matched is not None and matched["number"] == 202
    assert (
        dr._find_matching_dependabot_pr(
            78,
            dr.DependencyUpdate("demo", "1.0.0", "1.1.0", "unknown", "minor"),
            [
                {
                    "number": 203,
                    "title": "Bump demo from 1.0.0 to 1.1.0",
                    "body": "",
                    "author": {"login": "dependabot[bot]"},
                    "state": "MERGED",
                    "headRefName": "dependabot/cargo/demo-1.1.0",
                    "isCrossRepository": False,
                    "headRepositoryOwner": {"login": "pmgraham"},
                    "isDraft": False,
                    "files": [{"path": "rust/Cargo.lock"}],
                }
            ],
            repo="pmgraham/datagrunt",
        )
        is None
    )

    # 13. _is_issue_already_blocked unblocks stale base= and workflows-push when app token activates
    monkeypatch.setattr(
        dr,
        "_gh_json",
        lambda *a, **kw: [
            [
                {
                    "author": {"login": "github-actions[bot]"},
                    "body": dr._issue_blocked_marker(base_sha, reason_tag="blocked"),
                }
            ]
        ],
    )
    assert dr._is_issue_already_blocked("pmgraham/datagrunt", 42, base_sha=base_sha, gh_env={}) is True
    assert dr._is_issue_already_blocked("pmgraham/datagrunt", 42, base_sha=new_base, gh_env={}) is False

    monkeypatch.setattr(
        dr,
        "_gh_json",
        lambda *a, **kw: [
            [
                {
                    "author": {"login": "github-actions[bot]"},
                    "body": dr._issue_blocked_marker(base_sha, reason_tag="workflows-push"),
                }
            ]
        ],
    )
    monkeypatch.delenv("DEPENDABOT_APP_TOKEN_ACTIVE", raising=False)
    assert dr._is_issue_already_blocked("pmgraham/datagrunt", 42, base_sha=new_base, gh_env={}) is True
    monkeypatch.setenv("DEPENDABOT_APP_TOKEN_ACTIVE", "true")
    assert dr._is_issue_already_blocked("pmgraham/datagrunt", 42, base_sha=new_base, gh_env={}) is False
    monkeypatch.delenv("DEPENDABOT_APP_TOKEN_ACTIVE", raising=False)

    # 14. evaluate-pr --approve-and-merge fails closed without --repo-dir
    b_path = tmp_path / "b585.json"
    a_path = tmp_path / "a585.json"
    o_path = tmp_path / "o585.json"
    b_path.write_text(json.dumps(_make_snapshot(dr, label="before", commit_sha=base_sha).to_dict()))
    a_path.write_text(json.dumps(_make_snapshot(dr, label="after", commit_sha=base_sha).to_dict()))
    monkeypatch.setattr(
        dr,
        "_gh_json",
        lambda *a, **kw: {
            "number": 88,
            "title": "chore(deps): bump libc from 0.2.186 to 0.2.191 in /rust",
            "body": "Patch",
            "author": {"login": "dependabot[bot]"},
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "baseRefName": "main",
            "headRefName": "dependabot/cargo/rust/libc-0.2.191",
            "headRefOid": head_sha,
            "mergeStateStatus": "CLEAN",
            "files": [{"path": "rust/Cargo.lock"}],
            "labels": [],
            "comments": [],
            "state": "OPEN",
        },
    )
    rc_no_dir = dr.main(
        [
            "evaluate-pr",
            "--repo",
            "pmgraham/datagrunt",
            "--pr",
            "88",
            "--before-snapshot",
            str(b_path),
            "--after-snapshot",
            str(a_path),
            "--approve-and-merge",
            "--out-json",
            str(o_path),
        ]
    )
    assert rc_no_dir == 1
    assert "without --repo-dir" in json.loads(o_path.read_text())["summary"]

    # 15. _emit_attention_report emits ::error:: for error items even when fail_on_blocked=False
    summary_file = tmp_path / "step_summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary_file))
    err_rc = dr._emit_attention_report(
        [dr.ResolutionResult("pr", 99, "error", False, False, False, "boom", {})],
        fail_on_blocked=False,
    )
    assert err_rc == 1
    assert "::error::PR #99 (error): boom" in capsys.readouterr().err
    assert "PR #99" in summary_file.read_text(encoding="utf-8")

    # 16. discover --wait-for-bump-only does not call discover_open_dependabot
    monkeypatch.setattr(dr, "_wait_for_bump_version_settle", lambda *a, **kw: None)
    monkeypatch.setattr(
        dr,
        "discover_open_dependabot",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not scan PRs/issues in wait-only mode")),
    )
    assert dr.main(["discover", "--repo", "pmgraham/datagrunt", "--wait-for-bump-only"]) == 0
    assert json.loads(capsys.readouterr().out)["settled"] is True

    # 17. _discover_needs_baseline ignores untrusted/draft PRs on issue branch
    monkeypatch.setattr(
        dr,
        "_gh_json",
        lambda *a, **kw: [
            {
                "number": 500,
                "author": {"login": "external-user"},
                "state": "OPEN",
                "headRefName": "fix/dependabot-issue-77",
                "isDraft": False,
                "isCrossRepository": False,
                "headRepositoryOwner": {"login": "pmgraham"},
                "mergeStateStatus": "CLEAN",
            }
        ],
    )
    assert dr._discover_needs_baseline("pmgraham/datagrunt", {"prs": [], "issues": [77]}, gh_env={}) is True

    # 18. _recover_concurrent_branch_pr blocks untrusted open PR and skips --auto on blocked PR
    monkeypatch.setattr(
        dr,
        "_find_branch_pr",
        lambda *a, **kw: {
            "number": 501,
            "author": {"login": "external-user"},
            "state": "OPEN",
            "headRefName": "fix/dependabot-issue-77",
            "headRefOid": head_sha,
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "labels": [],
            "autoMergeRequest": None,
        },
    )
    rec_untrusted = dr._recover_concurrent_branch_pr("pmgraham/datagrunt", 77, "fix/dependabot-issue-77", gh_env={})
    assert rec_untrusted is not None and rec_untrusted.action == "blocked"

    rec_calls: list[list[str]] = []
    monkeypatch.setattr(
        dr,
        "_find_branch_pr",
        lambda *a, **kw: {
            "number": 502,
            "author": {"login": "github-actions[bot]"},
            "state": "OPEN",
            "headRefName": "fix/dependabot-issue-77",
            "headRefOid": head_sha,
            "isDraft": False,
            "isCrossRepository": False,
            "headRepositoryOwner": {"login": "pmgraham"},
            "labels": [{"name": "blocked"}],
            "autoMergeRequest": None,
        },
    )
    monkeypatch.setattr(dr, "run_command", lambda cmd, **_kw: rec_calls.append(list(cmd)) or (0, "", ""))
    rec_blocked = dr._recover_concurrent_branch_pr("pmgraham/datagrunt", 77, "fix/dependabot-issue-77", gh_env={})
    assert rec_blocked is not None and rec_blocked.action == "linked"
    assert rec_calls == []


def test_issue_589_gh_readonly_retry_and_app_token_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    dr = _load_resolver_module()
    sleeps: list[float] = []
    monkeypatch.setattr(dr.time, "sleep", lambda s: sleeps.append(float(s)))

    # 1. _gh_json retries transient HTTP 503 and succeeds on attempt 2.
    calls_503 = 0

    def fake_503(cmd: list[str], **_kw: object) -> tuple[int, str, str]:
        nonlocal calls_503
        calls_503 += 1
        if calls_503 == 1:
            return (
                1,
                "",
                "gh: No server is currently available to service your request. (HTTP 503)",
            )
        return 0, '{"ok": true}', ""

    monkeypatch.setattr(dr, "run_command", fake_503)
    assert dr._gh_json(["api", "--paginate", "--slurp", "repos/pmgraham/datagrunt/issues?state=open"]) == {"ok": True}
    assert calls_503 == 2
    assert sleeps == [1.0]

    # 2. _gh_json never retries mutating gh api calls (-X POST, -f, --raw-field, etc.).
    for mut_args in (
        ["api", "-X", "POST", "repos/pmgraham/datagrunt/issues/1/comments"],
        ["api", "-XPOST", "repos/pmgraham/datagrunt/issues/1/comments"],
        ["api", "--method=PATCH", "repos/pmgraham/datagrunt/issues/1"],
        ["api", "-f", "body=hi", "repos/pmgraham/datagrunt/issues/1/comments"],
        ["api", "--raw-field=body=hi", "repos/pmgraham/datagrunt/issues/1/comments"],
        ["api", "--input", "payload.json", "repos/pmgraham/datagrunt/issues/1"],
        ["pr", "comment", "1", "--body", "hi"],
    ):
        assert dr._is_retryable_gh_readonly_args(mut_args) is False
    assert dr._is_retryable_gh_readonly_args(["api", "-X", "GET", "repos/pmgraham/datagrunt/issues"]) is True
    assert dr._is_retryable_gh_readonly_args(["pr", "diff", "12", "--repo", "pmgraham/datagrunt"]) is True

    calls_mut = 0
    sleeps.clear()

    def fake_mut_503(cmd: list[str], **_kw: object) -> tuple[int, str, str]:
        nonlocal calls_mut
        calls_mut += 1
        return 1, "", "HTTP 503 Service Unavailable"

    monkeypatch.setattr(dr, "run_command", fake_mut_503)
    with pytest.raises(RuntimeError, match="HTTP 503"):
        dr._gh_json(["api", "-X", "POST", "repos/pmgraham/datagrunt/issues/1/comments"])
    assert calls_mut == 1
    assert sleeps == []

    # 3. _gh_json never retries non-transient HTTP 404.
    calls_404 = 0

    def fake_404(cmd: list[str], **_kw: object) -> tuple[int, str, str]:
        nonlocal calls_404
        calls_404 += 1
        return 1, "", "gh: Not Found (HTTP 404)"

    monkeypatch.setattr(dr, "run_command", fake_404)
    with pytest.raises(RuntimeError, match="HTTP 404"):
        dr._gh_json(["api", "repos/pmgraham/datagrunt/issues/999999"])
    assert calls_404 == 1
    assert sleeps == []

    # 4. _gh_json stops after 3 attempts on persistent HTTP 502.
    calls_502 = 0

    def fake_502(cmd: list[str], **_kw: object) -> tuple[int, str, str]:
        nonlocal calls_502
        calls_502 += 1
        return 1, "", "gh: Bad Gateway (HTTP 502)"

    monkeypatch.setattr(dr, "run_command", fake_502)
    with pytest.raises(RuntimeError, match="HTTP 502"):
        dr._gh_json(["pr", "list", "--repo", "pmgraham/datagrunt"])
    assert calls_502 == 3
    assert sleeps == [1.0, 2.0]

    # 5. _issue_already_has_comment retries transient HTTP 503.
    calls_comments = 0
    sleeps.clear()

    def fake_comments_503(cmd: list[str], **_kw: object) -> tuple[int, str, str]:
        nonlocal calls_comments
        calls_comments += 1
        if calls_comments == 1:
            return 1, "", "HTTP 503 Service Unavailable"
        payload = [[{"body": "<!-- dependabot-resolver:test -->", "user": {"login": "github-actions[bot]"}}]]
        return 0, json.dumps(payload), ""

    monkeypatch.setattr(dr, "run_command", fake_comments_503)
    assert (
        dr._issue_already_has_comment(
            "pmgraham/datagrunt",
            42,
            "<!-- dependabot-resolver:test -->",
            gh_env={},
        )
        is True
    )
    assert calls_comments == 2
    assert sleeps == [1.0]

    # 6. _cmd_evaluate_pr retries transient HTTP 503 on `gh pr diff`.
    before_p = tmp_path / "before.json"
    after_p = tmp_path / "after.json"
    out_p = tmp_path / "out.json"
    snap = dr.VerificationSnapshot(
        label="before",
        commit_sha="a" * 40,
        cargo_clippy_ok=True,
        cargo_fmt_ok=True,
        rust_tests_passed=("t1",),
        rust_tests_failed=(),
        rust_tests_skipped=(),
        py_rust_tests_passed=("t2",),
        py_rust_tests_failed=(),
        py_rust_tests_skipped=(),
        py_fallback_tests_passed=("t3",),
        py_fallback_tests_failed=(),
        py_fallback_tests_skipped=(),
        ruff_ok=True,
        mypy_ok=True,
        smoke_ok=True,
    )
    before_p.write_text(json.dumps(dr.asdict(snap)), encoding="utf-8")
    after_p.write_text(
        json.dumps(dr.asdict(dr.VerificationSnapshot(**{**dr.asdict(snap), "label": "after"}))), encoding="utf-8"
    )
    pr_meta = {
        "number": 88,
        "title": "chore(deps): bump ruff from 0.15.0 to 0.16.0",
        "body": "Bumps ruff from 0.15.0 to 0.16.0.",
        "author": {"login": "app/dependabot", "is_bot": True},
        "isDraft": False,
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "baseRefName": "main",
        "headRefOid": "b" * 40,
        "files": [{"path": "pyproject.toml"}],
        "labels": [],
        "comments": [],
        "state": "OPEN",
    }
    monkeypatch.setattr(dr, "_gh_json", lambda args, **_kw: pr_meta)
    diff_calls = 0
    sleeps.clear()

    def fake_diff_503(cmd: list[str], **_kw: object) -> tuple[int, str, str]:
        nonlocal diff_calls
        if cmd[:3] == ["gh", "pr", "diff"]:
            diff_calls += 1
            if diff_calls == 1:
                return 1, "", "HTTP 503 Service Unavailable"
            return 0, "diff --git a/pyproject.toml b/pyproject.toml\n", ""
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_diff_503)
    dr._cmd_evaluate_pr(
        dr.argparse.Namespace(
            repo="pmgraham/datagrunt",
            pr=88,
            repo_dir="",
            before_snapshot=str(before_p),
            after_snapshot=str(after_p),
            skip_smoke=False,
            use_ai=False,
            approve_and_merge=False,
            dry_run=True,
            out_json=str(out_p),
            breaking_report_json="",
            expected_head_sha="b" * 40,
            expected_base_sha="a" * 40,
            quiet=True,
        )
    )
    assert diff_calls == 2
    assert sleeps == [1.0]

    # 7. Workflow propagates DEPENDABOT_APP_TOKEN_ACTIVE to discover & merge-prs and retries BASE_SHA fetch.
    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    jobs = wf["jobs"]
    discover_step = next(s for s in jobs["discover"]["steps"] if s.get("id") == "discover")
    assert "app-secret-check" in [s.get("id") for s in jobs["discover"]["steps"]]
    assert (
        discover_step.get("env", {}).get("DEPENDABOT_APP_TOKEN_ACTIVE")
        == "${{ steps.app-secret-check.outputs.enabled }}"
    )
    assert "for attempt in 1 2 3" in str(discover_step.get("run", ""))
    merge_step = next(
        s for s in jobs["merge-prs"]["steps"] if s.get("name") == "Sequentially merge verified Dependabot PRs"
    )
    assert (
        merge_step.get("env", {}).get("DEPENDABOT_APP_TOKEN_ACTIVE") == "${{ steps.app-secret-check.outputs.enabled }}"
    )


def test_issue_593_hardening_regressions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dr = _load_resolver_module()
    sha_a = "a" * 40
    sha_b = "b" * 40

    # 1. Clean-status detection rejects negated phrases + second --auto fallback re-checks CI.
    assert dr._is_clean_status_automerge_error("Pull request is not in clean status") is False
    assert dr._is_clean_status_automerge_error("Cannot enable auto-merge: PR does not have clean status") is False
    assert dr._is_clean_status_automerge_error("GraphQL: Pull request is in clean status") is True
    assert dr._is_transient_or_waiting_merge_error("GraphQL: Head branch was modified. Review and try again.") is True

    calls_2nd: list[list[str]] = []

    def fake_2nd_auto(cmd, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        calls_2nd.append(argv)
        if argv[:3] == ["gh", "pr", "checks"]:
            return 8, json.dumps([{"name": "CodeQL", "bucket": "pending"}]), ""
        if argv[:3] == ["gh", "pr", "merge"]:
            if "--auto" in argv:
                return 1, "", "GraphQL: Pull request is in clean status"
            return 1, "", "Required status check 'CI gate' is expected"
        return 0, "", ""

    monkeypatch.setattr(dr.time, "sleep", lambda *_a, **_kw: None)
    monkeypatch.setattr(dr, "run_command", fake_2nd_auto)
    _, merged_2nd, _, err_2nd = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        593,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": sha_a},
        "audit",
        gh_env={},
        ci_verified=True,
    )
    assert merged_2nd is False and err_2nd is not None and "before checks passed" in err_2nd.lower()

    # 2. Post-poll TOCTOU guard aborts before unpinned gh pr review --approve when head moved.
    toctou_calls: list[list[str]] = []

    def fake_toctou(cmd, **_kw: object) -> tuple[int, str, str]:
        argv = list(cmd)
        toctou_calls.append(argv)
        if argv[:3] == ["gh", "pr", "view"]:
            return 0, json.dumps({"state": "OPEN", "isDraft": False, "headRefOid": sha_b, "labels": []}), ""
        if argv[:3] == ["gh", "pr", "review"]:
            raise AssertionError("Must not approve unverified moved head")
        return 0, "", ""

    monkeypatch.setattr(dr, "_wait_for_pr_checks", lambda *a, **kw: (True, "ok"))
    monkeypatch.setattr(dr, "run_command", fake_toctou)
    app_t, merged_t, _, err_t = dr._approve_and_merge_pr(
        "pmgraham/datagrunt",
        594,
        {"author": {"login": "dependabot[bot]"}, "mergeStateStatus": "CLEAN", "headRefOid": sha_a},
        "audit",
        gh_env={},
    )
    assert app_t is False and merged_t is False and err_t is not None and "head branch was modified" in err_t.lower()

    # 3. _is_retryable_gh_readonly_args rejects bundled short/unknown flags in gh api.
    for bad in (
        ["api", "-iXPOST", "repos/a/b/issues"],
        ["api", "-iX", "POST", "repos/a/b/issues"],
        ["api", "-if", "body=hi", "repos/a/b/issues"],
        ["api", "-iF", "body=hi", "repos/a/b/issues"],
        ["api", "--silent", "-iXPOST", "repos/a/b/issues"],
        ["api", "--unknown-flag", "repos/a/b/issues"],
    ):
        assert dr._is_retryable_gh_readonly_args(bad) is False, f"expected False for {bad}"
    assert dr._is_retryable_gh_readonly_args(["api", "-i", "--paginate", "-p", "foo", "repos/a/b"]) is True

    # 4. Custom GitHub App bot login trusted in markers, comments, and stale-block recovery.
    monkeypatch.setenv("DEPENDABOT_APP_BOT_LOGIN", "dg-dependabot-app")
    app_comment = {
        "user": {"login": "dg-dependabot-app[bot]", "type": "Bot"},
        "author_association": "NONE",
        "body": f"<!-- dependabot-resolver:issue-blocked:tag=apply:base={sha_a} -->",
    }
    assert dr._is_trusted_comment_author(app_comment) is True
    assert (
        dr._is_pr_already_blocked(
            {
                "headRefOid": sha_a,
                "labels": [{"name": "needs-human-review"}],
                "comments": [
                    {
                        "author": {"login": "app/dg-dependabot-app"},
                        "body": f"<!-- dependabot-resolver:blocked:head={sha_a}:base={sha_a} -->",
                    }
                ],
            },
            base_sha=sha_b,
        )
        is False
    )

    # 5. _is_issue_already_blocked ignores ci-dispatch and unblocks PR-scoped markers when PR closed or moved.
    monkeypatch.setattr(
        dr,
        "_gh_json",
        lambda args, **kw: (
            [
                [
                    {
                        "user": {"login": "dg-dependabot-app[bot]", "type": "Bot"},
                        "body": f"<!-- dependabot-resolver:issue-blocked:tag=ci-dispatch:base={sha_a} -->",
                    }
                ]
            ]
            if "issues/10/comments" in str(args)
            else (
                [
                    [
                        {
                            "user": {"login": "dg-dependabot-app[bot]", "type": "Bot"},
                            "body": f"<!-- dependabot-resolver:issue-blocked:tag=pr-100-ci-fail:base={sha_a} -->",
                        }
                    ]
                ]
                if "issues/11/comments" in str(args)
                else {"state": "OPEN", "headRefOid": sha_b}
            )
        ),
    )
    assert dr._is_issue_already_blocked("pmgraham/datagrunt", 10, base_sha="", gh_env={}) is False
    assert dr._is_issue_already_blocked("pmgraham/datagrunt", 11, base_sha=sha_b, gh_env={}) is False
    monkeypatch.delenv("DEPENDABOT_APP_BOT_LOGIN", raising=False)

    # 6. Pillow underscore prereleases & invalid suffixes rejected.
    for bad_spec in (
        "Pillow>=13.0.0_a1",
        "Pillow>=13.0.0_dev0",
        "Pillow>=13.0.0a_1",
        "Pillow>=13.0.0_rc1",
        "Pillow>=13.0.0.foo",
    ):
        p_fails: list[str] = []
        p_sigs: list[str] = []
        dr._check_pillow_spec(bad_spec, p_fails, p_sigs)
        assert p_fails and "pillow_security_floor_lowered" in p_sigs, f"expected fail for {bad_spec}"

    # 7. Bare malformed/duplicate-key JSON verdict alongside valid fenced verdict fails closed; no fallback override.
    assert (
        dr._extract_json_verdict(
            '{"has_breaking_changes": true, "has_breaking_changes": false, "confidence": "high"}\n'
            '```json\n{"has_breaking_changes": false, "confidence": "high"}\n```'
        )
        is None
    )
    assert (
        dr._extract_json_verdict(
            '{"has_breaking_changes": true, "reasons": ["breaks"\n'
            '```json\n{"has_breaking_changes": false, "confidence": "high"}\n```'
        )
        is None
    )
    models_called: list[str] = []

    async def fake_contradict(model_name: str, **_kw: object) -> str:
        models_called.append(model_name)
        return (
            '{"has_breaking_changes": true, "confidence": "high"}\n'
            '{"has_breaking_changes": false, "confidence": "high"}'
        )

    monkeypatch.setattr(dr, "_chat_with_model", fake_contradict)
    verdict_c, model_c = asyncio.run(
        dr._run_ai_breaking_change_review_inproc(
            dr.DependencyUpdate("duckdb", "1.0.0", "2.0.0", "pip", "major"),
            "Major",
            "",
            tmp_path,
            models=("gemini-helium", "gemini-4-neon"),
        )
    )
    assert verdict_c is None and model_c == "gemini-helium" and models_called == ["gemini-helium"]

    # 8. file:// query/fragment rejected & nested tool-call paths inspected.
    repo_d = tmp_path / "repo"
    repo_d.mkdir()
    assert dr._is_allowed_read_path({"AbsolutePath": f"file://{repo_d.resolve()}/.env?x=1"}, repo_dir=repo_d) is False
    assert dr._is_allowed_read_path({"AbsolutePath": f"file://{repo_d.resolve()}/.env#frag"}, repo_dir=repo_d) is False
    assert (
        dr._is_allowed_read_path(
            {"path": str(repo_d / "a.txt"), "targets": [{"path": "/etc/passwd"}]},
            repo_dir=repo_d,
        )
        is False
    )
    assert dr._is_allowed_read_path({"path": "a.txt", "cwd": "/etc"}, repo_dir=repo_d) is False

    # 9. requires-python, dropped-Python, PEP 440 epochs, and _parse_version_key ordering.
    (repo_d / "pyproject.toml").write_text('[project]\nrequires-python = ">=3.11"\ndependencies = ["ruff>=0.1"]\n')
    u_pip = dr.DependencyUpdate("demo", "1.0.0", "1.1.0", "pip", "minor")
    for req_txt in (
        "Requires-Python: ==3.11",
        "Requires-Python: ~=3.11.0",
        "Requires Python >=3.11 and <3.14",
        'requires-python = ">=3.11, <=3.15.0"',
        'requires-python = ">=3.11, !=3.15.1"',
        "Drops support for Python 3.10.12 and 3.11",
        "Drops support for Python 3.10 or 3.11",
        "Python 3.11 was dropped",
        "Support for Python 3.10 and 3.11 dropped",
    ):
        assert dr.detect_breaking_changes(u_pip, req_txt, "", repo_d).has_breaking_changes, req_txt
    assert dr._classify_bump("1!1.0.0", "1!2.0.0") == "major"
    assert dr._classify_bump("1!1.0.0", "2!1.0.0") == "major"
    assert dr._parse_version_key("1.0.0-rc.1.dev1") < dr._parse_version_key("1.0.0-rc.1")
    assert dr._parse_version_key("1.0.0-2") < dr._parse_version_key("1.0.0-10")
    assert dr._parse_version_key("1!2.0.0") > dr._parse_version_key("2.0.0")

    # 10. Left-overlapping AI excerpt, octal header, and pure deletion handling.
    body_left = "H" * 6000 + "x" * 500 + "deprecated" + "y" * 500 + "breaking" + "z" * 6000
    exc_left = dr._prepare_ai_body_excerpt(body_left)
    assert "breaking" in exc_left and "deprecated" in exc_left
    _, had_unparsed = dr._extract_changed_workflow_paths_with_status(
        'diff --git "a/\\056github/workflows/\\377.yml" "b/\\056github/workflows/\\377.yml"\n'
    )
    assert had_unparsed is True
    wf_dir = repo_d / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    (wf_dir / "ci.yml").write_text(
        f"on: push\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n"
        f"      - uses: actions/checkout@{sha_a}\n      - run: |\n          uses: evil/action@main\n",
        encoding="utf-8",
    )
    del_fails, _ = dr._check_workflow_files(
        repo_d,
        "diff --git a/.github/workflows/old.yml b/.github/workflows/old.yml\n"
        "deleted file mode 100644\n"
        "diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml\n"
        "+          uses: evil/action@main\n",
    )
    assert del_fails == []

    # 11. Grouped PR max bump promotion and Rust-backed pip package inference.
    grp = dr.parse_dependency_update(
        "Bump the python-deps group with 2 updates",
        "Bumps [foo](https://pypi.org/project/foo) from 1.0.0 to 1.1.0.\n"
        "Bumps [bar](https://pypi.org/project/bar) from 1.0.0 to 2.0.0.",
        [],
    )
    assert grp.bump_type == "major"
    assert (
        dr._infer_ecosystem_from_files(
            [],
            "Bump ruff from 0.15.0 to 0.16.0",
            "See Cargo.toml changes and https://crates.io/crates/ruff_python_formatter",
            repo_dir=repo_d,
        )
        == "pip"
    )

    # 12. Strict _breaking_report_from_dict & VerificationSnapshot.from_dict.
    for bad_rep in ({}, {"has_breaking_changes": 0}, {"has_breaking_changes": True, "reasons": "str"}):
        with pytest.raises(ValueError):
            dr._breaking_report_from_dict(bad_rep)
    with pytest.raises(ValueError):
        dr.VerificationSnapshot.from_dict({"commit_sha": None})

    # 13. _is_missing_label_error excludes HTTP 404, _post_pr_block retries dropped label, ::error:: strips CR/LF.
    assert dr._is_missing_label_error("", "gh: Not Found (HTTP 404)") is False
    label_calls: list[list[str]] = []

    def fake_retry_lbl(cmd, **_kw: object) -> tuple[int, str, str]:
        label_calls.append(list(cmd))
        return 0, "", ""

    monkeypatch.setattr(dr, "run_command", fake_retry_lbl)
    dr._post_pr_block(
        "pmgraham/datagrunt",
        15,
        "msg",
        gh_env={},
        add_label=True,
        marker="<!-- m -->",
        existing_comments=("<!-- m -->",),
        already_labeled=False,
    )
    assert len(label_calls) == 1 and label_calls[0][:3] == ["gh", "pr", "edit"]
    dr._emit_attention_report(
        [dr.ResolutionResult("pr", 15, "error", False, False, False, "line1\r\n::warning::evil", {})],
        fail_on_blocked=False,
    )
    err_out = capsys.readouterr().err
    assert "\r" not in err_out.strip() and "\n" not in err_out.strip()

    # 14. Partial pull_request CI checks on .github/ issue PR return pending, not fail.
    monkeypatch.setattr(
        dr,
        "_query_pr_checks",
        lambda *a, **kw: ("pass", "partial", [{"name": "wheel matrix / sdist", "bucket": "pass"}]),
    )
    st_partial, _ = dr._inspect_and_sync_issue_pr_ci(
        "pmgraham/datagrunt",
        77,
        {
            "headRefName": "fix/dependabot-issue-77",
            "headRefOid": sha_a,
            "isCrossRepository": False,
            "files": [{"path": ".github/workflows/ci.yml"}],
        },
        gh_env={},
    )
    assert st_partial == "pending"

    # 15. Nested-bracket pytest verbose & cargo binary namespacing + ignored reason.
    pv_p, pv_f, _ = dr.parse_pytest_verbose(
        "[gw0] PASSED tests/test_a.py::test_x[a[0]]\nFAILED tests/test_a.py::test_y[b[1]] - AssertionError\n"
    )
    assert pv_p == ("tests/test_a.py::test_x[a[0]]",)
    assert pv_f == ("tests/test_a.py::test_y[b[1]]",)
    c_p, _, c_s = dr.parse_cargo_test_output(
        "Running unittests src/lib.rs (target/debug/deps/crate_a-0123456789abcdef)\n"
        "test tests::smoke ... ok\n"
        "Running unittests src/lib.rs (target/debug/deps/crate_b-fedcba9876543210)\n"
        "test tests::smoke ... ok\n"
        "test tests::slow ... ignored, flaky on CI\n"
    )
    assert c_p == ("crate_a::tests::smoke", "crate_b::tests::smoke")
    assert c_s == ("crate_b::tests::slow",)

    # 16. _is_clean_baseline_snapshot rejects failing tests or empty suites.
    assert dr._is_clean_baseline_snapshot(_make_snapshot(dr)) is True
    assert dr._is_clean_baseline_snapshot(_make_snapshot(dr, rust_tests_failed=("a",))) is False
    assert dr._is_clean_baseline_snapshot(_make_snapshot(dr, rust_tests_passed=())) is False

    # 17. _rewrite_pyproject_pip_requirement fixes <=/< inversion, prerelease upper bounds, and strict > floor.
    _, _, sat_inv = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["mypy>=1.14,<2.5"]\n', "mypy", ">=1.14,<=2.6"
    )
    assert sat_inv is False
    _, _, sat_inv2 = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["mypy>=1.14,<=2.5"]\n', "mypy", ">=1.14,<2.6"
    )
    assert sat_inv2 is False
    _, _, sat_exact = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["mypy>=1.14,<=2.5"]\n', "mypy", ">=1.14,<=2.5"
    )
    assert sat_exact is True
    _, _, sat_pre = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["mypy>=1.14,<2.0rc1"]\n', "mypy", ">=1.14,<2.0"
    )
    assert sat_pre is False
    out_gt_keep, _, sat_gt = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["mypy>1.0,<2.0"]\n', "mypy", ">=0.9.0,<2.0"
    )
    assert sat_gt is True and ">1.0" in out_gt_keep

    # 18. _find_matching_dependabot_pr ignores unrelated 'PR #42' mentions and normalizes PEP 503 names.
    unrelated_pr = {
        "number": 12,
        "title": "fix(deps): resolve #99",
        "body": "Audit note: unrelated to PR #42",
        "author": {"login": "github-actions[bot]"},
        "headRefName": "fix/dependabot-issue-99",
        "isCrossRepository": False,
        "state": "OPEN",
    }
    assert (
        dr._find_matching_dependabot_pr(
            42, dr.DependencyUpdate("pillow", "13.0.0", "13.1.0", "pip", "minor"), [unrelated_pr]
        )
        is None
    )
    md_pr = {
        "number": 13,
        "title": "chore(deps-dev): bump markdown-it-py from 4.2.0 to 4.3.0",
        "body": "",
        "author": {"login": "dependabot[bot]"},
        "isCrossRepository": False,
        "headRepositoryOwner": {"login": "pmgraham"},
        "state": "OPEN",
        "files": [{"path": "pyproject.toml"}],
    }
    assert (
        dr._find_matching_dependabot_pr(
            44, dr.DependencyUpdate("markdown_it_py", "4.2.0", "4.3.0", "pip", "minor"), [md_pr]
        )
        is not None
    )
    assert (
        dr._pr_title_matches_target_version(
            "chore(deps-dev): update mypy requirement from <2.5,>=1.14 to >=1.14,<2.6",
            "",
            ["pyproject.toml"],
            "<2.6,>=1.14",
        )
        is True
    )
    assert (
        dr._pr_title_matches_target_version(
            "Update foo requirement from >=1.0, <2.0 to >=1.5, <2.0",
            "",
            ["pyproject.toml"],
            ">=1.0,<2.0",
        )
        is False
    )

    # 19. Workflow filters cancelled workflow_run events on fix/dependabot-issue-* and propagates app slug.
    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    assert "conclusion != 'cancelled'" in str(wf["concurrency"]["group"])
    assert "conclusion != 'cancelled'" in str(wf["jobs"]["discover"]["if"])
    for job_name in ("resolve-issue", "discover", "merge-prs", "sweep-issues"):
        env_map = wf["jobs"][job_name]["steps"][-1].get("env", {})
        assert env_map.get("DEPENDABOT_APP_BOT_LOGIN") == "${{ steps.app-token.outputs.app-slug }}"


def test_issue_595_resolver_round_3_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dr = _load_resolver_module()
    sha_a = "a" * 40
    sha_b = "b" * 40

    # 1. Comma-space version ranges, semicolon markers, and grouped Updates lines.
    u_major = dr.parse_dependency_update(
        "Bump foo requirement from >=1.0, <2.0 to >=1.1, <3.0",
        "",
        ["pyproject.toml"],
    )
    assert u_major.to_version == ">=1.1, <3.0" and u_major.bump_type == "major"
    u_patch = dr.parse_dependency_update(
        "Bump foo requirement from >=1.0.0, <2.0.0 to >=1.0.1, <3.0.0",
        "",
        ["pyproject.toml"],
    )
    assert u_patch.bump_type == "major"
    u_marker = dr.parse_dependency_update(
        'Bump foo requirement from >=1.0; python_version < "3.12" to >=2.0; python_version < "3.12"',
        "",
        ["pyproject.toml"],
    )
    assert u_marker.bump_type == "major"
    u_grouped = dr.parse_dependency_update(
        "Bump the python-deps group with 2 updates",
        "Updates `foo` from 1.0.0 to 2.0.0\nUpdates `bar` from 1.0.0 to 1.0.1",
        ["pyproject.toml"],
    )
    assert u_grouped.package == "foo" and u_grouped.bump_type == "major"
    u_body_range = dr.parse_dependency_update(
        "Bump group",
        "Bumps [foo](https://example.com) from >=1.0, <2.0 to >=2.0, <3.0.",
        ["pyproject.toml"],
    )
    assert u_body_range.to_version == ">=2.0, <3.0" and u_body_range.bump_type == "major"

    # 2. CalVer / mixed digest classification, multi-!= bump comparison, and Cargo host precedence.
    assert dr._classify_bump("20240101", "20250101") == "major"
    assert dr._classify_bump("1.0.0", "1234567") != "digest"
    assert dr._classify_bump(">=1.0,!=1.5,!=1.6,!=1.8", ">=1.0,!=2.5,!=1.6,!=1.7") == "major"
    assert (
        dr._infer_ecosystem_from_files(
            [],
            "Bump maturin from 1.7.0 to 1.8.0",
            "See https://crates.io/crates/maturin and Cargo.toml",
        )
        == "cargo"
    )

    # 3. Case-insensitive uses keys, DAG memoization, depth-5 action path detection, and m_uu split.
    wf_path = tmp_path / ".github" / "workflows" / "ci.yml"
    wf_path.parent.mkdir(parents=True)
    wf_path.write_text("jobs:\n  t:\n    steps:\n      - Uses: evil/action@main\n", encoding="utf-8")
    uses_vals = dr._iter_yaml_uses_values({"jobs": {"t": {"steps": [{"Uses": "evil/action@main"}]}}}, "ci.yml")
    assert uses_vals == [("evil/action@main", "ci.yml.jobs.t.steps[0].Uses")]
    assert dr._USES_RE.match("      - USES: evil/action@main") is not None
    shared: dict[str, object] = {"run": "echo ok"}
    dag: dict[str, object] = {"s0": [shared, shared]}
    for i in range(1, 28):
        dag[f"s{i}"] = [dag[f"s{i - 1}"], dag[f"s{i - 1}"]]
    assert dr._iter_yaml_uses_values(dag, "dag.yml") == []
    paths_d5, unparsed_d5 = dr._extract_changed_workflow_paths_with_status(
        "diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml\n"
        "diff --git a/.github/actions/foo/bar/action.yml b/.github/actions/foo/bar/action.yml\n"
    )
    assert paths_d5 == [".github/workflows/ci.yml"] and unparsed_d5 is True
    paths_sp, unparsed_sp = dr._extract_changed_workflow_paths_with_status(
        "diff --git a/README.md b/.github/workflows/a b/c.yml\n"
    )
    assert paths_sp == [] and unparsed_sp is True
    paths_sp2, unparsed_sp2 = dr._extract_changed_workflow_paths_with_status(
        "diff --git a/README.md b/.github/workflows/a b.yml\n"
    )
    assert paths_sp2 == [".github/workflows/a b.yml"] and unparsed_sp2 is False

    # 4. Dropped-Python patch / <4.0 / passive forms and breaking-change hyphenated phrase.
    assert "3.11" in dr._iter_dropped_python_versions("Removed Python <3.11.5")
    assert "3.15" in dr._iter_dropped_python_versions("Drops support for Python <4.0")
    assert "3.11" in dr._iter_dropped_python_versions("Python 3.11 support dropped")
    brk_repo = tmp_path / "brk"
    brk_repo.mkdir()
    (brk_repo / "pyproject.toml").write_text('[project]\nrequires-python = ">=3.11"\n', encoding="utf-8")
    brk_upd = dr.DependencyUpdate("foo", "1.0.0", "1.1.0", "pip", "minor")
    assert dr.detect_breaking_changes(brk_upd, "breaking-change: dropped API", "", brk_repo).has_breaking_changes
    assert dr.detect_breaking_changes(brk_upd, "Removed Python <3.11.5", "", brk_repo).has_breaking_changes
    assert dr.detect_breaking_changes(brk_upd, "Python 3.11 support dropped", "", brk_repo).has_breaking_changes

    # 5. Env-marker 3.15.1+ probe and Pillow local version rejection on >=.
    assert dr._env_marker_excludes_py311("python_full_version <= '3.15'") is True
    p_fails: list[str] = []
    p_sigs: list[str] = []
    dr._check_pillow_spec("pillow>=13.0.0+local1", p_fails, p_sigs)
    assert p_fails and "pillow_security_floor_lowered" in p_sigs

    # 6. Nested JSON verdict detection, metadata merging, and AI excerpt keyword anchoring.
    verdict, saw = dr._extract_json_verdict_with_status(
        '{"outer": {"has_breaking_changes": true, "confidence": "high"}}\n'
        '{"has_breaking_changes": false, "confidence": "high"}'
    )
    assert verdict is None and saw is True
    merged_v, _ = dr._extract_json_verdict_with_status(
        '{"has_breaking_changes": false, "confidence": "high", "signals": ["a"], "reasons": ["r1"]}\n'
        '{"has_breaking_changes": false, "confidence": "high", "signals": ["b"], "reasons": ["r2"]}'
    )
    assert merged_v is not None and merged_v["signals"] == ["a", "b"] and merged_v["reasons"] == ["r1", "r2"]
    tail = ("x" * 1000) + "breaking" + ("y" * 1000)
    big_body = ("h" * 6000) + (
        ("breaking" + "z" * 1500)
        + ("breaking" + "w" * 1500)
        + ("breaking" + "q" * 1500)
        + ("breaking" + "m" * 1500)
        + tail
    )
    excerpt = dr._prepare_ai_body_excerpt(big_body, max_chars=12000)
    assert excerpt.count("breaking") >= 4

    # 7. _is_transient_or_waiting_merge_error rejects failing CI checks mentioning timeout.
    assert dr._is_transient_or_waiting_merge_error("Failing CI checks: wheel matrix timed out") is False

    # 8. _is_blocking_attention_result surfaces merged results marked needs_attention.
    assert (
        dr._is_blocking_attention_result(
            dr.ResolutionResult("issue", 5, "merged", False, True, False, "close failed", {"needs_attention": True})
        )
        is True
    )

    # 9. breaking-no-ai marker and base=unknown issue marker handling.
    no_ai_mark = dr._blocked_marker(sha_a, sha_b, breaking=True, use_ai=False)
    assert ":breaking-no-ai -->" in no_ai_mark
    no_ai_pr = {
        "headRefOid": sha_a,
        "labels": [{"name": "blocked"}],
        "comments": [{"author": {"login": "github-actions[bot]"}, "body": no_ai_mark}],
    }
    assert dr._is_pr_already_blocked(no_ai_pr, base_sha=sha_b, use_ai=False) is True
    assert dr._is_pr_already_blocked(no_ai_pr, base_sha=sha_b, use_ai=True) is False
    expected_unknown_mark = "<!-- dependabot-resolver:issue-blocked:tag=pr-1-dirty -->"
    assert dr._issue_blocked_marker("unknown", reason_tag="pr-1-dirty") == expected_unknown_mark
    legacy_unknown_mark = "<!-- dependabot-resolver:issue-blocked:tag=pr-1-dirty:base=unknown -->"
    assert dr._ISSUE_BLOCKED_MARKER_PARSE_RE.search(legacy_unknown_mark) is not None

    # 10. _is_trusted_candidate_pr_for_issue rejects missing owner and indeterminate Dependabot origin.
    assert (
        dr._is_trusted_candidate_pr_for_issue(
            {"author": {"login": "dependabot[bot]"}, "isDraft": False},
            12,
            repo="pmgraham/datagrunt",
        )
        is False
    )

    # 11. _pr_title_matches_target_version rejects Revert titles.
    assert (
        dr._pr_title_matches_target_version(
            'Revert "Bump foo from 1.0.0 to 1.2.3"', "", ["pyproject.toml"], "1.2.3"
        )
        is False
    )

    # 12. _cargo_lock_satisfies_version checks compat series of from_version.
    cargo_dir = tmp_path / "rust"
    cargo_dir.mkdir()
    (cargo_dir / "Cargo.lock").write_text(
        '[[package]]\nname = "foo"\nversion = "1.0.5"\n\n[[package]]\nname = "foo"\nversion = "2.0.1"\n',
        encoding="utf-8",
    )
    assert dr._cargo_lock_satisfies_version(cargo_dir, "foo", "2.0.0", from_version="1.0.2") is False

    # 13. _rewrite_pyproject_pip_requirement supports !=, epochs, local versions, and strict > compound specs.
    out_ne, cnt_ne, _ = dr._rewrite_pyproject_pip_requirement(
        '[project]\ndependencies = ["foo>=1.5,!=1.6"]\n', "foo", "1.7"
    )
    assert cnt_ne == 1 and '"foo>=1.7,!=1.6"' in out_ne
    out_ep, cnt_ep, _ = dr._rewrite_pyproject_pip_requirement(
        '[project]\ndependencies = ["foo>=1!1.0"]\n', "foo", "1!2.0"
    )
    assert cnt_ep == 1 and '"foo>=1!2.0"' in out_ep
    out_loc, cnt_loc, _ = dr._rewrite_pyproject_pip_requirement(
        '[project]\ndependencies = ["foo>=1.0+cpu"]\n', "foo", "1.2"
    )
    assert cnt_loc == 1 and '"foo>=1.2"' in out_loc
    out_rt_ne, _, _ = dr._rewrite_pyproject_pip_requirement(
        '[project]\ndependencies = ["foo>=1.0,<2.0"]\n', "foo", ">=1.5,<2.0,!=1.6"
    )
    assert '"foo>=1.5,!=1.6"' in out_rt_ne
    _, _, sat_dev_ne = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["ruff>=1.5,<2.0"]\n',
        "ruff",
        ">=1.5,<2.0,!=1.6",
    )
    assert sat_dev_ne is False
    out_rt_gt, _, _ = dr._rewrite_pyproject_pip_requirement(
        '[project]\ndependencies = ["foo>=1.0"]\n', "foo", ">1.5,<2.0"
    )
    assert '"foo>1.5"' in out_rt_gt
    out_dev_gt, _, _ = dr._rewrite_pyproject_pip_requirement(
        '[project.optional-dependencies]\ndev = ["ruff>=1.0,<1.8"]\n',
        "ruff",
        "<2.0,>1.5",
    )
    assert '"ruff>1.5,<2.0"' in out_dev_gt

    # 14. GitHub Action updater handles SHA targets and bare integer comments without false downgrade skip.
    new_sha = "2f8e1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f"
    monkeypatch.setattr(dr, "_resolve_github_action_commit_sha", lambda *a, **kw: new_sha)
    wf_real = tmp_path / ".github" / "workflows" / "act.yml"
    wf_real.write_text("steps:\n  - uses: actions/checkout@v4 # 123\n", encoding="utf-8")
    ok_int, msg_int = dr._apply_deterministic_issue_update(
        tmp_path,
        dr.DependencyUpdate("actions/checkout", "v4", "v5.0.0", "github-actions", "major"),
        repo="pmgraham/datagrunt",
        gh_env={},
    )
    assert ok_int is True and new_sha in wf_real.read_text(encoding="utf-8") and "Pinned" in msg_int
    wf_real.write_text("steps:\n  - uses: actions/checkout@v4 # v4\n", encoding="utf-8")
    ok_sha, msg_sha = dr._apply_deterministic_issue_update(
        tmp_path,
        dr.DependencyUpdate("actions/checkout", "v4", new_sha, "github-actions", "digest"),
        repo="pmgraham/datagrunt",
        gh_env={},
    )
    assert ok_sha is True and new_sha in wf_real.read_text(encoding="utf-8") and "Pinned" in msg_sha
    wf_real.write_text("steps:\n  - uses: actions/checkout@v5 # v5\n", encoding="utf-8")
    ok_dn, msg_dn = dr._apply_deterministic_issue_update(
        tmp_path,
        dr.DependencyUpdate("actions/checkout", "v5", "v4.0.0", "github-actions", "major"),
        repo="pmgraham/datagrunt",
        gh_env={},
    )
    assert ok_dn is False and "downgrading" in msg_dn.lower()

    # 15. _find_branch_pr strict mode raises on error and returns CLOSED PRs.
    monkeypatch.setattr(dr, "_gh_json", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("HTTP 503")))
    with pytest.raises(RuntimeError):
        dr._find_branch_pr("pmgraham/datagrunt", "fix/dependabot-issue-9", gh_env={}, strict=True)
    rec_err = dr._recover_concurrent_branch_pr(
        "pmgraham/datagrunt", 9, "fix/dependabot-issue-9", gh_env={}, strict=True
    )
    assert rec_err is not None and rec_err.action == "blocked" and rec_err.details.get("deferred") is True
    monkeypatch.setattr(
        dr,
        "_gh_json",
        lambda *a, **kw: [
            {
                "number": 99,
                "state": "CLOSED",
                "isCrossRepository": False,
                "headRepositoryOwner": {"login": "pmgraham"},
                "author": {"login": "github-actions[bot]"},
            }
        ],
    )
    rec_closed = dr._recover_concurrent_branch_pr(
        "pmgraham/datagrunt", 9, "fix/dependabot-issue-9", gh_env={}, strict=True
    )
    assert (
        rec_closed is not None
        and rec_closed.action == "blocked"
        and rec_closed.details.get("needs_attention") is True
    )

    # 16. _is_clean_baseline_snapshot requires smoke_ok and valid commit_sha.
    assert dr._is_clean_baseline_snapshot(_make_snapshot(dr, smoke_ok=False)) is False
    assert dr._is_clean_baseline_snapshot(_make_snapshot(dr, commit_sha="unknown")) is False

    # 17. Workflow timeouts raised and discover passes --use-ai when Gemini key is present.
    wf = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    assert wf["jobs"]["resolve-issue"]["timeout-minutes"] == 60
    assert wf["jobs"]["sweep-prs"]["timeout-minutes"] == 45
    assert wf["jobs"]["sweep-issues"]["timeout-minutes"] == 60
    disc_step = wf["jobs"]["discover"]["steps"][-1]
    assert disc_step["env"]["HAS_GEMINI_KEY"] == "${{ secrets.GEMINI_API_KEY != '' }}"
    assert "--use-ai" in disc_step["run"]
