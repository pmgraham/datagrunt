---
name: dependabot-auto-resolve
description: Parallel Dependabot PR and issue auto-resolver enforcing a zero-functional-loss before/after verification invariant and breaking-change gate via scripts/dependabot_resolver.py.
---

# Dependabot Auto-Resolve Skill

Use `scripts/dependabot_resolver.py` to discover, verify, and resolve Dependabot pull requests and issues in parallel for `pmgraham/datagrunt` without regressing Rust (`datagrunt-core` / `datagrunt-python`), Python (both default Rust backend and `DATAGRUNT_DISABLE_RUST=1` fallback), type/ABI checks, or wheel smoke tests.

## Safety & Invariants Enforced

1. **Trust & Containment Gates**:
   - PRs must originate from `dependabot[bot]` or `app/dependabot`, must explicitly have `isDraft=false`, `isCrossRepository=false`, and `headRepositoryOwner.login` matching the repository owner.
   - Issues must originate from Dependabot or carry the `dependabot` label from an `OWNER`, `MEMBER`, or `COLLABORATOR`.
   - Changed files are strictly contained per ecosystem (`pip`, `cargo`, `github-actions`), rejecting path traversal and unexpected file edits.
2. **Zero-Functional-Loss Before/After Invariant**:
   - Captures a `before` snapshot (`origin/<baseRef>`) and an `after` snapshot (trial merge onto `origin/<baseRef>` in an isolated `git worktree` with its own `.venv`).
   - Verifies `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check`, `pytest` under both Rust and `DATAGRUNT_DISABLE_RUST=1` fallback backends (including `no_cover` tests and `--cov-fail-under=95`), `ruff check src tests scripts/dependabot_resolver.py`, `ruff format --check .`, `mypy`, `python -m mypy.stubtest datagrunt._native --ignore-positional-only`, and `scripts/smoke_wheel.py` + `python -m datagrunt --help`.
   - Blocks merge if `before` failed to establish a baseline, any test fails in `after`, any previously passing test disappears (`set(before) <= set(after)`), or any lint/type/ABI/smoke check fails. Re-verifies automatically if `main` advances during parallel verification.
3. **Breaking-Change Gate**:
   - Scans PR descriptions/release notes for breaking-change markers and incompatible Python requirements against `pyproject.toml` (`requires-python = ">=3.11"`).
   - Enforces `abi3-py311` in `rust/datagrunt-python/Cargo.toml` and datagrunt's library dependency policy (rejecting unexpected upper bounds on runtime dependencies or lowering `Pillow>=13.0.0`).
   - Verifies `.github/workflows/*.yml` changes match the repository action allowlist, 40-char commit SHA pinning, and valid YAML structure.
   - Optionally invokes a read-only, subprocess-isolated Antigravity SDK review (`--use-ai`, `gemini-4-hydrogen` -> `gemini-4-neon` fallback, allowlisted env with zero GitHub/Git tokens) when `GEMINI_API_KEY` or `USE_VERTEX` is configured, failing closed on confirmed, low-confidence, or inconclusive verdicts.

## CLI Workflows

### 1. Discover open trusted Dependabot PRs and issues
```bash
python3 scripts/dependabot_resolver.py discover --repo pmgraham/datagrunt --skip-blocked
```

- `--skip-blocked` omits PRs and issues already marked as blocked so repeated runs do not spin on unchanged failures.
- Conflicting PRs trigger a single `@dependabot rebase` request per `headRefOid` before escalating to human review if the conflict persists.

### 2. Parallel dry-run sweep across all open PRs and issues
```bash
python3 scripts/dependabot_resolver.py sweep \
  --repo pmgraham/datagrunt \
  --repo-dir . \
  --max-workers 8 \
  --dry-run
```

### 3. Live parallel sweep (with optional AI review on major/marked updates)
```bash
python3 scripts/dependabot_resolver.py sweep \
  --repo pmgraham/datagrunt \
  --repo-dir . \
  --max-workers 8 \
  --use-ai \
  --fail-on-blocked
```

### 4. Resolve a single PR or issue
```bash
python3 scripts/dependabot_resolver.py resolve-pr --repo pmgraham/datagrunt --pr 123 --repo-dir . --dry-run
python3 scripts/dependabot_resolver.py resolve-issue --repo pmgraham/datagrunt --issue 124 --repo-dir . --dry-run
```

### 5. Parallel CI workflow pipeline (`baseline` + `sweep-prs` -> `merge-prs` -> `sweep-issues`)
When running in GitHub Actions (`.github/workflows/dependabot-auto-resolve.yml`) or across large batches:
```bash
python3 scripts/dependabot_resolver.py snapshot --repo-dir . --label before --out /tmp/baseline.json
python3 scripts/dependabot_resolver.py resolve-pr --repo pmgraham/datagrunt --pr 123 --repo-dir . --after-only --dry-run --snapshot-dir /tmp/pr-snapshots --out-json /tmp/pr-snapshots/result-123.json
python3 scripts/dependabot_resolver.py merge-prs --repo pmgraham/datagrunt --prs-json '[123]' --repo-dir . --snapshot-dir /tmp/pr-snapshots --baseline-snapshot /tmp/baseline.json --wait-for-bump --max-runtime-seconds 2700 --fail-on-blocked
```
- `baseline` runs when either PRs or issues are queued, in parallel with each `resolve-pr --after-only` shard; `merge-prs` serializes verification against the shared baseline tree cache, re-verifies only if `main` actually moved, waits for `Bump Version` (`--wait-for-bump`) before evaluating subsequent PRs, and exits non-zero (`--fail-on-blocked`) when maintainer attention is required (exempting 1st-attempt `@dependabot rebase` triggers and runtime-budget deferrals).
- For Dependabot issues, `resolve-issue` reuses `--baseline-snapshot` when `main` matches, links open matching PRs (monitoring self-opened `fix/dependabot-issue-<N>` PRs: refreshing `DIRTY` conflicts, escalating CI failures, merging on passing CI, and ensuring `--auto` merge while pending), closes already-satisfied zero-diff issues cleanly, and on newly opened fix PRs dispatches CI + enables `--auto` squash-merge when pending required checks remain.

### 6. Snapshot & Evaluate Gate
```bash
python3 scripts/dependabot_resolver.py snapshot --repo-dir . --label before --out before.json
python3 scripts/dependabot_resolver.py snapshot --repo-dir . --label after --out after.json
python3 scripts/dependabot_resolver.py evaluate-pr \
  --repo pmgraham/datagrunt \
  --pr 123 \
  --repo-dir . \
  --before-snapshot before.json \
  --after-snapshot after.json \
  --approve-and-merge \
  --out-json result.json
```
