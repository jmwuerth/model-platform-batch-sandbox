## Summary

<!-- What changed and why? Link related issues/ADRs (e.g., docs/ADR-001.md). -->

## Golden Rules Checklist

- [ ] Skew safety verified (salting/AQE preserved; no unvetted Python row `@udf`s)
- [ ] DLQ & negative tests updated (`is_poison` routing and `pytest` assertions intact)
- [ ] Slurm cgroup limits respected (`--driver-memory` at 50–60% of `--mem`; thread env vars pinned)
- [ ] Static checks (`ruff`, `bandit`, `pip-audit`) pass and coverage meets or exceeds the **80% floor** (`pytest --cov=platform_jobs --cov-fail-under=80`)
- [ ] Dual-control governance or infrastructure edits (`AGENTS.md`, `.github/workflows/`, `pyproject.toml`, `slurm/*.sbatch`) are flagged for explicit `CODEOWNERS` review
- [ ] Local `pytest -v` and GitHub Actions `qa-gate`, `CodeQL`, and `Secret Scan` pass

## Notes

<!-- Include DLQ counts, resource settings, or rollout/rollback considerations. -->
