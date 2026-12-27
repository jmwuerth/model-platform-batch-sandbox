## Summary

<!-- What changed and why? Link related issues/ADRs (e.g., docs/ADR-001.md). -->

## Golden Rules Checklist

- [ ] Skew safety verified (salting/AQE preserved; no unvetted Python row `@udf`s)
- [ ] DLQ & negative tests updated (`is_poison` routing and `pytest` assertions intact)
- [ ] Slurm cgroup limits respected (`--driver-memory` at 50–60% of `--mem`; thread env vars pinned)
- [ ] Local `pytest -v` and GitHub Actions `qa-gate` pass

## Notes

<!-- Include DLQ counts, resource settings, or rollout/rollback considerations. -->
