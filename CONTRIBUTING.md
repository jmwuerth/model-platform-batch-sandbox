# Contributing

This repository is a template for production-grade PySpark feature engineering on shared Slurm/HPC clusters. Changes should preserve the Golden Rules in `AGENTS.md` and the architectural rationale in `docs/ADR-001.md`.

## Prerequisites

- Python >= 3.11
- Java 17 (required by PySpark locally and in CI)
- `uv` or `pip` for dependency installation

## Local inner loop

Run these before opening a PR (they mirror the `qa-gate` in `.github/workflows/ci.yml`):

```bash
python3 -m venv .venv && source .venv/bin/activate
python -m pip install --upgrade pip "setuptools>=84.1.0"
pip install --require-hashes -r requirements.lock
pip install --no-deps -e .

# Lint / formatting
ruff check .

# Static security (SAST) and dependency audit (SCA)
bandit -r src/
pip-audit

# Full PySpark integration suite with 80%+ coverage floor
PYTHONPATH=src pytest -v --cov=platform_jobs --cov-report=term-missing --cov-fail-under=80

# Local Slurm-wrapper smoke test (falls back to local[2] without Slurm)
bash slurm/run_feature_job.sbatch
```

If you change dependencies in `pyproject.toml` or CI tool requirements, regenerate the hash-pinned lockfile (see `AGENTS.md` / Golden Rule 6) and commit `requirements.lock`.

## Golden Rules (must hold for every change)

1. **Stay inside the JVM.** Use native `pyspark.sql.functions` / Spark SQL expressions. Do not add row-level Python `@udf` / `@pandas_udf` without an ADR and benchmark.
2. **Never drop bad records silently.** Read with explicit schema + `PERMISSIVE` + `_corrupt_record`. Route `is_poison` rows (corrupt parse, null required fields, negative `amount`) to the Parquet DLQ (`data/dlq/poison`) with `raw_record` and `quarantined_at`; never use `FAILFAST` or `DROPMALFORMED`.
3. **Respect Slurm cgroup limits.** Keep `--driver-memory` at ~50% of `#SBATCH --mem` (leave headroom for off-heap/native/Py4J/OS). Pin `OMP_NUM_THREADS` and `OPENBLAS_NUM_THREADS` to `${SLURM_CPUS_PER_TASK}` and launch with `--master "local[${SLURM_CPUS_PER_TASK}]"`.
4. **Skew-safe keys.** Use two-stage salting for hot `account_id` aggregations and keep AQE skew-join enabled (`spark.sql.adaptive.*`).
5. **Negative test coverage.** Any change to ingestion/validation/aggregation must keep/extend tests for malformed JSON, negative `amount`, and null/missing required fields, asserting exact `quarantined_records` counts and DLQ output using isolated `tmp_path` fixtures.
6. **Hash-pinned supply chain.** Never bypass `pip install --require-hashes -r requirements.lock` or commit unpinned/hashless dependencies.

## Pull request expectations

- One logical change per PR; keep docs truthful (`README.md`, `docs/ADR-001.md`, `docs/RUNBOOK.md`) when behavior or operations change.
- Include the commands you ran and their outcomes in the PR description (use `.github/pull_request_template.md`).
- Ensure `qa-gate` and the security workflows (CodeQL, secret scan, dependency review, SBOM as applicable) are green before merge.
- Changes to `AGENTS.md`, `.github/workflows/`, `pyproject.toml`, `requirements.lock`, or `slurm/*.sbatch` require explicit CODEOWNERS sign-off (see `.github/CODEOWNERS`).

## Template consumers (Day 1)

If you created a repo from this template, complete the Day-1 checklist in `README.md` first: update CODEOWNERS, rename the package/module if desired, define your schema/`is_poison` rules, and tune Slurm memory/CPU with the 50% driver-memory split.
