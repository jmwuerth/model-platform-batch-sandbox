# Agent Guardrails — Model Platform Batch Sandbox

This repository is the **upstream feature-engineering layer** for a nightly banking ML platform. It reads raw, unvalidated NDJSON event logs, quarantines bad rows, and writes date-partitioned Parquet features (`data/curated/features`) for separate downstream training and batch-scoring jobs. **It never trains, scores, or updates models.**

Stack: Python >= 3.11, PySpark >= 3.5, Java 17, Slurm (`batch-prod`), GitHub Actions (`.github/workflows/ci.yml`, job `qa-gate`).

These rules are mandatory for every agent session and code change. Architecture rationale: `docs/ADR-001.md`; incident triage: `docs/RUNBOOK.md`; PR checklist: `.github/pull_request_template.md`.

## Golden Rules

### 1. Stay inside the JVM — no unvetted row-level Python UDFs
- Write transformations with native `pyspark.sql.functions` (and Spark SQL expressions) so Catalyst/Tungsten executes them in-JVM.
- Do **not** introduce Python `@udf` / `@pandas_udf` row-by-row functions: they force Python serialization per row, defeat Catalyst optimization, and cause worker memory spikes.
- Any proposed UDF exception requires an ADR documenting the justification and a benchmark against the native-function equivalent.

### 2. Never drop bad records silently — quarantine to the Parquet DLQ
- Read NDJSON with explicit `RAW_SCHEMA`, `.option("mode", "PERMISSIVE")`, and `_corrupt_record` as the corrupt-record column. Never use `FAILFAST` (breaks the morning scoring SLA) or `DROPMALFORMED` / silent filters (destroys the regulatory audit trail and biases model features).
- Apply the `is_poison` predicate: `_corrupt_record` not null, null `account_id`/`event_date`/`amount`, or `amount < 0`.
- Write `poison_df` with `raw_record` and `quarantined_at` to the Parquet dead-letter queue at `data/dlq/poison` and continue aggregating `valid_df`. Quarantined rows must remain queryable for triage (`docs/RUNBOOK.md`).

### 3. Enforce the 50% memory split and pin math-library threads
- Preserve the cgroup budget in `slurm/run_feature_job.sbatch`: `#SBATCH --mem=4G` with `--driver-memory 2g` (50% of allocation; keep JVM heap at 50–60% of `--mem`). The remainder is deliberate headroom for off-heap Tungsten buffers, native libraries, Py4J, and OS overhead. **Never** raise `--driver-memory` to 100% of `--mem` — that triggers Linux cgroup OOM-kills (`ExitCode 137`).
- Pin `OMP_NUM_THREADS` and `OPENBLAS_NUM_THREADS` to `${SLURM_CPUS_PER_TASK}` and launch Spark with `--master "local[${SLURM_CPUS_PER_TASK}]"` so native thread pools never exceed the allocated core count.
- Every batch script must declare explicit `--mem`, `--cpus-per-task`, and thread-pinning environment variables aligned to its Slurm allocation.

### 4. Handle high-cardinality account keys with skew-safe aggregation/joins
- Never leave a hot `account_id` on a single reducer. Use two-stage salting as in `src/platform_jobs/feature_pipeline.py`: `salt = (F.rand(seed=42) * 4).cast("int")`, partial aggregation by `("account_id", "event_date", "salt")`, then re-aggregation by `("account_id", "event_date")`.
- For joins on skewed keys, use Adaptive Query Execution skew joins. Keep `spark.sql.adaptive.enabled=true`, `spark.sql.adaptive.skewJoin.enabled=true`, and `spark.sql.shuffle.partitions=4` (matching the small local/Slurm allocation) in `build_spark()`.

### 5. Require negative test coverage and full local verification
- Every change to ingestion, validation, or aggregation must keep/extend negative tests in `tests/test_feature_pipeline.py`: malformed JSON, negative `amount`, and null/missing required fields, asserting exact `quarantined_records` counts and Parquet DLQ output using isolated `tmp_path` fixtures.
- Before declaring any code change complete, run all of the following and make sure they pass:
  1. `ruff check .` — static linting
  2. `pytest -v` — full PySpark integration suite (`PYTHONPATH=src` when invoking from outside the repo root)
  3. `bash slurm/run_feature_job.sbatch` — local batch script smoke test (falls back to `local[2]` without Slurm)
  4. `bandit -r src/` and `pip-audit` — static security and dependency audits mirroring CI
- Ensure the GitHub Actions `qa-gate` check is green before merge; changes to `/slurm/`, `/.github/workflows/`, `/src/platform_jobs/`, `/docs/`, or `requirements.lock` require CODEOWNERS review.

### 6. Keep the hash-pinned lockfile in sync
- Whenever dependencies in `pyproject.toml` or CI tool requirements change, regenerate `requirements.lock` with SHA-256 hashes covering runtime, test, lint, security, and SBOM tools:
  `uv pip compile pyproject.toml --extra test --generate-hashes --python-version 3.11 --python-platform linux --output-file requirements.lock -` (appending `ruff`, `bandit`, `pip-audit`, `cyclonedx-bom` on stdin).
- Never bypass `pip install --require-hashes -r requirements.lock` in `.github/workflows/ci.yml` or `.github/workflows/sbom.yml`, and never commit unpinned or hashless dependencies to `requirements.lock`.
