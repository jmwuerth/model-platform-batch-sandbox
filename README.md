# Model Platform Batch Sandbox (PySpark + Slurm)

Reference batch feature-engineering pipeline demonstrating resilient data movement and HPC/Slurm workload controls for ML model platforms:

- **Skew-Resistant PySpark Aggregations (`src/platform_jobs/feature_pipeline.py`):** Uses two-stage key salting (`salt` 0–3) alongside Adaptive Query Execution (`spark.sql.adaptive.skewJoin.enabled=true`) to prevent single-executor OOMs on skewed keys.
- **Poison-Record Quarantine (Parquet DLQ):** Uses `PERMISSIVE` schema parsing (`_corrupt_record`) and domain validation to route malformed/invalid records to a separate DLQ dataset without failing the batch.
- **Partitioned Curated Storage:** Writes output partitioned by `event_date` (`partitionBy("event_date")`) for efficient downstream partition pruning.
- **Slurm `sbatch` Resource Governance (`slurm/run_feature_job.sbatch`):** Pins `OMP_NUM_THREADS` and `OPENBLAS_NUM_THREADS` to `$SLURM_CPUS_PER_TASK` to prevent cgroup CPU throttling on shared Linux nodes.
- **GitHub Actions QA Gate (`.github/workflows/ci.yml`):** Runs the PySpark integration tests on push/PR to `main` in an isolated CI environment before merge.

## CI/CD & Automated QA Gate

The workflow in `.github/workflows/ci.yml` enforces QA-to-production separation by running on every `push` and `pull_request` targeting `main`. Its `qa-gate` job provisions a clean `ubuntu-latest` runner, checks out the repository, installs Java 17 (Temurin) and Python 3.11, installs dependencies (`requirements.txt` when present, otherwise `pyspark` and `pytest`), and executes `PYTHONPATH=src pytest -v`.

This gate runs the PySpark integration suite before changes merge into `main`, validating the two-stage salted aggregation behavior and Parquet DLQ quarantine routing (including the quarantined row count written to the DLQ dataset).

## Environment Separation & Promotion Architecture (QA vs. Production)

| Stage | Environment | What runs | Data / isolation boundary | Promotion outcome |
|---|---|---|---|---|
| Local / Feature Branch | Developer workstation / feature branch | Isolated `pytest` execution using `tmp_path` fixtures | No shared storage; tests read/write ephemeral temp dirs only | Proves logic locally before PR |
| QA Gate (`.github/workflows/ci.yml`) | GitHub Actions runner (clean `ubuntu-latest`) | Fail-fast automated PySpark integration tests on every Pull Request before merge into `main` | Fresh CI VM with Java 17 + Python 3.11; no production data or cluster state | Only passing changes are eligible to merge into `main` |
| Production (`batch-prod` Slurm partition) | HPC/Slurm production partition | Promoted code from `main` executed via `slurm/run_feature_job.sbatch` | Validated features written to `data/curated/features`; malformed rows routed to `data/dlq/poison` | Controlled batch run with resource governance and DLQ isolation |

## Operational Runbook & Incident Triage

### Cgroup Memory & Thread Governance (exit code 137 prevention)

`slurm/run_feature_job.sbatch` uses a 50/50 memory split: Slurm reserves `#SBATCH --mem=4G` for the cgroup, while Spark is launched with `--driver-memory 2g`. The remaining headroom is intentional so the JVM has safe space for off-heap Tungsten buffers, native libraries, and Spark/OS worker overhead without breaching the Linux cgroup limit (a common cause of exit code `137` / OOM-kill).

The script also pins native thread pools to the Slurm allocation (`OMP_NUM_THREADS=${SLURM_CPUS_PER_TASK}` and `OPENBLAS_NUM_THREADS=${SLURM_CPUS_PER_TASK}`) to prevent math libraries (e.g., BLAS/OpenMP-backed code) from spawning runaway threads that contend with the CPU budget enforced by Slurm/cgroups.

Triage commands:

```bash
# Check job state, exit code, and peak memory usage
sacct -j <job_id> --format=JobID,State,ExitCode,MaxRSS

# Quick efficiency summary (CPU/memory utilization vs. allocation)
seff <job_id>
```

### Parquet Dead Letter Queue (`data/dlq/poison`) Triage

The pipeline isolates malformed JSON and invalid records using the `is_poison` predicate (corrupt parse records, null/invalid required fields, negative amounts) into `poison_df`. Poison rows are written to the Parquet DLQ (`data/dlq/poison`) with `raw_record` and `quarantined_at`, while valid records continue through aggregation. This keeps the nightly batch SLA intact without silently dropping bad input.

Platform support can inspect quarantined records with:

```python
from platform_jobs.feature_pipeline import build_spark
spark = build_spark("dlq-triage")
spark.read.parquet("data/dlq/poison").select("raw_record", "quarantined_at").show(truncate=False)
```

## Engineer Onboarding & Mentoring Guide

### 1. Day-1 Local Inner Loop (Zero Cluster Access Required)

Newly onboarded platform and offshore engineers validate all pipeline logic locally in isolated temp directories before touching `batch-prod` Slurm nodes.

```bash
# 1. Create virtual environment & install dependencies
python3 -m venv .venv && source .venv/bin/activate
pip install pyspark pytest

# 2. Run the automated QA integration suite (validates salting + Parquet DLQ)
PYTHONPATH=src pytest -v

# 3. Smoke-test the Slurm wrapper locally (falls back to local[2] when Slurm is absent)
bash run_feature_job.sbatch
```

### 2. Platform Guardrails ("Golden Rules" for Contributors)

- **Stay Inside the JVM (No Unvetted Row UDFs):** Write transformations using native `pyspark.sql.functions` so Spark's Catalyst/Tungsten engine executes inside the JVM, avoiding row-by-row Python `@udf` serialization overhead and worker memory spikes.
- **Never Drop Corrupt Records Silently:** Use `PERMISSIVE` schema parsing and route malformed or out-of-bounds rows (`is_poison`) to a dedicated Parquet DLQ (`data/dlq/poison`) rather than crashing the batch job or silently skewing model features.
- **Respect the 50% Slurm Cgroup Memory Rule:** Keep `--driver-memory` at 50–60% of `#SBATCH --mem` and pin `OMP_NUM_THREADS` and `OPENBLAS_NUM_THREADS` to `${SLURM_CPUS_PER_TASK}` to prevent Linux OOM-Killer (exit code 137) crashes on shared compute nodes.

### 3. Code Review & PR Readiness Checklist

- **Skew Safety:** High-cardinality keys (`account_id`) use two-stage salted aggregation or AQE skew joins.
- **Negative Test Coverage:** `tests/test_feature_pipeline.py` includes malformed JSON and invalid business-rule inputs asserting exact `quarantined_records` counts and Parquet DLQ output.
- **Fail-Fast QA Gate:** The `.github/workflows/ci.yml` (`qa-gate`) check is green on the Pull Request.
- **Golden `.sbatch` Guardrails:** Every batch script declares explicit `--mem`, `--cpus-per-task`, and thread-pinning environment variables aligned to the Slurm allocation.

## Repository Structure

```text
.
├── .github/workflows/ci.yml      # GitHub Actions QA gate (Java 17 + Python 3.11 + pytest)
├── data/                         # Local sample input/output data
├── slurm/run_feature_job.sbatch  # Slurm batch entrypoint with CPU pinning
├── src/platform_jobs/            # PySpark feature pipeline implementation
└── tests/                        # PySpark integration tests
```

## Quickstart & Local Demo

### 1. First-Time Setup (Skip if `.venv` Already Exists)
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e . pytest ruff
```

### 2. Run Tests, Slurm Batch Job & Inspect Outputs
```bash
source .venv/bin/activate

# Run unit tests
pytest -v

# Execute the Slurm batch job locally
./slurm/run_feature_job.sbatch

# Inspect the partitioned Parquet features and quarantined poison records
PYTHONPATH=src python -c '
from platform_jobs.feature_pipeline import build_spark
spark = build_spark("demo-inspect")
print("=== CURATED PARTITIONED FEATURES ===")
spark.read.parquet("data/curated/features").show(truncate=False)
print("=== QUARANTINED POISON RECORDS (DLQ) ===")
spark.read.parquet("data/dlq/poison").show(truncate=False)
spark.stop()
'
```
