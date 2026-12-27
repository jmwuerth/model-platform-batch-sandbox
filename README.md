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

## Contributing & Platform Engineering Standards

- **Golden `.sbatch` Guardrails:** Every batch script must declare explicit `--mem`, `--cpus-per-task`, and thread-pinning environment variables (`OMP_NUM_THREADS`, `OPENBLAS_NUM_THREADS`) aligned to the Slurm allocation.
- **Native PySpark SQL Execution:** Prefer `pyspark.sql.functions` and DataFrame transformations over row-by-row Python `@udf` functions so execution stays inside Spark's JVM Tungsten engine and avoids Python worker serialization overhead.
- **Pull Request Gate:** All PRs must include test coverage for malformed inputs and pass the fail-fast `qa-gate` CI workflow before review.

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
