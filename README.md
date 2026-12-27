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
