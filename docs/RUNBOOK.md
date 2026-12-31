# Production Support Runbook & Escalation Matrix

This runbook covers L1/offshore triage and Principal Engineer escalation for the nightly PySpark feature pipeline launched via `slurm/run_feature_job.sbatch` on the `batch-prod` partition. Use `docs/ADR-001.md` for the architectural rationale behind the resource limits, salting, and DLQ design.

## Incident / Escalation Matrix

| Incident / Exit Code | Likely Root Cause | Diagnostic Commands | Immediate Remediation | Escalation Threshold |
|---|---|---|---|---|
| `ExitCode 137` (Linux cgroup OOM-kill) | JVM heap + off-heap Tungsten buffers, native libs, or Py4J overhead exceeded `--mem=4G`; `--driver-memory` raised without matching cgroup headroom; skewed `account_id` still concentrating memory on one task | `sacct -j <job_id> --format=JobID,State,ExitCode,MaxRSS,AllocCPUS,ReqMem`<br>`seff <job_id>`<br>`grep -i "Killed process\|Out of memory" logs/%x_%j.err` | Confirm `--driver-memory 2g` vs. `#SBATCH --mem=4G` is unchanged; check `SLURM_CPUS_PER_TASK`, `OMP_NUM_THREADS`, and `OPENBLAS_NUM_THREADS` pinning; re-run the unmodified `main` pipeline once. Do **not** raise `--driver-memory` to 100% of `--mem`. | Escalate to Principal Engineer if 137 recurs after one clean retry, if `MaxRSS` is well below `--mem` (possible node-level contention), or if multiple tenants on the node are affected. |
| `ExitCode 1` (PySpark / Python runtime failure) | Python or PySpark exception in `src/platform_jobs/feature_pipeline.py`, bad CLI path argument, Java/Python version mismatch, or dependency error in the launcher | `cat logs/%x_%j.err`<br>`cat logs/%x_%j.out`<br>`sacct -j <job_id> --format=JobID,State,ExitCode,Start,End`<br>Reproduce locally: `PYTHONPATH=src pytest -v` | Read the first traceback in `logs/%x_%j.err`. Verify `INPUT_PATH`, `CURATED_PATH`, `DLQ_PATH`, `JAVA_HOME` (Java 17), and `PYTHONPATH=src`. If localized to a recent commit on `main`, roll back to the last known-good commit and re-run; preserve job logs. | Escalate to Principal Engineer for any pipeline code exception, schema/API incompatibility, or failure that also reproduces locally with `pytest -v`. |
| Elevated `data/dlq/poison` volume or schema drift | Upstream feed emitted malformed JSON, missing `account_id`/`event_date`, null/negative `amount`, or changed field names/types | `PYTHONPATH=src python -c 'from platform_jobs.feature_pipeline import build_spark; s=build_spark("dlq-triage"); s.read.parquet("data/dlq/poison").select("raw_record","quarantined_at").show(20, truncate=False); s.stop()'`<br>`PYTHONPATH=src python -c 'from platform_jobs.feature_pipeline import build_spark; s=build_spark("dlq-count"); print(s.read.parquet("data/dlq/poison").count()); s.stop()'`<br>`head -n 20 data/raw/events.ndjson` | Compare `quarantined_records` in `PIPELINE_COMPLETE` output against the historical baseline. Identify whether `_corrupt_record` (parse errors) or `is_poison` business rules dominate. Notify the upstream feed owner with sample `raw_record` values; keep quarantined rows intact for audit. | Escalate to Principal Engineer if DLQ share exceeds the agreed threshold (e.g., >5% of rows), if curated `tx_count` drops materially, or if a schema change requires updating `RAW_SCHEMA`/`is_poison`. |
| Slurm `TIMEOUT` or `NODE_FAIL` | Job exceeded `#SBATCH --time=00:30:00` due to input volume spike or shuffle stragglers; node hardware/drain event; preempted or failed allocation | `sacct -j <job_id> --format=JobID,State,ExitCode,MaxRSS,Elapsed,Timelimit,NodeList`<br>`seff <job_id>`<br>`scontrol show job <job_id>`<br>`scontrol show node <node_name>` | For `TIMEOUT`, check `Elapsed` vs. `Timelimit` and whether input volume spiked; resubmit with the standard script after confirming no code change is needed. For `NODE_FAIL`, note `NodeList`, verify the node is drained/down via `scontrol show node`, and resubmit to a healthy node. | Escalate to Principal Engineer if `TIMEOUT` repeats on normal-volume input (possible skew regression), or to Slurm/HPC admins if `NODE_FAIL` affects multiple jobs or nodes remain unavailable. |
| Missing or late `event_date` partition before scoring SLA | Nightly job failed, ran late, or `data/curated/features/event_date=<date>` was overwritten/incomplete; upstream raw feed did not arrive | `sacct -j <job_id> --format=JobID,State,ExitCode,Start,End`<br>`PYTHONPATH=src python -c 'from platform_jobs.feature_pipeline import build_spark; s=build_spark("partition-check"); s.read.parquet("data/curated/features").select("event_date").distinct().show(); s.stop()'`<br>`ls -la data/curated/features/event_date=<date>/` | Confirm the raw feed exists and re-run the standard `slurm/run_feature_job.sbatch` for the missing date. Verify `PIPELINE_COMPLETE: {'valid_groups': ..., 'quarantined_records': ...}` and that `_SUCCESS` is present in the target partition before releasing downstream scoring. Notify the downstream scoring on-call of any SLA risk. | Escalate to Principal Engineer immediately if the missing partition threatens the morning scoring SLA, if a rerun still does not produce `_SUCCESS`, or if a partition must be manually restored/backfilled. |

## Security & CI Gate Triage

### CVE / Security Incident (SBOM, `pip-audit`, CodeQL, Gitleaks)

* **Retrieve the CycloneDX SBOM:** Each build uploads a `cyclonedx-sbom` artifact containing `sbom.json` from `.github/workflows/sbom.yml`. Download the latest build artifact with `gh run list --workflow=SBOM` followed by `gh run download <run_id> -n cyclonedx-sbom`, then search `sbom.json` for the affected Python package (e.g., `pyspark` or a transitive dependency) and its installed version before patching.
* **Audit `pip-audit` / CodeQL findings:** Reproduce locally with `pip-audit` (check the `qa-gate` "Audit dependencies with pip-audit" step in CI for the exact advisory IDs and fix versions; a stale runner `setuptools` is patched in CI via `pip install --upgrade pip "setuptools>=84.1.0"`). For CodeQL semantic taint/data-flow alerts, inspect the repository's **Security → Code scanning** tab or `gh run list --workflow=CodeQL`. For Gitleaks alerts, check the `Secret Scan` workflow and rotate any exposed credential before rewriting history.
* **Escalation:** Escalate confirmed CVEs in `pyspark`/transitive dependencies, CodeQL security findings, or Gitleaks secret detections to the Principal Engineer and platform security immediately. Never weaken a CI gate, disable `is_poison`, or loosen cgroup limits as a workaround.

### Reproducing a Failing Pre-Merge CI Gate Locally

Before hotfixing `main`, reproduce the failing `qa-gate` step in the same order CI runs it:

```bash
python -m pip install --upgrade pip "setuptools>=84.1.0"
pip install -e ".[test]" ruff bandit pip-audit

ruff check .
bandit -r src/
pip-audit
PYTHONPATH=src pytest -v --cov=platform_jobs --cov-report=term-missing --cov-fail-under=80
bash slurm/run_feature_job.sbatch
```

Any hotfix touching `AGENTS.md`, `.github/workflows/`, `pyproject.toml`, or `slurm/*.sbatch` is dual-controlled by `.github/CODEOWNERS` and requires explicit `@jmwuerth` sign-off before merge.

## Escalation Rules

* **L1 / Offshore triage (first response):** Collect `sacct`, `seff`, `scontrol`, and `logs/%x_%j.err` output; verify resource flags and thread pinning in `slurm/run_feature_job.sbatch`; run the local `PYTHONPATH=src pytest -v` suite; inspect `data/dlq/poison` with PySpark; execute at most one clean retry of the unmodified pipeline. For CI failures, reproduce the failing `ruff`, `bandit`, `pip-audit`, or `pytest --cov=platform_jobs --cov-fail-under=80` gate locally; for CVE alerts, retrieve the `cyclonedx-sbom` artifact to confirm installed versions. Never loosen cgroup limits, add Python row `@udf`s, or drop `is_poison` checks as a workaround.
* **Principal Engineer escalation (architectural / SLA decisions):** Required for repeated `ExitCode 137`, any pipeline code exception or `RAW_SCHEMA` change, sustained DLQ spikes or upstream schema drift, recurring `TIMEOUT` on normal volume, any missing/late curated partition that jeopardizes the morning scoring SLA, or any security/CVE/secret finding from `pip-audit`, CodeQL, or Gitleaks. The Principal Engineer owns decisions on salting/AQE tuning, `--mem`/`--driver-memory` changes, DLQ policy, and coordinated downstream communication.
* **HPC / Slurm admin escalation:** Required for `NODE_FAIL`, drained/unavailable nodes, or suspected shared-node resource abuse by another tenant; include `job_id`, `NodeList`, and `seff` output.
