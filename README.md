# Model Platform Batch Feature-Engineering Template (PySpark + Slurm)

[![CI](https://github.com/jmwuerth/model-platform-batch-sandbox/actions/workflows/ci.yml/badge.svg)](https://github.com/jmwuerth/model-platform-batch-sandbox/actions/workflows/ci.yml)

## TLDR

**This pipeline does not train or update a machine learning model directly.** Instead, it acts as the **upstream data preparation and feature-engineering layer** that feeds a model platform.

Specifically, its job is to turn messy raw event logs into clean, reliable inputs so that separate downstream ML jobs can safely use them.

### Why Is This Repository Needed?

Most PySpark examples focus on happy-path transformations on dedicated cloud clusters, leaving out the operational guardrails required to run production ML workloads on shared enterprise infrastructure. In regulated banking environments, model platforms fail in predictable ways:

* **Shared Cluster Instability:** Unbounded JVM heaps, thread oversubscription, and skewed account keys trigger Linux cgroup OOM-kills (`ExitCode 137`), crashing jobs and impacting neighboring teams on shared Slurm nodes.
* **Silent Data Corruption vs. Missed SLAs:** Raw upstream financial feeds inevitably contain malformed JSON or out-of-bounds values. Failing the entire batch misses critical morning scoring SLAs, while silently dropping bad rows skews credit, fraud, and risk models.
* **QA-to-Production Drift & Onboarding Bottlenecks:** Without automated pre-merge integration gates and local execution parity, distributed engineers lose days waiting for cluster credentials or push untested Spark changes into production.

**This repository solves those gaps in one runnable blueprint**—combining skew-resistant PySpark feature engineering, Parquet Dead-Letter Queue (DLQ) quarantine, strict Slurm/cgroup resource governance, automated CI/CD QA gates, and zero-wait local onboarding.

### Automated AI & CI/CD Verification Guardrails

* **AI Coding Agent Guardrails (`AGENTS.md`):** Automatically loaded in every agent session to enforce our Golden Rules—no unvetted row-level Python UDFs (native JVM Spark SQL functions only), Parquet DLQ quarantine for corrupt records (`data/dlq/poison`), the 50% Slurm cgroup/driver-memory split with math-library threads pinned to allocated cores, skew-safe two-stage salting/AQE joins, and negative test coverage for bad inputs.
* **Automated Quality & Security Gates (`.github/workflows/ci.yml`):** GitHub Actions runs `ruff`, `bandit`, `pip-audit`, and the full `pytest` integration suite on every push and every PR targeting `main`, complementing zero-wait local execution via `pytest` and the local Slurm wrapper smoke test.
* **Trust Green Pull Requests Without Line-by-Line Review:** `pytest` proves the pipeline logic works (including corrupt-input negative cases), while the three-layer static shield—`ruff`, `bandit`, and `pip-audit`—keeps AI-generated and human-written code clean, secure, and free of vulnerable dependencies before merge.
* **Defense-in-Depth Automation:** An 80%+ coverage floor (`pytest-cov`), CodeQL semantic analysis, Gitleaks secret scanning, and a CycloneDX JSON SBOM on every build extend the gate from code style to supply-chain and secret hygiene.
* **Hash-Pinned Supply Chain & Disclosure:** `requirements.lock` pins SHA-256 wheel hashes installed with `pip install --require-hashes`, `dependency-review.yml` blocks vulnerable PR dependencies, and `SECURITY.md` defines supported versions and private vulnerability reporting.


## Using This Repository as a Team Template

This repository is designed to be used as a GitHub **Template Repository** for new PySpark/Slurm feature-engineering pipelines.

### Scaffold a new pipeline from this template

```bash
gh repo create <org>/<new-pipeline-name> \
  --template jmwuerth/model-platform-batch-sandbox \
  --private \
  --clone
```

### Day-1 Template Customization Checklist

- [ ] **Update CODEOWNERS:** Replace `@jmwuerth` in `.github/CODEOWNERS` with your own `@<org>/<team-name>` (or user/team handles) so branch-protection reviews route to the right owners.
- [ ] **Rename the package/module (optional):** If desired, rename `name` / `pythonpath` in `pyproject.toml` and the `src/platform_jobs/` package (keep imports/tests/`PYTHONPATH` in sync).
- [ ] **Define your data contract:** Replace `RAW_SCHEMA`, the `is_poison` validation rules, key columns (`account_id`, `event_date`, `amount`), and output schema in `src/platform_jobs/feature_pipeline.py` for your feed.
- [ ] **Tune Slurm resources:** Adjust `#SBATCH --mem` / `--cpus-per-task` / `--time` in `slurm/run_feature_job.sbatch`, and keep `--driver-memory` at ~50% of `--mem` with `OMP_NUM_THREADS`/`OPENBLAS_NUM_THREADS` pinned to `${SLURM_CPUS_PER_TASK}`.
- [ ] **Update paths and docs:** Set default input/curated/DLQ paths (`data/raw/events.ndjson`, `data/curated/features`, `data/dlq/poison`) and refresh `README.md`, `docs/ADR-001.md`, and `docs/RUNBOOK.md` for your domain/SLA.
- [ ] **Verify gates locally:** Run the full local verification suite (see below / `CONTRIBUTING.md`) before the first PR.

### Why This Template Runs Natively in Slurm Cgroups Instead of Docker

- **Shared HPC clusters ban the Docker daemon.** Standard Docker requires root-equivalent daemon privileges on shared compute nodes, which is not acceptable on multi-tenant Slurm/HPC clusters.
- **Production runs inside cgroup-governed environments.** HPC Spark workloads run directly in isolated virtual/Conda environments governed by Linux cgroups (modeled by `slurm/run_feature_job.sbatch` via `--mem`, `--cpus-per-task`, and math-library thread pinning). Where container packaging is required, HPC sites typically use rootless runtimes such as Apptainer/Singularity rather than Docker.
- **Faster, safer local onboarding on Apple Silicon.** Omitting Docker keeps the Day-1 local inner loop fast on M1 Macs by avoiding x86/JVM container emulation overhead while still preserving the same Slurm/cgroup resource-governance model in the batch script.

## Where This Pipeline Fits in an ML Platform
1. **Raw Ingestion (`data/raw/events.ndjson`):** It reads raw, unvalidated event records (such as financial or account activity logs).
2. **Cleaning & Feature Engineering (`src/platform_jobs/feature_pipeline.py`):** It quarantines corrupt or invalid records into a Dead-Letter Queue (`data/dlq/poison`) and aggregates valid events by `account_id` and `event_date`.
3. **Curated Feature Storage (`data/curated/features`):** It saves those pre-computed summaries as date-partitioned Parquet files.

## How Downstream ML Models Use This Output
Once this pipeline finishes, separate downstream jobs consume the `data/curated/features` table for two purposes:

* **Batch Model Scoring (Inference):** A nightly scoring job loads the latest date partition (e.g., `event_date=2026-12-26`) and feeds those account features into an already-trained model to generate predictions (such as fraud risk scores, credit decisions, or churn alerts).
* **Model Training & Retraining:** Data scientists query historical partitions across many dates to build training datasets when they want to train a new model or retrain an existing one.

## Decoupling model training and scoring
In banking and enterprise ML platforms, **data engineering / feature pipelines** are almost always decoupled from **model training and scoring**:

* **Stability & SLAs:** If raw upstream data has a spike in volume or bad JSON records, The pipeline absorbs the shock—preventing out-of-memory crashes and isolating bad rows—so the downstream scoring models never receive corrupt inputs or miss their morning business SLA.
* **Reusability:** Multiple models (e.g., a fraud model and a customer retention model) can read from the same curated, governed feature table without duplicating heavy Spark aggregations.

This repository provides an end-to-end blueprint showing how to run reliable, production-grade PySpark data processing jobs inside a shared high-performance computing (HPC) cluster without crashing nodes or losing bad data.

## Core Technical Goals

* **Prevent Out-of-Memory (OOM) Crashes on Data Skew:** Uses two-stage key salting and adaptive query execution so uneven data distributions do not overwhelm a single worker node.
* **Isolate Bad Data Without Failing Jobs:** Captures malformed JSON or invalid business records and routes them to a separate dead-letter queue (DLQ) in Parquet format, allowing valid records to finish processing on schedule.
* **Enforce Cluster Resource Limits:** Splits memory evenly between the Java heap and off-heap overhead while locking math library thread counts to allocated CPU cores, preventing Linux cgroup kills on shared servers.
* **Store Optimized Outputs:** Writes cleaned features partitioned by date so downstream model-scoring jobs can query data efficiently.
* **Automate Testing & Enable Zero-Wait Onboarding:** Uses a GitHub Actions workflow to verify integration tests before code merges, while letting new developers run the entire workflow locally on day one without needing cluster credentials.

Reference batch feature-engineering pipeline demonstrating resilient data movement and HPC/Slurm workload controls for ML model platforms:

- **Skew-Resistant PySpark Aggregations (`src/platform_jobs/feature_pipeline.py`):** Uses two-stage key salting (`salt` 0–3) alongside Adaptive Query Execution (`spark.sql.adaptive.skewJoin.enabled=true`) to prevent single-executor OOMs on skewed keys.

  In two-stage salted aggregation, each incoming row is independently assigned a random or deterministic integer salt between 0 and N - 1 (where N is the number of buckets/partitions you want to split a skewed key into). The most common approach uses a pseudo-random number generator per row (N=4 in this example):

  ```sql
  CAST(FLOOR(RAND() * 4) AS INT) AS salt  -- Assigns 0 through 3
  ```

  Because `RAND()` is evaluated independently for every row, a single massive `account_id` with 10 million rows will have roughly 2.5 million rows tagged with `salt = 0`, 2.5 million with `salt = 1`, and so on.
- **Poison-Record Quarantine (Parquet DLQ):** Uses `PERMISSIVE` schema parsing (`_corrupt_record`) and domain validation to route malformed/invalid records to a separate DLQ dataset without failing the batch.
- **Partitioned Curated Storage:** Writes output partitioned by `event_date` (`partitionBy("event_date")`) for efficient downstream partition pruning.
- **Slurm `sbatch` Resource Governance (`slurm/run_feature_job.sbatch`):** Pins `OMP_NUM_THREADS` and `OPENBLAS_NUM_THREADS` to `$SLURM_CPUS_PER_TASK` to prevent cgroup CPU throttling on shared Linux nodes.
- **GitHub Actions QA Gate (`.github/workflows/ci.yml`):** Runs the PySpark integration tests on push/PR to `main` in an isolated CI environment before merge.

## Batch Platform Architecture & Data Flow

```mermaid
flowchart TD
    subgraph T1["Tier 1 · SDLC & QA Gate (AGENTS.md, CODEOWNERS & GitHub Actions)"]
        PR["Authoring & Dual-Control<br/>Feature Branch PR guided by AGENTS.md<br/>Protected by .github/CODEOWNERS sign-off<br/>SECURITY.md private disclosure policy"] --> GHA["SHA-Pinned GitHub Actions Runner<br/>(Java 17 + Python 3.11)"]
        GHA --> LOCK["Hash-Pinned Supply Chain & Dependency Review<br/>requirements.lock (pip install --require-hashes)<br/>dependency-review.yml (fail-on-severity: moderate)"]
        LOCK --> STATIC["Static & Supply-Chain Security Shield<br/>ruff (lint/format), bandit (SAST), pip-audit (SCA)<br/>CodeQL (semantic analysis), Gitleaks (secret scan), CycloneDX SBOM"]
        STATIC --> TESTS["Behavioral & Coverage Gate<br/>pytest Integration Suite<br/>(tmp_path isolation, salted aggregation & DLQ assertions)"]
        TESTS --> COV["80%+ Test Coverage Floor<br/>(pytest-cov --cov-fail-under=80)"]
        COV --> MERGE["Merge Gate to main"]
    end

    subgraph T2["Tier 2 · Slurm Resource & Cgroup Governance (run_feature_job.sbatch)"]
        ALLOC["batch-prod Slurm Allocation<br/>(--mem=4G, --cpus-per-task=2)"] --> MEM["50/50 Memory Budget<br/>(--driver-memory 2g JVM heap + 2 GB cgroup headroom<br/>for off-heap/workers)"]
        MEM --> THREADS["Thread Pinning<br/>(OMP_NUM_THREADS=2, OPENBLAS_NUM_THREADS=2)"]
    end

    subgraph T3["Tier 3 · PySpark Ingestion & Quarantine (src/platform_jobs/feature_pipeline.py)"]
        RAW["Raw NDJSON<br/>(data/raw/events.ndjson)"] --> SCHEMA["RAW_SCHEMA<br/>(PERMISSIVE mode)"]
        SCHEMA --> FILTER["is_poison Validation Filter"]
        FILTER -->|Quarantine Path| POISON["poison_df<br/>(raw_record, quarantined_at)"]
        POISON --> DLQ["Parquet DLQ<br/>(data/dlq/poison)"]
        FILTER -->|Valid Path| VALID["valid_df"]
        VALID --> SALT["Stage 1 Salt (0..3) & partial_agg"]
        SALT --> REAGG["Stage 2 Re-Aggregation<br/>(features_df)"]
    end

    subgraph T4["Tier 4 · Curated Feature Store"]
        CURATED["Date-Partitioned Parquet Output<br/>(data/curated/features, partitioned by event_date)<br/>Ready for downstream batch model scoring"]
    end

    MERGE -->|"promoted code from main"| ALLOC
    THREADS --> RAW
    REAGG --> CURATED

    classDef qa fill:#E8F1FF,stroke:#2B6CB0,stroke-width:1px,color:#1A365D;
    classDef slurm fill:#F3E8FF,stroke:#805AD5,stroke-width:1px,color:#322659;
    classDef spark fill:#E6FFFA,stroke:#2C7A7B,stroke-width:1px,color:#234E52;
    classDef store fill:#FFFBEA,stroke:#B7791F,stroke-width:1px,color:#5F370E;
    classDef gate fill:#FEEBC8,stroke:#DD6B20,stroke-width:1px,color:#7B341E;

    class PR,GHA,LOCK,STATIC,TESTS,COV,MERGE qa;
    class ALLOC,MEM,THREADS slurm;
    class RAW,SCHEMA,FILTER,POISON,VALID,SALT,REAGG,DLQ spark;
    class CURATED store;
```

*The diagram separates pre-merge AI governance, hash-pinned `requirements.lock` installs, PR Dependency Review, and the multi-layered static/security shield (SHA-pinned `ruff`, `bandit`, `pip-audit`, CodeQL, Gitleaks, and CycloneDX SBOM) plus the 80%+ `pytest` coverage gate from `batch-prod` Slurm execution, showing how promoted code runs within pinned CPU and split-memory cgroup limits. It also traces how `is_poison` quarantine routes bad records to the Parquet DLQ so valid feature aggregation and curated outputs continue protecting batch SLAs.*

## Architecture & Onboarding FAQ

### Platform Architecture & Control Matrix

For new engineers joining the team, this matrix maps each core platform responsibility to the architectural pattern and repository artifact that enforces it:

| Platform Area | How This Template Handles It | Key Repository Artifacts |
| :--- | :--- | :--- |
| **Shared Cluster Stability (Slurm & Linux)** | Prevents Linux cgroup OOM kills (`ExitCode 137`) and CPU throttling on shared compute nodes rather than assuming dedicated cloud clusters. | `slurm/run_feature_job.sbatch` (50/50 JVM heap vs. cgroup off-heap split; `OMP_NUM_THREADS` and `OPENBLAS_NUM_THREADS` pinned to `$SLURM_CPUS_PER_TASK`). |
| **Data Movement & Skew Protection** | Decouples upstream feature engineering from downstream model scoring/training so messy feeds never delay morning SLAs or skew downstream models. | `src/platform_jobs/feature_pipeline.py` (two-stage key salting `0..3` + AQE skew joins, `PERMISSIVE` parsing + `is_poison` validation filter, Parquet DLQ quarantine, date-partitioned output). |
| **SDLC & Environment Promotion** | Enforces strict promotion gates between local workstations, isolated CI runners, and the `batch-prod` Slurm partition so untested code never reaches production. | `.github/workflows/ci.yml` (`qa-gate` on isolated `ubuntu-latest` with Java 17 / Python 3.11) vs. `batch-prod` Slurm execution. |
| **Risk & Supply-Chain Governance** | Treats AI-generated code and third-party dependencies as operational risks, mitigated by defense-in-depth static analysis, hash-pinned locks, and dual control. | `AGENTS.md`, `.github/CODEOWNERS`, `requirements.lock` (`--require-hashes`), `ruff`, `bandit`, `pip-audit`, CodeQL, Gitleaks, CycloneDX SBOM, and 80%+ coverage floor. |
| **Distributed & Day-1 Onboarding** | Eliminates time-zone handoff bottlenecks and multi-day cluster credential delays so new contributors can validate changes locally on Day 1 without live screen-shares. | Zero-wait local inner loop (`tmp_path` `pytest` isolation + `bash slurm/run_feature_job.sbatch` local fallback), explicit Golden Rules in `AGENTS.md`, and PR checklist. |
| **Production Support & Incident Triage** | Provides built-in operational observability and deterministic incident triage rather than silent data drops or crashed batches. | `docs/RUNBOOK.md`, Parquet DLQ (`data/dlq/poison` with `raw_record` + `quarantined_at`), and Slurm triage commands (`sacct`, `seff`). |

### Frequently Asked Questions (New Team Members)

#### 1. How are Spark and Python workloads isolated on our shared Slurm nodes so we avoid noisy-neighbor contention or `ExitCode 137` OOM kills?
We enforce strict Linux cgroup boundaries in `slurm/run_feature_job.sbatch` using two rules:
* **50/50 Memory Split:** We allocate `--driver-memory` at 50% of `#SBATCH --mem` (e.g., `2g` JVM heap inside a `4G` cgroup), leaving safe headroom for off-heap Tungsten buffers, Python workers, and OS overhead.
* **Native Thread Pinning:** We pin `OMP_NUM_THREADS` and `OPENBLAS_NUM_THREADS` to `${SLURM_CPUS_PER_TASK}` so underlying C/BLAS math libraries do not spawn runaway threads that trigger cgroup CPU throttling.

#### 2. When upstream feeds deliver malformed records or sudden volume skew before morning scoring SLAs, do we fail the batch or quarantine bad rows?
We quarantine invalid rows without failing the batch or silently dropping data:
* **Skew Mitigation:** `src/platform_jobs/feature_pipeline.py` uses two-stage key salting (`salt` `0..3`) alongside Adaptive Query Execution (`spark.sql.adaptive.skewJoin.enabled=true`) so high-volume keys do not overwhelm a single executor.
* **Parquet DLQ Quarantine:** `PERMISSIVE` schema parsing and `is_poison` domain checks route malformed JSON or invalid records to `data/dlq/poison` (with `raw_record` and `quarantined_at` metadata) while valid records finish writing to date-partitioned Parquet (`data/curated/features`) on schedule.

#### 3. What does our local development and testing loop look like—do I need shared QA cluster credentials before I can run tests or open a PR?
No—you have full local execution parity on Day 1 without waiting for SSH keys, Kerberos tickets, or Slurm cluster access:
* **Isolated Local Execution:** Running `PYTHONPATH=src pytest -v` executes the full PySpark integration suite (including salted aggregations and corrupt-input DLQ assertions) inside ephemeral `tmp_path` directories, and `bash slurm/run_feature_job.sbatch` automatically falls back to `local[2]` when Slurm is absent.
* **Asynchronous Code Reviews:** `AGENTS.md` and `.github/pull_request_template.md` document our Golden Rules upfront, and automated CI checks handle style, security, and coverage verification across time zones without requiring live screen-shares.

#### 4. How do our CI/CD promotion gates handle AI-assisted code changes and protect high-blast-radius infrastructure configs?
All code—whether written by an engineer or an AI coding assistant (`AGENTS.md`)—must pass an automated multi-layer verification pipeline before merging to `main`:
* **Automated Quality & Security Gates:** `.github/workflows/ci.yml` installs hash-verified dependencies (`pip install --require-hashes -r requirements.lock`) and enforces `ruff`, `bandit` (SAST), `pip-audit` (SCA), and an 80%+ `pytest-cov` floor, backed by CodeQL, Gitleaks secret scanning, PR Dependency Review, and a CycloneDX SBOM.
* **Dual-Control Approvals:** `.github/CODEOWNERS` requires explicit human sign-off on high-blast-radius files (`AGENTS.md`, `.github/workflows/`, `pyproject.toml`, `requirements.lock`, and `slurm/*.sbatch`) before promotion to `batch-prod`.

#### 5. Why does the pipeline write curated features and the Dead-Letter Queue (DLQ) in Apache Parquet instead of CSV or JSON?
Apache Parquet is a compressed, column-oriented binary file format built for fast analytics and machine learning workloads, unlike row-based text formats (such as CSV or raw NDJSON):
* **Column & Partition Pruning (`data/curated/features`):** Because Parquet stores values column-by-column and our output is partitioned by `event_date`, downstream scoring jobs read only the specific feature columns and date folders they need without scanning entire rows or historical partitions.
* **Embedded Schema & High Compression:** Parquet embeds strict column data types in the file footer (preventing silent schema drift) and compresses repetitive values far more efficiently than raw JSON text.
* **Queryable DLQ Triage (`data/dlq/poison`):** Storing quarantined `raw_record` payloads and `quarantined_at` timestamps in Parquet keeps malformed records compact, strongly typed, and immediately queryable via PySpark or SQL during incident triage.

#### 6. Does an engineer need to manually inspect the Parquet DLQ (`data/dlq/poison`), or does a background job monitor it?
In this template, the DLQ is designed for **human-in-the-loop triage** rather than automatic background reprocessing, because malformed payloads cannot be safely auto-repaired without risking silent data corruption:
* **In This Template (On-Demand Inspection):** There is no background daemon polling `data/dlq/poison`. When a batch finishes with quarantined rows, platform support inspects the Parquet files on demand via PySpark or SQL (see `docs/RUNBOOK.md`) to examine `raw_record` and `quarantined_at`.
* **In Live Production (Threshold Alerting):** Rather than checking the DLQ folder manually after every run, production pipelines emit a `quarantined_records` metric at the end of the batch. Monitoring alerts (such as Prometheus, CloudWatch, or Datadog) notify the on-call engineer only when quarantined records breach a threshold (for example, `> 0` or `> 0.1%` of total records), triggering triage with the upstream feed owner.

#### 7. How do `PERMISSIVE` schema parsing and the `is_poison` filter work together to handle malformed payloads?
They are sequential layers of the same quarantine architecture—not separate mechanisms—so structural parse failures and business-rule violations both land in the same auditable DLQ:
* **Step 1 — Structural Parsing (`PERMISSIVE` Mode):** Reads raw NDJSON against `RAW_SCHEMA` in `src/platform_jobs/feature_pipeline.py` so syntax errors (malformed JSON, type mismatches) populate `_corrupt_record` instead of crashing the batch job.
* **Step 2 — Business-Rule Validation (`is_poison` Filter):** Evaluates syntactically valid JSON rows against domain rules (null/missing required fields like `account_id`, invalid dates, or negative `amount` values).
* **Step 3 — Quarantine Routing (Parquet DLQ):** Splits any record flagged by either layer (`_corrupt_record` is not null OR `is_poison` is true) into `poison_df` and writes it to `data/dlq/poison` with `raw_record` and `quarantined_at` metadata, allowing valid rows to finish processing on schedule.

## CI/CD & Automated QA Gate

The workflows in `.github/workflows/` (`ci.yml`, `codeql.yml`, `secret-scan.yml`, `sbom.yml`, and `dependency-review.yml`) enforce QA-to-production separation on every `push` (all branches for CI, secret scanning, and SBOM) and every `pull_request` targeting `main`. The `qa-gate` job in `.github/workflows/ci.yml` provisions a clean `ubuntu-latest` runner with `contents: read` permissions, checks out the repository, installs Java 17 (Temurin) and Python 3.11, upgrades `pip` and `setuptools` to patched versions, installs all runtime, test, lint, security, and SBOM tools from the SHA-256 hash-pinned `requirements.lock` with `pip install --require-hashes -r requirements.lock` followed by `pip install --no-deps -e .`, then runs the full pre-merge verification pipeline:

The automated gate combines a **three-layer static verification shield** with the PySpark integration suite and defense-in-depth security workflows:

| Layer | Tool (CI command / workflow) | What it adds |
|---|---|---|
| Code quality | **Ruff (Code Linter & Formatter)** — `ruff check .` (`ci.yml`) | Catches unused imports, undefined variables, and messy formatting in milliseconds, keeping AI-generated and human-written code clean and consistent without manual style reviews. |
| Static security (SAST) | **Bandit (Static Security Scanner / SAST)** — `bandit -r src/` (`ci.yml`) | Scans Python source code for common security flaws—such as hardcoded credentials, unsafe `subprocess` shell execution, or insecure file paths—before code can merge into `main`. |
| Supply-chain security (SCA) | **pip-audit (Dependency Vulnerability Scanner / SCA)** — `pip-audit` (`ci.yml`) | Checks installed Python packages (like `pyspark` and its dependencies) against known CVE vulnerability databases, preventing supply-chain risks from entering production batch jobs. |
| Behavioral correctness | **pytest (Integration Suite)** — `PYTHONPATH=src pytest -v` (`ci.yml`) | Proves the logic works on test cases: two-stage salted aggregation, Parquet DLQ quarantine routing (including exact `quarantined_records` counts), and corrupt-input negative coverage. |
| Coverage floor | **80%+ Test Coverage Floor (`pytest-cov`)** — `--cov=platform_jobs --cov-report=term-missing --cov-fail-under=80` (`ci.yml`) | Blocks merges if new or modified pipeline code drops test coverage below 80%, ensuring AI-generated code cannot land with untested branches. |
| Semantic analysis | **CodeQL Semantic Analysis** — `codeql.yml` | Performs deep Python data-flow and taint analysis to catch injection flaws and unsafe deserialization on pushes and pull requests to `main`. |
| Secret hygiene | **Secret Scanning (`secret-scan.yml` / Gitleaks)** | Scans pushes and pull requests to prevent leaked credentials, tokens, or keytabs from entering `main`. |
| Supply-chain inventory | **CycloneDX SBOM & SHA-Pinned Actions** — `sbom.yml` | Generates a machine-readable CycloneDX JSON SBOM artifact on every build and pins all GitHub Actions (`checkout`, `setup-python`, `setup-java`, `upload-artifact`, `codeql-action`, `gitleaks-action`, `dependency-review-action`) to immutable commit SHAs with version comments. |
| Hash-pinned installs | **SHA-256 `requirements.lock`** — `pip install --require-hashes -r requirements.lock` (`ci.yml`, `sbom.yml`) | Installs exact, hash-verified versions of `pyspark`, `pytest`, `pytest-cov`, `ruff`, `bandit`, `pip-audit`, `cyclonedx-bom`, and all transitive packages, blocking unpinned or tampered dependencies in CI. |
| PR dependency review | **Dependency Review** — `dependency-review.yml` | Blocks pull requests that introduce newly vulnerable dependencies at `fail-on-severity: moderate` before they can reach `main`. |

All `qa-gate` checks plus the CodeQL, Gitleaks, and Dependency Review security workflows must pass before changes merge into `main`. `SECURITY.md` documents supported versions (`main` / `v1.x`) and private vulnerability reporting via GitHub Security Advisories. Developers can run the same verification locally (`pip install --require-hashes -r requirements.lock`, `ruff`, `bandit`, `pip-audit`, `pytest --cov=platform_jobs --cov-fail-under=80`, and `bash slurm/run_feature_job.sbatch`) with zero cluster wait.

### Dual-Control Governance

`.github/CODEOWNERS` protects high-blast-radius files—`AGENTS.md`, `.github/workflows/`, `pyproject.toml`, `requirements.lock`, and `slurm/*.sbatch`—with explicit code-owner sign-off. This dual-control boundary ensures AI coding agents cannot silently weaken their own guardrails, CI/security checks, hash-pinned dependency definitions, or Slurm cgroup/thread limits without human review.

### Why This Matters for Automated AI Verification

When AI agents generate or refactor code quickly, `pytest` proves the logic works on test cases, while `ruff`, `bandit`, `pip-audit`, CodeQL, and Gitleaks ensure the code is maintainable, secure, and safe to deploy. Combined with the mandatory agent guardrails in `AGENTS.md` and the dual-control `CODEOWNERS` rules, this **allows you to trust green pull requests without reading every line of code**—automating the repetitive review work so engineers can focus on architecture and operational risk.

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

- **Eliminating Live Overlap Bottlenecks:** Distributed engineers across time zones often have only a narrow window of overlapping working hours. Self-service scripts, explicit environment defaults, and documented guardrails ensure engineers never lose a workday waiting for a live screen-share just to run or debug a pipeline.
- **Zero-Wait Productivity Before Cluster Provisioning:** In regulated enterprise environments, obtaining SSH keys, Kerberos tickets, or shared Slurm cluster credentials may take more time than expected. Because this repository runs end-to-end locally (`pytest` with isolated `tmp_path` fixtures and `bash run_feature_job.sbatch` local fallback), new engineers can write, test, and validate PySpark transformations and Parquet DLQ behavior on Day 1 without waiting for cluster access.

### 1. Day-1 Local Inner Loop (Zero Cluster Access Required)

Newly onboarded platform and offshore engineers validate all pipeline logic locally in isolated temp directories before touching `batch-prod` Slurm nodes.

```bash
# 1. Create virtual environment & install dependencies
python3 -m venv .venv && source .venv/bin/activate
pip install pyspark pytest

# 2. Run the automated QA integration suite (validates salting + Parquet DLQ)
PYTHONPATH=src pytest -v

# 3. Smoke-test the Slurm wrapper locally (falls back to local[2] when Slurm is absent)
bash slurm/run_feature_job.sbatch
```

For the full CI-parity gate (hash-pinned install, `ruff`, `bandit`, `pip-audit`, 80% coverage floor), see [`CONTRIBUTING.md`](CONTRIBUTING.md).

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
├── .github/CODEOWNERS                      # Default + path-based architectural code ownership (template: replace handles)
├── .github/pull_request_template.md        # PR checklist enforcing platform Golden Rules
├── .github/workflows/ci.yml                # QA gate: hash-pinned ruff, bandit, pip-audit, pytest-cov
├── .github/workflows/codeql.yml            # Python semantic taint and data-flow analysis
├── .github/workflows/dependency-review.yml # Block moderate+ vulnerable PR dependencies
├── .github/workflows/secret-scan.yml       # Gitleaks secret scanning on push and PR
├── .github/workflows/sbom.yml              # CycloneDX JSON SBOM artifact on every build
├── AGENTS.md                               # AI coding agent guardrails and verification rules
├── CONTRIBUTING.md                         # Local inner loop, Golden Rules, and PR expectations
├── data/                                   # Local sample input/output data
├── docs/ADR-001.md                         # Architecture Decision Record: resilient PySpark on Slurm
├── docs/RUNBOOK.md                         # Production support & incident escalation matrix
├── requirements.lock                       # SHA-256 hash-pinned runtime, test, lint, security & SBOM deps
├── SECURITY.md                             # Supported versions & private vulnerability disclosure
├── slurm/run_feature_job.sbatch            # Slurm batch entrypoint with CPU/memory governance
├── src/platform_jobs/                      # PySpark feature pipeline implementation (template defaults)
└── tests/                                  # PySpark integration tests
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
