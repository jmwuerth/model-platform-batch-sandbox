#!/usr/bin/env bash
#SBATCH --job-name=model-features          # TEMPLATE DAY 1: rename for your pipeline/job
#SBATCH --partition=batch-prod               # TEMPLATE DAY 1: set to your Slurm partition/queue
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=2                    # TEMPLATE DAY 1: tune cores; keep thread pinning below in sync
#SBATCH --mem=4G                             # TEMPLATE DAY 1: tune cgroup memory for your workload
#SBATCH --time=00:30:00                      # TEMPLATE DAY 1: set expected wall-clock budget
#SBATCH --output=logs/%x_%j.out
#SBATCH --error=logs/%x_%j.err

set -euo pipefail

if [[ -x "/usr/libexec/java_home" ]] && /usr/libexec/java_home -v 17 >/dev/null 2>&1; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
fi

# TEMPLATE DAY 1: keep SLURM_CPUS_PER_TASK as the source of truth for cores.
export SLURM_CPUS_PER_TASK="${SLURM_CPUS_PER_TASK:-2}"
export SLURM_JOB_ID="${SLURM_JOB_ID:-local-$(date +%s)}"
# Pin native math-library threads to allocated cores to avoid cgroup CPU contention.
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK}"
export OPENBLAS_NUM_THREADS="${SLURM_CPUS_PER_TASK}"
export PYTHONPATH="src"

# TEMPLATE DAY 1: update default input/output/DLQ paths for your environment.
INPUT_PATH="${1:-data/raw/events.ndjson}"
CURATED_PATH="${2:-data/curated/features}"
DLQ_PATH="${3:-data/dlq/poison}"

echo "[$(date -u +%FT%TZ)] Starting Slurm Job ${SLURM_JOB_ID} with ${SLURM_CPUS_PER_TASK} CPUs"

# TEMPLATE DAY 1: keep --driver-memory at ~50% of --mem to leave cgroup headroom
# for off-heap memory, native libs, Py4J, and OS overhead (prevents OOM-kill 137).
spark-submit \
  --master "local[${SLURM_CPUS_PER_TASK}]" \
  --driver-memory 2g \
  src/platform_jobs/feature_pipeline.py \
  "${INPUT_PATH}" "${CURATED_PATH}" "${DLQ_PATH}"

echo "[$(date -u +%FT%TZ)] Completed Slurm Job ${SLURM_JOB_ID}"
