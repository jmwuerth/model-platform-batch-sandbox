#!/usr/bin/env bash
#SBATCH --job-name=model-features
#SBATCH --partition=batch-prod
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G
#SBATCH --time=00:30:00
#SBATCH --output=logs/%x_%j.out
#SBATCH --error=logs/%x_%j.err

set -euo pipefail

if [[ -x "/usr/libexec/java_home" ]] && /usr/libexec/java_home -v 17 >/dev/null 2>&1; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
fi

export SLURM_CPUS_PER_TASK="${SLURM_CPUS_PER_TASK:-2}"
export SLURM_JOB_ID="${SLURM_JOB_ID:-local-$(date +%s)}"
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK}"
export OPENBLAS_NUM_THREADS="${SLURM_CPUS_PER_TASK}"
export PYTHONPATH="src"

INPUT_PATH="${1:-data/raw/events.ndjson}"
CURATED_PATH="${2:-data/curated/features}"
DLQ_PATH="${3:-data/dlq/poison}"

echo "[$(date -u +%FT%TZ)] Starting Slurm Job ${SLURM_JOB_ID} with ${SLURM_CPUS_PER_TASK} CPUs"

spark-submit \
  --master "local[${SLURM_CPUS_PER_TASK}]" \
  --driver-memory 2g \
  src/platform_jobs/feature_pipeline.py \
  "${INPUT_PATH}" "${CURATED_PATH}" "${DLQ_PATH}"

echo "[$(date -u +%FT%TZ)] Completed Slurm Job ${SLURM_JOB_ID}"
