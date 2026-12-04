#!/usr/bin/env bash
# Run an experiment in the pinned image (pmc:pinned-fast: pmc:pinned plus numba and pytest-xdist).
#   scripts/run_experiment.sh --experiment env
# The local image id is passed in as PMC_IMAGE_ID so every output records it.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${PMC_IMAGE_TAG:-pmc:pinned-fast}"
# Persistent Julia workers, parallel route workers, one BLAS/OpenMP thread per
# process (with ~100 worker processes, per-process thread pools oversubscribe).
WORKERS="${PMC_WORKERS:-48}"
IMAGE_ID="$(docker image inspect "$IMAGE" --format '{{.Id}}')"

exec docker run --rm \
  --user "$(id -u):$(id -g)" \
  -v "$ROOT_DIR":/workspace -w /workspace \
  -e HOME=/tmp/pmc-home -e MPLCONFIGDIR=/tmp/pmc-home/mpl \
  -e PMC_IMAGE_ID="$IMAGE_ID" -e PMC_IMAGE_TAG="$IMAGE" \
  -e PMC_JULIA_SERVER=1 -e PMC_WORKERS="$WORKERS" \
  -e OMP_NUM_THREADS=1 -e OPENBLAS_NUM_THREADS=1 -e MKL_NUM_THREADS=1 -e NUMBA_NUM_THREADS=1 \
  -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=/workspace \
  --entrypoint /usr/local/bin/powermodelconverter-entrypoint \
  "$IMAGE" python experiments/fault_injection/run.py "$@"
