#!/usr/bin/env bash
# Run an experiment in the pinned pmc:pinned image.
#   scripts/run_experiment.sh --experiment env
# The local image id is passed in as PMC_IMAGE_ID so every output records it.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${PMC_IMAGE_TAG:-pmc:pinned}"
IMAGE_ID="$(docker image inspect "$IMAGE" --format '{{.Id}}')"

exec docker run --rm \
  --user "$(id -u):$(id -g)" \
  -v "$ROOT_DIR":/workspace -w /workspace \
  -e HOME=/tmp/pmc-home -e MPLCONFIGDIR=/tmp/pmc-home/mpl \
  -e PMC_IMAGE_ID="$IMAGE_ID" -e PMC_IMAGE_TAG="$IMAGE" \
  -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=/workspace \
  --entrypoint /usr/local/bin/powermodelconverter-entrypoint \
  "$IMAGE" python experiments/fault_injection/run.py "$@"
