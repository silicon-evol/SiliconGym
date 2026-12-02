#!/usr/bin/env bash
# Starter setup: download the 32-problem CodeV-R1 subset, pull its image, run the first examples.
# Run from anywhere; it works in the repository containing this script.
set -euo pipefail
cd "$(dirname "$0")/.."

DATA_REPO=${SILICONGYM_DATA_REPO:-silicon-evol/SiliconGym-Data}
DATA_REVISION=${SILICONGYM_DATA_REVISION:-v0.1.0}   # the data pack version that matches this code release
PACK_DIR=${SILICONGYM_PACK_DIR:-.silicongym-data}
IMAGE=ghcr.io/silicon-evol/silicongym-codev-r1:iverilog13

fail() { echo "quickstart: $*" >&2; exit 1; }
python3 -c 'import sys; sys.exit(sys.version_info < (3, 12))' || fail "Python 3.12 or newer is required"
python3 -c 'import veriloggym._runtime' 2>/dev/null \
  || fail 'install SiliconGym from this checkout first: python3 -m pip install -e ".[data]" (inside a virtual environment)'
command -v docker >/dev/null || fail "Docker is required"
docker info >/dev/null 2>&1 || fail "cannot talk to Docker; check that the daemon runs and your user may use it"

if [[ ! -f data/datasets/codev-r1-starter/dataset.yaml ]]; then
  command -v hf >/dev/null || fail 'the hf command is missing: python3 -m pip install -e ".[data]"'
  echo "== downloading the starter data ($DATA_REPO, revision $DATA_REVISION)"
  hf download "$DATA_REPO" --repo-type dataset --revision "$DATA_REVISION" --include "starter/*" \
      --local-dir "$PACK_DIR" \
    || fail "download failed; check your network and that $DATA_REPO revision $DATA_REVISION exists"
  python3 "$PACK_DIR/starter/restore.py" "$PACK_DIR/starter" .
fi

if [[ ! -f config/environment-deployments.yaml ]]; then
  if docker info -f '{{json .DriverStatus}}' | grep -q 'io.containerd.snapshotter'; then
    example=config/examples/environment-deployments.open.yaml          # containerd image store
  else
    example=config/examples/environment-deployments.open.classic.yaml  # classic image store
  fi
  cp "$example" config/environment-deployments.yaml
  echo "== created config/environment-deployments.yaml from $example"
fi

echo "== pulling $IMAGE"
docker pull "$IMAGE"

echo "== examples/00_browse_dataset.py"
python3 examples/00_browse_dataset.py --batch-size 2
echo "== examples/01_score_answers.py"
python3 examples/01_score_answers.py
echo
echo "Done. Next: python3 examples/02_feedback_rounds.py, or see docs/quickstart.md for the full data pack."
