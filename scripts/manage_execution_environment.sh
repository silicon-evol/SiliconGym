#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ $# -eq 0 ]]; then
	python3 "$SCRIPT_DIR/environment_runtime.py" --help
	exit 0
fi

exec python3 "$SCRIPT_DIR/environment_runtime.py" "$@"
