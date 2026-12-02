#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# The Python Runtime owns validation, allocation, atomic YAML creation, and
# cleanup.  This stable shell entry point intentionally contains no second
# metadata implementation.
exec python3 "$SCRIPT_DIR/protocol_runtime.py" initialize-workspace "$@"
