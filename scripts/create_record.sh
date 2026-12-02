#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Record identity and layout are produced once by the Runtime.  record.yaml is
# authoritative; there is deliberately no parallel record-info.tsv.
exec python3 "$SCRIPT_DIR/protocol_runtime.py" initialize-record "$@"
