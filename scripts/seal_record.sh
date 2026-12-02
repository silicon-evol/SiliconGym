#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ $# -lt 2 ]]; then
	echo "usage: seal_record.sh WORK_ID RECORD_ID [--wait] [--workspaces-root DIR]" >&2
	exit 2
fi

exec python3 "$SCRIPT_DIR/protocol_runtime.py" seal "$@"
