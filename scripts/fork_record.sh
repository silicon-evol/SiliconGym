#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ $# -lt 2 ]]; then
	echo "usage: fork_record.sh WORK_ID PARENT_RECORD_ID [create_record options]" >&2
	exit 2
fi

WORK_ID="$1"
PARENT_RECORD_ID="$2"
shift 2

exec "$SCRIPT_DIR/create_record.sh" \
	"$WORK_ID" \
	--parent "$PARENT_RECORD_ID" \
	--new-trajectory \
	"$@"
