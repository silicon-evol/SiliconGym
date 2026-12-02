#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

if [[ $# -lt 4 ]]; then
	echo "usage: with_record_edit_lock.sh WORK_ID RECORD_ID [--workspaces-root DIR] -- COMMAND [ARG ...]" >&2
	exit 2
fi

WORK_ID="$1"
RECORD_ID="$2"
shift 2
WORKSPACES_ROOT="$REPO_ROOT/workspaces"

while [[ $# -gt 0 && "$1" != "--" ]]; do
	case "$1" in
	--workspaces-root)
		[[ $# -ge 2 ]] || { echo "--workspaces-root requires a value" >&2; exit 2; }
		WORKSPACES_ROOT="$2"
		shift 2
		;;
	*)
		echo "unknown option before edit command: $1" >&2
		exit 2
		;;
	esac
done
if [[ $# -lt 2 || "$1" != "--" ]]; then
	echo "edit command must follow --" >&2
	exit 2
fi
shift

exec python3 "$SCRIPT_DIR/protocol_runtime.py" edit \
	--workspaces-root "$WORKSPACES_ROOT" \
	"$WORK_ID" "$RECORD_ID" -- "$@"
