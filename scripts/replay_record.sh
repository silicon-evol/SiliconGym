#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
source "$SCRIPT_DIR/lib/workspace.sh"

usage() {
	cat <<'EOF'
Usage:
  scripts/replay_record.sh WORK_ID SOURCE_RECORD_ID [options]

Options:
  --scope OPERATIONS         Comma-separated EDA Scope; default Plan scope if omitted.
  --retention KEY=BOOL       Override the new EDA Run policy; repeatable.
  --workspaces-root DIR      Parent directory containing the workspace.
  -h, --help                 Show this help.

Replay creates a new branch Record, copies and immediately seals the exact
source candidate, then creates a new EDA Run with fresh queued Executions. It
does not reopen or mutate the source Record and does not dispatch EDA tools;
dispatch belongs to the later scheduler phase.
EOF
}

if [[ $# -lt 2 ]]; then
	usage >&2
	exit 2
fi
if [[ "$1" == "-h" || "$1" == "--help" ]]; then
	usage
	exit 0
fi

WORK_ID="$1"
SOURCE_RECORD_ID="$2"
shift 2
WORKSPACES_ROOT="$REPO_ROOT/workspaces"
EDA_SCOPE=""
RETENTION_ARGS=()

while [[ $# -gt 0 ]]; do
	case "$1" in
	--scope)
		[[ $# -ge 2 ]] || { echo "--scope requires a value" >&2; exit 2; }
		EDA_SCOPE="$2"
		shift 2
		;;
	--retention)
		[[ $# -ge 2 ]] || { echo "--retention requires KEY=BOOL" >&2; exit 2; }
		RETENTION_ARGS+=(--retention "$2")
		shift 2
		;;
	--workspaces-root)
		[[ $# -ge 2 ]] || { echo "--workspaces-root requires a value" >&2; exit 2; }
		WORKSPACES_ROOT="$2"
		shift 2
		;;
	-h | --help)
		usage
		exit 0
		;;
	*)
		echo "unknown argument: $1" >&2
		usage >&2
		exit 2
		;;
	esac
done

vg_require_safe_id "work ID" "$WORK_ID"
vg_require_safe_id "source record ID" "$SOURCE_RECORD_ID"
WORKSPACES_ROOT="$(cd "$WORKSPACES_ROOT" && pwd)"
SOURCE_INFO="$WORKSPACES_ROOT/$WORK_ID/records/$SOURCE_RECORD_ID/record.yaml"
if [[ ! -f "$SOURCE_INFO" ]]; then
	echo "source Record does not exist: $SOURCE_RECORD_ID" >&2
	exit 2
fi
if [[ "$(vg_metadata_get "$SOURCE_INFO" state)" != "sealed" ]]; then
	echo "source Record must be sealed" >&2
	exit 2
fi
SOURCE_HASH="$(vg_metadata_get "$SOURCE_INFO" candidate_state_sha256)"

NEW_RECORD_ID="$(
	"$SCRIPT_DIR/create_record.sh" "$WORK_ID" \
		--parent "$SOURCE_RECORD_ID" \
		--new-trajectory \
		--workspaces-root "$WORKSPACES_ROOT"
)"
NEW_HASH="$(
	"$SCRIPT_DIR/seal_record.sh" "$WORK_ID" "$NEW_RECORD_ID" \
		--workspaces-root "$WORKSPACES_ROOT"
)"
if [[ "$NEW_HASH" != "$SOURCE_HASH" ]]; then
	echo "replay candidate hash differs from source" >&2
	exit 2
fi

PREPARE_ARGS=(
	prepare-eda-run "$WORK_ID" "$NEW_RECORD_ID"
	--workspaces-root "$WORKSPACES_ROOT"
)
if [[ -n "$EDA_SCOPE" ]]; then
	PREPARE_ARGS+=(--scope "$EDA_SCOPE")
fi
PREPARE_ARGS+=("${RETENTION_ARGS[@]}")
PREPARED_JSON="$("$SCRIPT_DIR/manage_eda_run.sh" "${PREPARE_ARGS[@]}")"

printf 'replay_source_record_id\t%s\n' "$SOURCE_RECORD_ID"
printf 'replay_record_id\t%s\n' "$NEW_RECORD_ID"
printf 'candidate_state_sha256\t%s\n' "$NEW_HASH"
printf 'prepared_eda_run\t%s\n' "$PREPARED_JSON"
