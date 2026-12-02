#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
source "$SCRIPT_DIR/lib/workspace.sh"

usage() {
	cat <<'EOF'
Usage:
  scripts/create_candidate_group.sh WORK_ID --count N [options]

Options:
  --count N                  Number of draft candidate records to create.
  --parent RECORD_ID         Initialize every candidate from the same sealed parent.
  --generation-group-id ID   Override the generated short group ID.
  --no-inherit-candidate     Leave child runfiles empty instead of copying parent candidates.
  --workspaces-root DIR      Parent directory containing the workspace.
  -h, --help                 Show this help.

The command creates N independent draft records. Each receives a distinct
trajectory ID and the same generation_group_id. No expansions/ directory is
created; the records are the source of truth.

Output is a TSV table containing the group, slot, record, trajectory, and
runfiles path.
EOF
}

if [[ $# -eq 0 ]]; then
	usage >&2
	exit 2
fi
if [[ "$1" == "-h" || "$1" == "--help" ]]; then
	usage
	exit 0
fi

WORK_ID="$1"
shift

COUNT=""
PARENT_RECORD_ID=""
REQUESTED_GROUP_ID=""
INHERIT_CANDIDATE=1
WORKSPACES_ROOT="$REPO_ROOT/workspaces"

while [[ $# -gt 0 ]]; do
	case "$1" in
	--count)
		if [[ $# -lt 2 ]]; then
			echo "--count requires a value" >&2
			exit 2
		fi
		COUNT="$2"
		shift 2
		;;
	--parent)
		if [[ $# -lt 2 ]]; then
			echo "--parent requires a record ID" >&2
			exit 2
		fi
		PARENT_RECORD_ID="$2"
		shift 2
		;;
	--generation-group-id)
		if [[ $# -lt 2 ]]; then
			echo "--generation-group-id requires a value" >&2
			exit 2
		fi
		REQUESTED_GROUP_ID="$2"
		shift 2
		;;
	--no-inherit-candidate)
		INHERIT_CANDIDATE=0
		shift
		;;
	--workspaces-root)
		if [[ $# -lt 2 ]]; then
			echo "--workspaces-root requires a value" >&2
			exit 2
		fi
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
if [[ ! "$COUNT" =~ ^[1-9][0-9]*$ || "$COUNT" -gt 256 ]]; then
	echo "--count must be an integer from 1 through 256" >&2
	exit 2
fi
if [[ -n "$PARENT_RECORD_ID" ]]; then
	vg_require_safe_id "parent record ID" "$PARENT_RECORD_ID"
fi
if [[ -n "$REQUESTED_GROUP_ID" ]]; then
	vg_require_safe_id "generation group ID" "$REQUESTED_GROUP_ID"
fi

if [[ ! -d "$WORKSPACES_ROOT" ]]; then
	echo "workspaces root does not exist: $WORKSPACES_ROOT" >&2
	exit 2
fi
WORKSPACES_ROOT="$(cd "$WORKSPACES_ROOT" && pwd)"
WORK_DIR="$WORKSPACES_ROOT/$WORK_ID"
WORKSPACE_INFO_FILE="$WORK_DIR/workspace.yaml"
if [[ ! -f "$WORKSPACE_INFO_FILE" ]]; then
	echo "workspace does not exist: $WORK_ID" >&2
	exit 2
fi
if [[ "$(vg_metadata_get "$WORKSPACE_INFO_FILE" workspace_format_version)" != "6" ]]; then
	echo "unsupported workspace format; create a new workspace with create_work.sh" >&2
	exit 2
fi

if [[ -n "$REQUESTED_GROUP_ID" ]]; then
	if vg_group_exists "$WORK_DIR" "$REQUESTED_GROUP_ID"; then
		echo "generation group already exists: $REQUESTED_GROUP_ID" >&2
		exit 2
	fi
	GENERATION_GROUP_ID="$REQUESTED_GROUP_ID"
else
	GENERATION_GROUP_ID="$(vg_allocate_generation_group_id "$WORK_DIR")"
fi

CREATED_RECORD_IDS=()
GROUP_CREATE_IN_PROGRESS=1
cleanup_failed_group_create() {
	local status="$?"
	local record_id
	if [[ "$status" -ne 0 && "${GROUP_CREATE_IN_PROGRESS:-0}" -eq 1 ]]; then
		for record_id in "${CREATED_RECORD_IDS[@]}"; do
			if [[ "$record_id" == "$WORK_DIR/records/"* ]]; then
				rm -rf -- "$record_id"
			fi
		done
	fi
}
trap cleanup_failed_group_create EXIT

OUTPUT_ROWS=()
for ((index = 1; index <= COUNT; index++)); do
	create_args=(
		"$WORK_ID"
		--workspaces-root "$WORKSPACES_ROOT"
		--new-trajectory
		--generation-group-id "$GENERATION_GROUP_ID"
		--generation-index "$index"
	)
	if [[ -n "$PARENT_RECORD_ID" ]]; then
		create_args+=(--parent "$PARENT_RECORD_ID")
	fi
	if [[ "$INHERIT_CANDIDATE" -eq 0 ]]; then
		create_args+=(--no-inherit-candidate)
	fi

	RECORD_ID="$($SCRIPT_DIR/create_record.sh "${create_args[@]}")"
	RECORD_DIR="$WORK_DIR/records/$RECORD_ID"
	CREATED_RECORD_IDS+=("$RECORD_DIR")
	RECORD_INFO_FILE="$RECORD_DIR/record.yaml"
	TRAJECTORY_ID="$(vg_metadata_get "$RECORD_INFO_FILE" trajectory_id)"
	OUTPUT_ROWS+=("$GENERATION_GROUP_ID"$'\t'"$index"$'\t'"$RECORD_ID"$'\t'"$TRAJECTORY_ID"$'\t'"$RECORD_DIR/runfiles")
done

GROUP_CREATE_IN_PROGRESS=0
trap - EXIT
printf 'generation_group_id\tgeneration_index\trecord_id\ttrajectory_id\trunfiles_dir\n'
printf '%s\n' "${OUTPUT_ROWS[@]}"
