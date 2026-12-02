#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
source "$SCRIPT_DIR/lib/workspace.sh"

usage() {
	cat <<'EOF'
Usage:
  scripts/prepare_design_assets.sh DESIGN --from-dir DIR [--snapshot ID] [--replace]

Copies a previously obtained upstream source tree into the design's immutable
assets directory, applying ASSETS_EXCLUDE.txt when present. The source commit
must match designs/DESIGN/SOURCE_COMMIT. The command validates symlinks,
generates ASSETS_MANIFEST.tsv, and atomically installs the snapshot.

This command is the explicit network-independent preparation phase. Normal
workspace creation and run_eda_scope.sh never fetch source code.
With --snapshot ID, metadata and assets belong to
data/designs/DESIGN/snapshots/ID; the Design-root snapshot is not modified.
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

DESIGN_NAME="$1"
shift
FROM_DIR=""
REPLACE=0
SNAPSHOT_ID=""
while [[ $# -gt 0 ]]; do
	case "$1" in
	--from-dir)
		if [[ $# -lt 2 ]]; then
			echo "--from-dir requires a value" >&2
			exit 2
		fi
		FROM_DIR="$2"
		shift 2
		;;
	--replace)
		REPLACE=1
		shift
		;;
	--snapshot)
		if [[ $# -lt 2 ]]; then
			echo "--snapshot requires a value" >&2
			exit 2
		fi
		SNAPSHOT_ID="$2"
		vg_require_safe_id "snapshot ID" "$SNAPSHOT_ID"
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

vg_require_safe_id "design name" "$DESIGN_NAME"
if [[ -z "$FROM_DIR" || ! -d "$FROM_DIR" ]]; then
	echo "--from-dir must name an existing directory" >&2
	exit 2
fi
FROM_DIR="$(cd "$FROM_DIR" && pwd -P)"
DESIGN_DIR="$REPO_ROOT/data/designs/$DESIGN_NAME"
SNAPSHOT_DIR="$DESIGN_DIR"
if [[ -n "$SNAPSHOT_ID" ]]; then
	SNAPSHOT_DIR="$DESIGN_DIR/snapshots/$SNAPSHOT_ID"
	if [[ -L "$DESIGN_DIR/snapshots" || -L "$SNAPSHOT_DIR" ]]; then
		echo "snapshot directory must not be symbolic" >&2
		exit 2
	fi
fi
SOURCE_COMMIT_FILE="$SNAPSHOT_DIR/SOURCE_COMMIT"
ASSETS_DIR="$SNAPSHOT_DIR/assets"
ASSETS_MANIFEST="$SNAPSHOT_DIR/ASSETS_MANIFEST.tsv"
EXCLUDE_FILE="$SNAPSHOT_DIR/ASSETS_EXCLUDE.txt"

if [[ ! -d "$DESIGN_DIR" || ! -f "$SOURCE_COMMIT_FILE" ]]; then
	echo "design metadata is incomplete: $DESIGN_DIR" >&2
	exit 2
fi
EXPECTED_COMMIT="$(tr -d '[:space:]' <"$SOURCE_COMMIT_FILE")"
if [[ ! "$EXPECTED_COMMIT" =~ ^[0-9a-fA-F]{40}$ ]]; then
	echo "SOURCE_COMMIT must contain a full 40-character Git commit" >&2
	exit 2
fi
ACTUAL_COMMIT="$(git -C "$FROM_DIR" rev-parse HEAD 2>/dev/null || true)"
if [[ "$ACTUAL_COMMIT" != "$EXPECTED_COMMIT" ]]; then
	echo "source checkout commit '$ACTUAL_COMMIT' does not match '$EXPECTED_COMMIT'" >&2
	exit 2
fi

if [[ -e "$ASSETS_DIR" && "$REPLACE" -ne 1 ]]; then
	echo "assets already exist; pass --replace to atomically replace them" >&2
	exit 2
fi

PREPARED_DIR="$(mktemp -d "$SNAPSHOT_DIR/.assets.prepare.XXXXXX")"
PREPARED_MANIFEST="$(mktemp "$SNAPSHOT_DIR/.assets-manifest.prepare.XXXXXX")"
PREPARE_IN_PROGRESS=1
cleanup_failed_prepare() {
	local status="$?"
	if [[ "${PREPARE_IN_PROGRESS:-0}" -eq 1 ]]; then
		rm -rf -- "$PREPARED_DIR"
		rm -f -- "$PREPARED_MANIFEST"
	fi
	return "$status"
}
trap cleanup_failed_prepare EXIT

RSYNC_ARGS=(-a)
if [[ -f "$EXCLUDE_FILE" ]]; then
	RSYNC_ARGS+=(--exclude-from="$EXCLUDE_FILE")
fi
rsync "${RSYNC_ARGS[@]}" "$FROM_DIR/" "$PREPARED_DIR/"
vg_verify_tree_symlinks "$PREPARED_DIR"
"$SCRIPT_DIR/build_assets_manifest.sh" "$PREPARED_DIR" "$PREPARED_MANIFEST" >/dev/null

OLD_ASSETS_DIR=""
if [[ -e "$ASSETS_DIR" ]]; then
	OLD_ASSETS_DIR="$SNAPSHOT_DIR/.assets.previous.$(vg_random_hex)"
	mv -- "$ASSETS_DIR" "$OLD_ASSETS_DIR"
fi
mv -- "$PREPARED_DIR" "$ASSETS_DIR"
mv -- "$PREPARED_MANIFEST" "$ASSETS_MANIFEST"
if [[ -n "$OLD_ASSETS_DIR" ]]; then
	rm -rf -- "$OLD_ASSETS_DIR"
fi

PREPARE_IN_PROGRESS=0
trap - EXIT
printf 'design=%s\n' "$DESIGN_NAME"
printf 'source_commit=%s\n' "$EXPECTED_COMMIT"
printf 'assets_dir=%s\n' "$ASSETS_DIR"
printf 'assets_manifest_sha256=%s\n' "$(sha256sum "$ASSETS_MANIFEST" | awk '{ print $1 }')"
