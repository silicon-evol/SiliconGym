#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib/workspace.sh"

usage() {
	cat <<'EOF'
Usage:
  scripts/build_assets_manifest.sh ASSETS_DIR OUTPUT_TSV

Writes a deterministic manifest for regular files and trusted symlinks. The
output is installed atomically and its SHA-256 is printed on stdout.
EOF
}

if [[ $# -ne 2 ]]; then
	usage >&2
	exit 2
fi

ASSETS_DIR="$1"
OUTPUT_TSV="$2"
if [[ ! -d "$ASSETS_DIR" ]]; then
	echo "assets directory does not exist: $ASSETS_DIR" >&2
	exit 2
fi
ASSETS_DIR="$(cd "$ASSETS_DIR" && pwd -P)"
mkdir -p "$(dirname "$OUTPUT_TSV")"
OUTPUT_DIR="$(cd "$(dirname "$OUTPUT_TSV")" && pwd)"
OUTPUT_TSV="$OUTPUT_DIR/$(basename "$OUTPUT_TSV")"

vg_verify_tree_symlinks "$ASSETS_DIR"
TEMP_MANIFEST="$(mktemp "$OUTPUT_TSV.tmp.XXXXXX")"
MANIFEST_IN_PROGRESS=1
cleanup_failed_manifest() {
	local status="$?"
	if [[ "$status" -ne 0 && "${MANIFEST_IN_PROGRESS:-0}" -eq 1 ]]; then
		rm -f -- "$TEMP_MANIFEST"
	fi
}
trap cleanup_failed_manifest EXIT

printf 'relative_path\tfile_type\tmode\tsha256\tsize_bytes\tlink_target\n' >"$TEMP_MANIFEST"
while IFS= read -r -d '' entry; do
	relative_path="${entry#"$ASSETS_DIR"/}"
	if ! vg_path_is_safe_relative "$relative_path"; then
		echo "assets contain an unsafe path: $relative_path" >&2
		exit 2
	fi
	mode="$(stat -c %a "$entry")"
	if [[ -L "$entry" ]]; then
		printf '%s\tsymlink\t%s\t-\t%s\t%s\n' \
			"$relative_path" "$mode" "$(stat -c %s "$entry")" "$(readlink "$entry")" \
			>>"$TEMP_MANIFEST"
	else
		printf '%s\tfile\t%s\t%s\t%s\t-\n' \
			"$relative_path" \
			"$mode" \
			"$(sha256sum "$entry" | awk '{ print $1 }')" \
			"$(stat -c %s "$entry")" \
			>>"$TEMP_MANIFEST"
	fi
done < <(find -P "$ASSETS_DIR" \( -type f -o -type l \) -print0 | LC_ALL=C sort -z)

mv -- "$TEMP_MANIFEST" "$OUTPUT_TSV"
MANIFEST_IN_PROGRESS=0
trap - EXIT
sha256sum "$OUTPUT_TSV" | awk '{ print $1 }'
