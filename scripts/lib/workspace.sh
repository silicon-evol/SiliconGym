#!/usr/bin/env bash

# Shared helpers for workspace and record lifecycle scripts. This file is meant
# to be sourced; callers remain responsible for enabling their preferred shell
# options.

vg_id_is_safe() {
	local value="$1"
	[[ "$value" =~ ^[A-Za-z0-9_.-]+$ ]]
}

vg_require_safe_id() {
	local label="$1"
	local value="$2"

	if ! vg_id_is_safe "$value"; then
		echo "invalid $label: $value" >&2
		return 2
	fi
}

# Published hierarchy segments use the same portable spelling as short IDs,
# with one extra restriction: "--" is reserved as the reversible separator in
# a global Instance ID.
vg_require_instance_path_segment() {
	local label="$1"
	local value="$2"

	vg_require_safe_id "$label" "$value" || return
	if [[ "$value" == *--* ]]; then
		echo "invalid $label (consecutive '--' is reserved): $value" >&2
		return 2
	fi
}

vg_instance_id_from_parts() {
	local design="$1"
	local subdesign="$2"
	local task="$3"
	local instance="$4"

	vg_require_instance_path_segment "design name" "$design" || return
	vg_require_instance_path_segment "subdesign name" "$subdesign" || return
	vg_require_instance_path_segment "task name" "$task" || return
	vg_require_instance_path_segment "instance name" "$instance" || return
	printf '%s--subdesigns--%s--tasks--%s--instances--%s\n' \
		"$design" "$subdesign" "$task" "$instance"
}

vg_registry_get() {
	local registry_file="$1"
	local instance_id="$2"
	local requested_column="$3"

	if [[ ! -f "$registry_file" ]]; then
		echo "Instance Registry does not exist: $registry_file" >&2
		return 2
	fi
	awk -F '\t' -v instance_id="$instance_id" -v requested_column="$requested_column" '
		NR == 1 {
			for (column = 1; column <= NF; column++) {
				if ($column == requested_column) requested_index = column
				if ($column == "instance_id") instance_index = column
			}
			if (!requested_index || !instance_index) exit 2
			next
		}
		$instance_index == instance_id {
			print $requested_index
			found++
		}
		END {
			if (found != 1) exit 3
		}
	' "$registry_file"
}

vg_verify_instance_registry() {
	local repo_root="$1"
	python3 "$repo_root/scripts/build_instance_registry.py" --check --quiet
}

vg_random_hex() {
	printf '%04x%04x' "$RANDOM" "$RANDOM"
}

vg_utc_compact() {
	date -u +%Y%m%dT%H%M%SZ
}

vg_utc_iso() {
	date -u +%Y-%m-%dT%H:%M:%SZ
}

vg_metadata_get() {
	local metadata_file="$1"
	local requested_key="$2"
	local library_dir
	local scripts_dir

	if [[ "$metadata_file" == *.yaml || "$metadata_file" == *.yml ]]; then
		library_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
		scripts_dir="$(cd "$library_dir/.." && pwd)"
		python3 "$scripts_dir/protocol_value.py" "$metadata_file" "$requested_key"
		return
	fi

	awk -F '\t' -v requested_key="$requested_key" '
		NR > 1 && $1 == requested_key {
			print $2
			exit
		}
	' "$metadata_file"
}

vg_metadata_set() {
	local metadata_file="$1"
	local requested_key="$2"
	local requested_value="$3"
	local temporary_file

	if [[ ! -f "$metadata_file" ]]; then
		echo "metadata file does not exist: $metadata_file" >&2
		return 2
	fi
	if [[ ! "$requested_key" =~ ^[a-z][a-z0-9_]*$ ]]; then
		echo "invalid metadata key: $requested_key" >&2
		return 2
	fi
	if [[ "$requested_value" == *$'\t'* || "$requested_value" == *$'\n'* ]]; then
		echo "metadata value contains a tab or newline: $requested_key" >&2
		return 2
	fi

	temporary_file="$(mktemp "${metadata_file}.tmp.XXXXXX")"
	if ! awk -F '\t' -v OFS='\t' \
		-v requested_key="$requested_key" \
		-v requested_value="$requested_value" '
		NR == 1 {
			if ($1 != "key" || $2 != "value") {
				exit 2
			}
			print
			next
		}
		$1 == requested_key {
			if (!written) {
				print requested_key, requested_value
				written = 1
			}
			next
		}
		{ print }
		END {
			if (!written) {
				print requested_key, requested_value
			}
		}
	' "$metadata_file" >"$temporary_file"; then
		rm -f -- "$temporary_file"
		echo "invalid metadata table: $metadata_file" >&2
		return 2
	fi
	chmod --reference="$metadata_file" "$temporary_file"
	mv -- "$temporary_file" "$metadata_file"
}

vg_workspace_info_file() {
	local work_dir="$1"
	printf '%s\n' "$work_dir/workspace.yaml"
}

vg_record_info_file() {
	local record_dir="$1"
	printf '%s\n' "$record_dir/record.yaml"
}

vg_trajectory_exists() {
	local work_dir="$1"
	local trajectory_id="$2"
	local workspace_info
	local record_info

	workspace_info="$(vg_workspace_info_file "$work_dir")"
	if [[ -f "$workspace_info" ]] &&
		[[ "$(vg_metadata_get "$workspace_info" initial_trajectory_id)" == "$trajectory_id" ]]; then
		return 0
	fi

	for record_info in "$work_dir"/records/*/record.yaml; do
		if [[ -f "$record_info" ]] &&
			[[ "$(vg_metadata_get "$record_info" trajectory_id)" == "$trajectory_id" ]]; then
			return 0
		fi
	done
	return 1
}

vg_allocate_trajectory_id() {
	local work_dir="$1"
	local candidate_id
	local attempt

	for attempt in {1..32}; do
		candidate_id="trj-$(vg_random_hex)"
		if ! vg_trajectory_exists "$work_dir" "$candidate_id"; then
			printf '%s\n' "$candidate_id"
			return 0
		fi
	done

	echo "could not allocate a unique trajectory ID" >&2
	return 2
}

vg_group_exists() {
	local work_dir="$1"
	local group_id="$2"
	local record_info

	for record_info in "$work_dir"/records/*/record.yaml; do
		if [[ -f "$record_info" ]] &&
			[[ "$(vg_metadata_get "$record_info" generation_group_id)" == "$group_id" ]]; then
			return 0
		fi
	done
	return 1
}

vg_allocate_generation_group_id() {
	local work_dir="$1"
	local candidate_id
	local attempt

	for attempt in {1..32}; do
		candidate_id="gen-$(vg_random_hex)"
		if ! vg_group_exists "$work_dir" "$candidate_id"; then
			printf '%s\n' "$candidate_id"
			return 0
		fi
	done

	echo "could not allocate a unique generation group ID" >&2
	return 2
}

vg_path_is_safe_relative() {
	local relative_path="$1"

	[[ -n "$relative_path" ]] &&
		[[ "$relative_path" != /* ]] &&
		[[ "$relative_path" != "." ]] &&
		[[ "$relative_path" != ./* ]] &&
		[[ "$relative_path" != ".." ]] &&
		[[ "$relative_path" != ../* ]] &&
		[[ "$relative_path" != */../* ]] &&
		[[ "$relative_path" != */.. ]] &&
		[[ "$relative_path" != *$'\t'* ]] &&
		[[ "$relative_path" != *$'\n'* ]]
}

# Hash a small immutable definition tree without depending on directory mtimes.
# Regular files contribute their mode, relative path, content hash, and size;
# symbolic links contribute their mode, relative path, and literal link text.
vg_tree_state_sha256() {
	local tree_root="$1"
	local canonical_root
	local manifest_file
	local entry
	local relative_path
	local mode
	local digest
	local size_bytes
	local link_target

	if [[ ! -d "$tree_root" ]]; then
		echo "tree does not exist: $tree_root" >&2
		return 2
	fi
	canonical_root="$(cd "$tree_root" && pwd)"
	manifest_file="$(mktemp)"
	while IFS= read -r -d '' entry; do
		relative_path="${entry#"$canonical_root"/}"
		if ! vg_path_is_safe_relative "$relative_path"; then
			rm -f -- "$manifest_file"
			echo "tree contains an unsafe path: $relative_path" >&2
			return 2
		fi
		mode="$(stat -c %a "$entry")"
		if [[ -L "$entry" ]]; then
			link_target="$(readlink "$entry")"
			printf 'symlink\t%s\t%s\t%s\n' "$mode" "$relative_path" "$link_target"
		elif [[ -f "$entry" ]]; then
			digest="$(sha256sum "$entry" | awk '{ print $1 }')"
			size_bytes="$(stat -c %s "$entry")"
			printf 'file\t%s\t%s\t%s\t%s\n' \
				"$mode" "$relative_path" "$digest" "$size_bytes"
		fi
	done < <(find -P "$canonical_root" \( -type f -o -type l \) -print0 | LC_ALL=C sort -z) \
		>"$manifest_file"
	digest="$(sha256sum "$manifest_file" | awk '{ print $1 }')"
	rm -f -- "$manifest_file"
	printf '%s\n' "$digest"
}

# Trusted assets may preserve upstream symlinks, but every target must resolve
# to an existing path under the same immutable asset root.
vg_verify_tree_symlinks() {
	local tree_root="$1"
	local canonical_root
	local link_path
	local resolved_target

	if [[ ! -d "$tree_root" ]]; then
		echo "tree does not exist: $tree_root" >&2
		return 2
	fi
	canonical_root="$(cd "$tree_root" && pwd -P)"
	while IFS= read -r -d '' link_path; do
		resolved_target="$(readlink -f "$link_path" 2>/dev/null || true)"
		if [[ -z "$resolved_target" ]]; then
			echo "asset symlink has a missing target: $link_path" >&2
			return 2
		fi
		if [[ "$resolved_target" != "$canonical_root" &&
			"$resolved_target" != "$canonical_root/"* ]]; then
			echo "asset symlink escapes its trusted root: $link_path" >&2
			return 2
		fi
	done < <(find -P "$canonical_root" -type l -print0)
}
