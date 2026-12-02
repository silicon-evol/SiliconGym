#!/usr/bin/env bash

# Helpers sourced by task runners. The public table stores process facts only;
# task-specific pass/fail semantics remain in evaluate.sh.

vg_evidence_phase_for_stage() {
	local stage_id="$1"
	case "$stage_id" in
	*-version) printf '%s\n' "inspect" ;;
	compile-* | build* | *-build) printf '%s\n' "compile" ;;
	simulate-* | run*) printf '%s\n' "simulate" ;;
	lint*) printf '%s\n' "lint" ;;
	synth* | prepare-synthesis-* | verify-synthesis-* | verify-asap7-*) printf '%s\n' "synthesize" ;;
	sta*) printf '%s\n' "sta" ;;
	power*) printf '%s\n' "power" ;;
	prepare-implementation-* | verify-implementation-*) printf '%s\n' "implementation" ;;
	*floorplan*) printf '%s\n' "floorplan" ;;
	*placement* | *-place) printf '%s\n' "placement" ;;
	*cts*) printf '%s\n' "cts" ;;
	*route*) printf '%s\n' "route" ;;
	*) printf '%s\n' "execute" ;;
	esac
}

vg_evidence_append_stage() {
	local stage_id="$1"
	local parent_stage_id="$2"
	local phase="$3"
	local target="$4"
	local case_id="$5"
	local runner_id="$6"
	local tool_id="$7"
	local started_utc="$8"
	local finished_utc="$9"
	local process_status="${10}"
	local exit_code="${11}"
	local command_ref="${12}"
	local log_ref="${13}"
	local log_retained="${14}"
	local table="${VG_EVIDENCE_DIR:?VG_EVIDENCE_DIR is required}/stages.tsv"
	local lock_file="$VG_EVIDENCE_DIR/stages.lock"
	local command_artifact_id
	local log_artifact_id

	# Wall clocks on virtualized/remote hosts can step backwards while a short
	# stage is running. Preserve the observed start and clamp the finish so the
	# persisted lifecycle never violates its required causal order.
	if [[ "$started_utc" != "-" && "$finished_utc" != "-" && \
		"$finished_utc" < "$started_utc" ]]; then
		finished_utc="$started_utc"
	fi

	# Format-5 production Executions use the normalized G2 Evidence planes.
	# Keep the legacy row shape for older standalone/qualification runners that
	# source this helper without explicitly selecting the normalized protocol.
	if [[ "${VG_EVIDENCE_FORMAT:-legacy}" == "normalized" ]]; then
		parent_stage_id="${parent_stage_id:--}"
		case_id="${case_id:--}"
		runner_id="${runner_id:--}"
		tool_id="${tool_id:--}"
		started_utc="${started_utc:--}"
		finished_utc="${finished_utc:--}"
		exit_code="${exit_code:--}"
		command_artifact_id="command-$stage_id"
		log_artifact_id="log-$stage_id"
		for field in \
			"$stage_id" "$parent_stage_id" "$phase" "$target" "$case_id" \
			"$runner_id" "$tool_id" "$started_utc" "$finished_utc" \
			"$process_status" "$exit_code" "$command_artifact_id" "$log_artifact_id"; do
			if [[ "$field" == *$'\t'* || "$field" == *$'\n'* ]]; then
				echo "evidence field contains a tab or newline" >&2
				return 2
			fi
		done

		exec {VG_EVIDENCE_LOCK_FD}>"$lock_file"
		flock "$VG_EVIDENCE_LOCK_FD"
		printf '1\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
			"$stage_id" "$parent_stage_id" "$phase" "$target" "$case_id" \
			"$runner_id" "$tool_id" "$started_utc" "$finished_utc" \
			"$process_status" "$exit_code" "$command_artifact_id" "$log_artifact_id" \
			>>"$table"
		flock -u "$VG_EVIDENCE_LOCK_FD"
		return 0
	fi

	for field in \
		"$stage_id" "$parent_stage_id" "$phase" "$target" "$case_id" \
		"$runner_id" "$tool_id" "$started_utc" "$finished_utc" \
		"$process_status" "$exit_code" "$command_ref" "$log_ref" "$log_retained"; do
		if [[ "$field" == *$'\t'* || "$field" == *$'\n'* ]]; then
			echo "evidence field contains a tab or newline" >&2
			return 2
		fi
	done

	exec {VG_EVIDENCE_LOCK_FD}>"$lock_file"
	flock "$VG_EVIDENCE_LOCK_FD"
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
		"$stage_id" "$parent_stage_id" "$phase" "$target" "$case_id" \
		"$runner_id" "$tool_id" "$started_utc" "$finished_utc" \
		"$process_status" "$exit_code" "$command_ref" "$log_ref" "$log_retained" \
		>>"$table"
	flock -u "$VG_EVIDENCE_LOCK_FD"
}

vg_evidence_append_item() {
	local json_line="$1"
	# Normalized production Evidence is emitted by the Task adapter into
	# observations.tsv and diagnostics.jsonl.  Legacy item emission remains a
	# no-op in that mode so already-qualified runners do not need to duplicate
	# parsing or maintain two competing Evidence authorities.
	if [[ "${VG_EVIDENCE_FORMAT:-legacy}" == "normalized" ]]; then
		return 0
	fi
	local items_file="${VG_EVIDENCE_DIR:?VG_EVIDENCE_DIR is required}/items.jsonl"
	local lock_file="$VG_EVIDENCE_DIR/items.lock"

	if [[ "$json_line" == *$'\n'* ]]; then
		echo "evidence JSON item must occupy one line" >&2
		return 2
	fi
	exec {VG_EVIDENCE_ITEM_LOCK_FD}>"$lock_file"
	flock "$VG_EVIDENCE_ITEM_LOCK_FD"
	printf '%s\n' "$json_line" >>"$items_file"
	flock -u "$VG_EVIDENCE_ITEM_LOCK_FD"
}
