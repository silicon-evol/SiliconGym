#!/usr/bin/env bash

# Shared lifecycle envelope for task-specific evaluators.  This file does not
# define evaluation semantics; it only proves that an evaluator reached a
# deliberate terminal result and names the task-owned summary that contains it.

vg_evaluator_status_path() {
	local record_dir="$1"
	printf '%s\n' "$record_dir/evaluation/evaluator-status.tsv"
}

vg_evaluation_summary_is_safe() {
	local record_dir="$1"
	local summary_ref="$2"
	local evaluation_root
	local summary_path
	local resolved_summary

	if [[ -z "$summary_ref" || "$summary_ref" == /* ||
		"$summary_ref" == ".." || "$summary_ref" == ../* ||
		"$summary_ref" == */../* || "$summary_ref" == */.. ||
		"$summary_ref" == *$'\t'* || "$summary_ref" == *$'\n'* ||
		"$summary_ref" == *$'\r'* ||
		"$summary_ref" != evaluation/* ]]; then
		return 1
	fi
	summary_path="$record_dir/$summary_ref"
	if [[ ! -f "$summary_path" || -L "$summary_path" ||
		! -d "$record_dir/evaluation" || -L "$record_dir/evaluation" ]]; then
		return 1
	fi
	evaluation_root="$(readlink -f -- "$record_dir/evaluation")" || return 1
	resolved_summary="$(readlink -f -- "$summary_path")" || return 1
	[[ "$resolved_summary" == "$evaluation_root"/* ]]
}

vg_publish_evaluator_status() {
	local record_dir="$1"
	local summary_ref="$2"
	local status_path
	local temporary_path

	if ! vg_evaluation_summary_is_safe "$record_dir" "$summary_ref"; then
		echo "cannot publish evaluator status for an unsafe or missing summary: $summary_ref" >&2
		return 70
	fi
	status_path="$(vg_evaluator_status_path "$record_dir")"
	temporary_path="$(mktemp "${status_path}.tmp.XXXXXX")" || return 70
	{
		printf 'schema_version\tevaluation_status\tsummary_ref\n'
		printf 'veriloggym.evaluator-status.v1\tcompleted\t%s\n' "$summary_ref"
	} >"$temporary_path"
	mv -- "$temporary_path" "$status_path"
}

vg_validate_evaluator_status() {
	local record_dir="$1"
	local status_path
	local header
	local row
	local extra
	local schema_version
	local evaluation_status
	local summary_ref
	local trailing

	status_path="$(vg_evaluator_status_path "$record_dir")"
	if [[ ! -f "$status_path" || -L "$status_path" ]]; then
		echo "evaluator completion status is missing" >&2
		return 1
	fi
	{
		IFS= read -r header || true
		IFS= read -r row || true
		IFS= read -r extra || true
	} <"$status_path"
	if [[ "$header" != $'schema_version\tevaluation_status\tsummary_ref' ||
		-z "$row" || -n "$extra" ]]; then
		echo "evaluator completion status has an invalid table shape" >&2
		return 1
	fi
	IFS=$'\t' read -r schema_version evaluation_status summary_ref trailing <<<"$row"
	if [[ "$schema_version" != "veriloggym.evaluator-status.v1" ||
		"$evaluation_status" != "completed" || -n "$trailing" ]]; then
		echo "evaluator completion status has invalid values" >&2
		return 1
	fi
	if ! vg_evaluation_summary_is_safe "$record_dir" "$summary_ref"; then
		echo "evaluator completion status references an unsafe or missing summary" >&2
		return 1
	fi
	printf '%s\n' "$summary_ref"
}

vg_task_verdict_from_evaluator_exit() {
	case "$1" in
	0) printf '%s\n' "pass" ;;
	1) printf '%s\n' "fail" ;;
	2) printf '%s\n' "indeterminate" ;;
	*) return 1 ;;
	esac
}

vg_resolve_record_outcome() {
	local integrity_status="$1"
	local runner_status="$2"
	local contract_status="$3"
	local evaluator_status="$4"
	local task_verdict="not_available"
	local final_status

	if [[ "$integrity_status" -ne 0 ]]; then
		printf 'failed\tinvalidated\tnot_available\t70\n'
		return 0
	fi
	if [[ "$contract_status" -ne 0 ]]; then
		final_status=70
		if [[ "$runner_status" -ne 0 ]]; then
			final_status="$runner_status"
		fi
		printf 'failed\terror\tnot_available\t%s\n' "$final_status"
		return 0
	fi
	if ! task_verdict="$(vg_task_verdict_from_evaluator_exit "$evaluator_status")"; then
		printf 'failed\terror\tnot_available\t70\n'
		return 0
	fi
	if [[ "$runner_status" -ne 0 && "$task_verdict" != "fail" ]]; then
		printf 'failed\tinvalidated\tnot_available\t%s\n' "$runner_status"
		return 0
	fi
	printf 'completed\tcompleted\t%s\t%s\n' "$task_verdict" "$evaluator_status"
}
