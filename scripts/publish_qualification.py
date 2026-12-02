#!/usr/bin/env python3
"""Publish one immutable Qualification result from terminal Record evidence."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import csv
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence

import yaml

SCRIPTS_DIR = Path(__file__).resolve().parent
from veriloggym._runtime import project_paths
from veriloggym._runtime.file_io import atomic_write_bytes as _atomic_write
from veriloggym._runtime.file_io import sha256_file as _sha256_file
from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym.contracts import OPERATION_ORDER

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = project_paths.data_root(REPO_ROOT)
DEFAULT_RESULTS_DIR = DATA_ROOT / "registry" / "qualifications" / "results"
FACET_STATUS = ("passed", "failed", "unqualified")


class QualificationPublishError(ValueError):
    """A stable publication error caused by invalid or inconsistent evidence."""


@dataclass(frozen=True)
class TerminalRun:
    record_dir: Path
    record: dict[str, Any]
    request: dict[str, Any]
    terminal: dict[str, Any]
    feedback: dict[str, Any]
    resolved_plan: dict[str, Any]
    configurations: tuple[dict[str, Any], ...]
    environments: tuple[dict[str, Any], ...]
    dispatch: dict[str, Any] | None = None


def _repo_reference(path: Path, label: str) -> dict[str, str]:
    if path.is_symlink() or not path.is_file():
        raise QualificationPublishError(f"{label} is not a regular file: {path}")
    path = path.resolve()
    try:
        serialized = project_paths.logical_path(path, repo_root=REPO_ROOT)
    except project_paths.ProjectPathError as exc:
        raise QualificationPublishError(
            f"{label} must be inside the project roots: {path}"
        ) from exc
    return {"path": serialized, "sha256": _sha256_file(path)}


def _read_run_events(path: Path) -> list[dict[str, Any]]:
    PROTOCOL.validate_eda_run_log(path)
    events: list[dict[str, Any]] = []
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, delimiter="\t", quoting=csv.QUOTE_NONE)
        header = tuple(next(reader))
        if header != PROTOCOL.EDA_RUN_HEADER:  # pragma: no cover - validator owns this
            raise QualificationPublishError("EDA Run header changed during publication")
        for line_number, row in enumerate(reader, start=2):
            events.append(PROTOCOL._parse_eda_run_row(row, line_number))
    return events


def _undispatched_dependency(execution: dict[str, Any]) -> bool:
    """A blocked consumer has no observed provider environment to certify."""
    return (
        execution["status"] == "completed"
        and execution["failure_kind"] == "dependency_failure"
        and execution["environment_resolution"] is None
        and not execution["produces_artifacts"]
        and not execution["consumes_artifacts"]
    )


def _select_terminal_run(
    record_dir: Path, eda_run_id: str | None, *, allow_dependency_failure: bool = False
) -> TerminalRun:
    record_dir = record_dir.resolve()
    record_path = record_dir / "record.yaml"
    record = PROTOCOL._load_document(record_path)
    PROTOCOL.validate_document("record", record)
    if record["state"] != "sealed":
        raise QualificationPublishError(f"Qualification Record is not sealed: {record_dir}")

    events = _read_run_events(record_dir / "executions" / "runs.tsv")
    by_run: dict[str, list[dict[str, Any]]] = {}
    for event in events:
        by_run.setdefault(event["eda_run_id"], []).append(event)
    completed = [
        (run_id, rows)
        for run_id, rows in by_run.items()
        if rows[-1]["event"] == "completed"
    ]
    if eda_run_id is None:
        if len(completed) != 1:
            raise QualificationPublishError(
                f"Record must contain exactly one completed EDA Run or name one explicitly: "
                f"{record_dir} has {len(completed)}"
            )
        selected_id, selected = completed[0]
    else:
        selected = by_run.get(eda_run_id)
        selected_id = eda_run_id
        if selected is None or selected[-1]["event"] != "completed":
            raise QualificationPublishError(
                f"EDA Run is absent or nonterminal: {record_dir}:{eda_run_id}"
            )

    request = selected[0]
    terminal = selected[-1]
    feedback_path = record_dir / terminal["scope_feedback_path"]
    if _sha256_file(feedback_path) != terminal["scope_feedback_sha256"]:
        raise QualificationPublishError(
            f"Scope Feedback hash mismatch: {record_dir}:{selected_id}"
        )
    feedback = PROTOCOL._load_document(feedback_path)
    PROTOCOL.validate_document("scope-feedback", feedback)
    if (
        feedback["instance_id"] != record["instance_id"]
        or feedback["definition_sha256"] != record["definition_sha256"]
        or feedback["record_id"] != record["record_id"]
        or feedback["eda_run_id"] != selected_id
    ):
        raise QualificationPublishError(
            f"Scope Feedback identity disagrees with Record: {record_dir}:{selected_id}"
        )

    resolved_plan_path = record_dir / request["resolved_plan_path"]
    if _sha256_file(resolved_plan_path) != request["resolved_plan_sha256"]:
        raise QualificationPublishError(
            f"resolved EvaluationPlan hash mismatch: {record_dir}:{selected_id}"
        )
    plan = PROTOCOL._load_document(resolved_plan_path)
    PROTOCOL.validate_document("resolved-evaluation-plan", plan)
    configurations = tuple(
        {
            "operation": node["operation"],
            "id": node["configuration"]["id"],
            "sha256": node["configuration"]["sha256"],
        }
        for node in plan["nodes"]
    )

    executions = {
        event["operation"]: event["execution_id"]
        for event in selected
        if event["event"] in PROTOCOL.EXECUTION_BIND_EVENTS
    }
    environments: list[dict[str, Any]] = []
    for operation in request["requested_scope"]:
        execution_id = executions.get(operation)
        if execution_id is None:
            raise QualificationPublishError(
                f"completed EDA Run has no {operation} Execution: {record_dir}:{selected_id}"
            )
        environment_path = (
            record_dir
            / "executions"
            / operation
            / execution_id
            / "execution-environment.yaml"
        )
        if not environment_path.exists() and allow_dependency_failure:
            execution = PROTOCOL._load_document(environment_path.parent / "execution.yaml")
            PROTOCOL.validate_document("execution", execution)
            if (
                execution["execution_id"] == execution_id
                and execution["operation"] == operation
                and execution["eda_run_id"] == selected_id
                and _undispatched_dependency(execution)
                and not (environment_path.parent / "evidence/stages.tsv").exists()
            ):
                # Use the Runtime's same hash/graph/identity checks, rather
                # than accepting a dependency_failure label on its own.
                from veriloggym._runtime import eda_scheduler
                from veriloggym._runtime import protocol_runtime
                try:
                    context = protocol_runtime.resolve_record(
                        record['work_id'], record['record_id'], record_dir.parents[2])
                    if context.record_dir != record_dir:
                        raise QualificationPublishError('Dependency Record path mismatch')
                    eda_scheduler.verified_dependency_skip(context, execution_id)
                except (ValueError, OSError, KeyError, TypeError) as exc:
                    raise QualificationPublishError('Unverified dependency skip') from exc
                # The positive reference still supplies a complete environment
                # key. Do not fabricate an environment for this skipped node.
                continue
        environment = PROTOCOL._load_document(environment_path)
        PROTOCOL.validate_document("environment-resolution", environment)
        prepared = environment["prepared_environment"]
        environments.append(
            {
                "operation": operation,
                "provider_identity_sha256": environment["provider"][
                    "provider_identity_sha256"
                ],
                "tool_environment": {
                    "id": environment["tool_environment"]["id"],
                    "sha256": environment["tool_environment"]["sha256"],
                },
                "prepared_environment": (
                    None
                    if prepared is None
                    else {"id": prepared["id"], "sha256": prepared["sha256"]}
                ),
            }
        )

    canonical_scope = tuple(
        operation
        for operation in OPERATION_ORDER
        if operation in request["requested_scope"]
    )
    if tuple(request["requested_scope"]) != canonical_scope:
        raise QualificationPublishError("EDA Run Scope is not canonically ordered")
    if tuple(item["operation"] for item in configurations) != canonical_scope:
        raise QualificationPublishError(
            "resolved EvaluationPlan node order does not match EDA Scope"
        )
    from veriloggym._runtime.durable_runtime import load_dispatch_binding
    dispatch = load_dispatch_binding(record_dir, record, selected_id, request['resolved_plan_sha256'])
    return TerminalRun(
        record_dir=record_dir,
        record=record,
        request=request,
        terminal=terminal,
        feedback=feedback,
        resolved_plan=plan,
        configurations=configurations,
        environments=tuple(environments),
        dispatch=dispatch,
    )


def _assert_same_key(reference: TerminalRun, other: TerminalRun, label: str) -> None:
    comparisons = (
        ("instance_id", reference.record["instance_id"], other.record["instance_id"]),
        (
            "definition_sha256",
            reference.record["definition_sha256"],
            other.record["definition_sha256"],
        ),
        (
            "eda_scope",
            tuple(reference.request["requested_scope"]),
            tuple(other.request["requested_scope"]),
        ),
        (
            "evaluation_plan_sha256",
            reference.request["evaluation_plan_sha256"],
            other.request["evaluation_plan_sha256"],
        ),
        ("configurations", reference.configurations, other.configurations),
        ("dispatch", reference.dispatch, other.dispatch),
    )
    for field, expected, actual in comparisons:
        if actual != expected:
            raise QualificationPublishError(
                f"negative evidence {label} changes Qualification key {field}"
            )


def _eda_evidence(evidence_id: str, run: TerminalRun) -> dict[str, Any]:
    return {
        "evidence_id": evidence_id,
        "kind": "eda-run",
        "work_id": run.record["work_id"],
        "record_id": run.record["record_id"],
        "eda_run_id": run.feedback["eda_run_id"],
        "candidate_state_sha256": run.record["candidate_state_sha256"],
        "scope_feedback_sha256": run.terminal["scope_feedback_sha256"],
        "score": run.feedback["score"],
        **({"score_range": run.feedback["score_range"]} if "score_range" in run.feedback else {}),
        "failure_kind": run.feedback["failure_kind"],
    }


def _parse_negative(value: Sequence[str]) -> tuple[str, str, Path, str | None]:
    case_id, expected, path_text, *remainder = value
    eda_run_id = remainder[0] if remainder else None
    try:
        PROTOCOL._validate_identifier_value(case_id, "negative case ID")
    except PROTOCOL.ProtocolValidationError as exc:
        raise QualificationPublishError(str(exc)) from exc
    if expected not in {
        "candidate_failure",
        "dependency_failure",
        "infrastructure_error",
    }:
        raise QualificationPublishError(
            f"negative case {case_id} has invalid expected failure kind: {expected}"
        )
    path = Path(path_text)
    if not path.is_absolute():
        path = project_paths.resolve_user_path(path, repo_root=REPO_ROOT)
    return case_id, expected, path, eda_run_id


def _facet(
    status: str,
    summary: str,
    evidence_ids: Iterable[str],
) -> dict[str, Any]:
    if status not in FACET_STATUS:
        raise QualificationPublishError(f"invalid facet status: {status}")
    return {
        "status": status,
        "evidence_ids": list(evidence_ids),
        "summary": summary,
    }


def publish(
    *,
    qualification_id: str,
    reference_record_dir: Path,
    reference_eda_run_id: str | None,
    suite_id: str,
    suite_version: str,
    suite_path: Path,
    negatives: Sequence[Sequence[str]],
    oracle_isolation: str,
    oracle_isolation_summary: str,
    oracle_isolation_report: Path | None,
    agent_visibility: str,
    agent_visibility_summary: str,
    agent_visibility_report: Path | None,
) -> dict[str, Any]:
    for value, label in (
        (qualification_id, "qualification_id"),
        (suite_id, "suite ID"),
        (suite_version, "suite version"),
    ):
        try:
            PROTOCOL._validate_identifier_value(value, label)
        except PROTOCOL.ProtocolValidationError as exc:
            raise QualificationPublishError(str(exc)) from exc

    reference = _select_terminal_run(reference_record_dir, reference_eda_run_id)
    evidence: list[dict[str, Any]] = [_eda_evidence("reference", reference)]
    reference_passed = (
        reference.feedback["score"] >= 1
        and reference.feedback["failure_kind"] is None
    )
    negative_cases: list[dict[str, Any]] = []
    for raw in negatives:
        case_id, expected, path, run_id = _parse_negative(raw)
        negative = _select_terminal_run(path, run_id, allow_dependency_failure=True)
        _assert_same_key(reference, negative, case_id)
        evidence_id = f"negative-{case_id}"
        evidence.append(_eda_evidence(evidence_id, negative))
        passed = (
            negative.feedback["failure_kind"] == expected
            and negative.feedback["score"] < 1
        )
        negative_cases.append(
            {
                "case_id": case_id,
                "status": "passed" if passed else "failed",
                "expected_failure_kind": expected,
                "evidence_id": evidence_id,
                "summary": (
                    f"Observed {negative.feedback['failure_kind']} with score "
                    f"{negative.feedback['score']}."
                ),
            }
        )

    audit_ids: dict[str, list[str]] = {
        "oracle_isolation": [],
        "agent_visibility": [],
    }
    for facet_name, status, report in (
        ("oracle_isolation", oracle_isolation, oracle_isolation_report),
        ("agent_visibility", agent_visibility, agent_visibility_report),
    ):
        if status not in FACET_STATUS:
            raise QualificationPublishError(
                f"invalid {facet_name} status: {status}"
            )
        if status in {"passed", "failed"} and report is None:
            raise QualificationPublishError(
                f"{facet_name} status={status} requires an audit report"
            )
        if report is not None:
            audit_document = PROTOCOL._load_document(report)
            PROTOCOL.validate_document("agent-view-audit", audit_document)
            if (
                audit_document["instance"]["id"]
                != reference.record["instance_id"]
                or audit_document["instance"]["definition_sha256"]
                != reference.record["definition_sha256"]
            ):
                raise QualificationPublishError(
                    f"{facet_name} audit report belongs to a different Instance definition"
                )
            if audit_document["facets"][facet_name] != status:
                raise QualificationPublishError(
                    f"{facet_name} status={status} disagrees with audit report status="
                    f"{audit_document['facets'][facet_name]}"
                )
            reference_data = _repo_reference(report, f"{facet_name} audit report")
            evidence_id = f"{facet_name}-audit"
            evidence.append(
                {
                    "evidence_id": evidence_id,
                    "kind": "audit-report",
                    **reference_data,
                }
            )
            audit_ids[facet_name].append(evidence_id)

    negative_status = (
        "unqualified"
        if not negative_cases
        else (
            "passed"
            if all(case["status"] == "passed" for case in negative_cases)
            else "failed"
        )
    )
    negative_evidence = [case["evidence_id"] for case in negative_cases]
    scope = tuple(reference.request["requested_scope"])
    document: dict[str, Any] = {
        "schema_version": 1,
        "qualification_id": qualification_id,
        "instance": {
            "id": reference.record["instance_id"],
            "definition_sha256": reference.record["definition_sha256"],
        },
        "key": {
            "eda_scope": list(scope),
            "evaluation_plan": {
                "id": reference.request["evaluation_plan_id"],
                "source_sha256": reference.request["evaluation_plan_sha256"],
                "resolved_sha256": reference.request["resolved_plan_sha256"],
            },
            "configurations": list(reference.configurations),
            "environments": list(reference.environments),
            **({'dispatch': reference.dispatch} if reference.dispatch is not None else {}),
            "suite": {
                "id": suite_id,
                "version": suite_version,
                **_repo_reference(suite_path, "Qualification suite"),
            },
        },
        "facets": {
            "executable": _facet(
                "passed" if reference_passed else "failed",
                (
                    "Reference candidate completed the requested default EDA Scope."
                    if reference_passed
                    else "Reference candidate did not complete the requested Scope with score >= 1."
                ),
                ["reference"],
            ),
            "reference_candidate": _facet(
                "passed" if reference_passed else "failed",
                (
                    "Reference candidate produced terminal passing Scope Feedback."
                    if reference_passed
                    else "Reference candidate produced non-passing Scope Feedback."
                ),
                ["reference"],
            ),
            "negative_paths": {
                **_facet(
                    negative_status,
                    (
                        f"{len(negative_cases)} negative path(s) matched their expected outcome."
                        if negative_status == "passed"
                        else (
                            "No negative path was run by this Qualification suite."
                            if negative_status == "unqualified"
                            else "At least one negative path did not match its expected outcome."
                        )
                    ),
                    negative_evidence,
                ),
                "cases": negative_cases,
            },
            "oracle_isolation": _facet(
                oracle_isolation,
                oracle_isolation_summary,
                audit_ids["oracle_isolation"],
            ),
            "agent_visibility": _facet(
                agent_visibility,
                agent_visibility_summary,
                audit_ids["agent_visibility"],
            ),
        },
        "evidence": evidence,
        "qualified_at": reference.terminal["timestamp"],
    }
    PROTOCOL.validate_document("qualification-result", document)
    return document


def canonical_bytes(document: dict[str, Any]) -> bytes:
    return yaml.safe_dump(
        document,
        sort_keys=False,
        allow_unicode=True,
        default_flow_style=False,
        width=100000,
    ).encode("utf-8")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("qualification_id")
    parser.add_argument("reference_record_dir", type=Path)
    parser.add_argument("--reference-eda-run-id")
    parser.add_argument("--suite-id", required=True)
    parser.add_argument("--suite-version", required=True)
    parser.add_argument("--suite-path", required=True, type=Path)
    parser.add_argument(
        "--negative",
        action="append",
        nargs="+",
        default=[],
        metavar="VALUE",
        help="repeat with three values, or four when a Record has multiple EDA Runs",
    )
    parser.add_argument(
        "--oracle-isolation", choices=FACET_STATUS, default="unqualified"
    )
    parser.add_argument(
        "--oracle-isolation-summary",
        default="Oracle isolation has not been qualified for this result.",
    )
    parser.add_argument("--oracle-isolation-report", type=Path)
    parser.add_argument(
        "--agent-visibility", choices=FACET_STATUS, default="unqualified"
    )
    parser.add_argument(
        "--agent-visibility-summary",
        default="Agent-visible inputs have not been qualified for this result.",
    )
    parser.add_argument("--agent-visibility-report", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--quiet", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    try:
        if any(len(value) not in {3, 4} for value in arguments.negative):
            raise QualificationPublishError(
                "--negative requires CASE_ID EXPECTED_FAILURE_KIND RECORD_DIR "
                "and optional EDA_RUN_ID"
            )
        reference_record_dir = arguments.reference_record_dir
        if not reference_record_dir.is_absolute():
            reference_record_dir = project_paths.resolve_user_path(
                reference_record_dir, repo_root=REPO_ROOT
            )
        suite_path = arguments.suite_path
        if not suite_path.is_absolute():
            suite_path = project_paths.resolve_user_path(
                suite_path, repo_root=REPO_ROOT
            )
        oracle_report = arguments.oracle_isolation_report
        if oracle_report is not None and not oracle_report.is_absolute():
            oracle_report = project_paths.resolve_user_path(
                oracle_report, repo_root=REPO_ROOT
            )
        visibility_report = arguments.agent_visibility_report
        if visibility_report is not None and not visibility_report.is_absolute():
            visibility_report = project_paths.resolve_user_path(
                visibility_report, repo_root=REPO_ROOT
            )
        document = publish(
            qualification_id=arguments.qualification_id,
            reference_record_dir=reference_record_dir,
            reference_eda_run_id=arguments.reference_eda_run_id,
            suite_id=arguments.suite_id,
            suite_version=arguments.suite_version,
            suite_path=suite_path,
            negatives=arguments.negative,
            oracle_isolation=arguments.oracle_isolation,
            oracle_isolation_summary=arguments.oracle_isolation_summary,
            oracle_isolation_report=oracle_report,
            agent_visibility=arguments.agent_visibility,
            agent_visibility_summary=arguments.agent_visibility_summary,
            agent_visibility_report=visibility_report,
        )
        output = arguments.output
        if output is None:
            output = DEFAULT_RESULTS_DIR / f"{arguments.qualification_id}.yaml"
        elif not output.is_absolute():
            output = project_paths.resolve_user_path(output, repo_root=REPO_ROOT)
        _atomic_write(output, canonical_bytes(document))
    except (
        QualificationPublishError,
        PROTOCOL.ProtocolValidationError,
        OSError,
    ) as exc:
        print(f"Qualification publication error: {exc}", file=sys.stderr)
        return 2
    if not arguments.quiet:
        print(f"published Qualification result: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
