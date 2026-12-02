#!/usr/bin/env python3
"""Create protocol test documents in a temporary directory.

These files are test inputs, not public protocol examples.  Keeping them
generated prevents a second, apparently supported Instance definition from
living under ``protocol/``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml


INSTANCE_ID = "opentitan--subdesigns--ascon--tasks--rtl--instances--iclad26"
WORK_ID = "work-ascon-test"
RECORD_ID = "rec-reference"
EDA_RUN_ID = "er-0001-b721"
DEFINITION_SHA = "a" * 64
CANDIDATE_SHA = "b" * 64
SIMULATION_CONFIGURATION_SHA = "c" * 64
SYNTHESIS_CONFIGURATION_SHA = "d" * 64
PLAN_SHA = "e" * 64
OTHER_SHA = "f" * 64


def _ref(identifier: str, path: str, sha256: str = OTHER_SHA) -> dict[str, str]:
    return {"id": identifier, "path": path, "sha256": sha256}


def _identity(identifier: str, sha256: str = OTHER_SHA) -> dict[str, str]:
    return {"id": identifier, "sha256": sha256}


def _write_yaml(root: Path, name: str, document: dict[str, Any]) -> None:
    (root / name).write_text(
        yaml.safe_dump(document, sort_keys=False, allow_unicode=True),
        encoding="utf-8",
    )


def _configuration(operation: str) -> dict[str, Any]:
    simulation = operation == "rtl-simulation"
    result: dict[str, Any] = {
        "schema_version": 1,
        "configuration_id": "verilator-functional" if simulation else "yosys-asap7",
        "operation": operation,
        "provider": {
            "kind": "container",
            "provider_id": "local-container",
            "tool_environment": _identity("iclad-dev-fixed-3028161", "1" * 64),
            "prepared_environment": (
                None
                if simulation
                else _identity("opentitan-ascon-asap7-prepared", "2" * 64)
            ),
        },
        "runner": _ref(
            "ascon-verilator-runner" if simulation else "ascon-yosys-asap7-runner",
            (
                "designs/opentitan/subdesigns/ascon/tasks/rtl/runners/verilator.sh"
                if simulation
                else "designs/opentitan/subdesigns/ascon/tasks/rtl/runners/yosys-asap7.sh"
            ),
            "3" * 64,
        ),
        "evaluator": _ref(
            "ascon-rtl-evaluator",
            "designs/opentitan/subdesigns/ascon/tasks/rtl/evaluate.sh",
            "4" * 64,
        ),
        "parameters": (
            {"top": "ascon", "testbench": "golden"}
            if simulation
            else {
                "top": "ascon",
                "pdk": "asap7",
                "voltage_threshold": "RVT",
                "pvt_corner": "TT",
                "abc_area": 0,
            }
        ),
        "environment": {},
        "secret_refs": [],
        "retention": (
            {
                "keep-run-log": True,
                "keep-compile-log": True,
                "keep-simulation-log": True,
                "keep-simulation-build": False,
            }
            if simulation
            else {
                "keep-run-log": True,
                "keep-synthesis-log": True,
                "keep-synthesis-netlist": False,
                "keep-synthesis-report": True,
                "keep-temp-dir": False,
            }
        ),
        "produces_artifacts": (
            ["simulation-log"]
            if simulation
            else ["synthesis-netlist", "area-report", "timing-report"]
        ),
        "requires_artifacts": [],
    }
    if not simulation:
        result["evidence_collector"] = _ref(
            "ascon-evidence-collector",
            "designs/opentitan/subdesigns/ascon/lib/collect_operation_evidence.py",
            "5" * 64,
        )
        result["observation_targets"] = [
            {
                "observation_id": "total-area",
                "target": 2000,
                "target_relation": "at-most",
                "unit": "liberty-area-unit",
            }
        ]
    return result


def _resolved_configuration(operation: str) -> dict[str, Any]:
    source = _configuration(operation)
    source_sha = (
        SIMULATION_CONFIGURATION_SHA
        if operation == "rtl-simulation"
        else SYNTHESIS_CONFIGURATION_SHA
    )
    result = {
        "schema_version": 1,
        "configuration_id": source["configuration_id"],
        "source_configuration": _ref(
            source["configuration_id"],
            f"protocol/test-data/configuration-{operation}.yaml",
            source_sha,
        ),
        "configuration_origin": "instance-default",
        "operation": operation,
        "resolved_at": "2026-08-29T20:01:01Z",
        "provider": {
            **source["provider"],
            "provider_identity_sha256": "6" * 64,
        },
        "design_snapshot": _identity("opentitan-iclad26", "7" * 64),
        "runner": source["runner"],
        "evaluator": source["evaluator"],
        "parameters": source["parameters"],
        "environment": source["environment"],
        "secret_refs": source["secret_refs"],
        "retention": source["retention"],
        "produces_artifacts": source["produces_artifacts"],
        "requires_artifacts": source["requires_artifacts"],
    }
    for optional in (
        "evidence_collector",
        "evaluation_policy",
        "operating_point",
        "observation_targets",
    ):
        if optional in source:
            result[optional] = source[optional]
    return result


def _plan_nodes(*, resolved: bool = False) -> list[dict[str, Any]]:
    nodes = [
        {
            "node_id": "rtl-simulation",
            "operation": "rtl-simulation",
            "configuration": _ref(
                "verilator-functional",
                "protocol/test-data/configuration-rtl-simulation.yaml",
                SIMULATION_CONFIGURATION_SHA,
            ),
            "depends_on": [],
            "produces": ["simulation-log"],
            "consumes": [],
        },
        {
            "node_id": "synthesis",
            "operation": "synthesis",
            "configuration": _ref(
                "yosys-asap7",
                "protocol/test-data/configuration-synthesis.yaml",
                SYNTHESIS_CONFIGURATION_SHA,
            ),
            "depends_on": [],
            "produces": ["synthesis-netlist", "area-report", "timing-report"],
            "consumes": [],
        },
    ]
    if resolved:
        for node in nodes:
            node["configuration_origin"] = "instance-default"
    return nodes


def _execution(operation: str) -> dict[str, Any]:
    simulation = operation == "rtl-simulation"
    execution_id = (
        "rtl-simulation-0001-a3f1" if simulation else "synthesis-0001-c4d2"
    )
    configuration_id = "verilator-functional" if simulation else "yosys-asap7"
    configuration_sha = (
        SIMULATION_CONFIGURATION_SHA if simulation else SYNTHESIS_CONFIGURATION_SHA
    )
    return {
        "schema_version": 1,
        "work_id": WORK_ID,
        "record_id": RECORD_ID,
        "execution_id": execution_id,
        "eda_run_id": EDA_RUN_ID,
        "operation": operation,
        "configuration_id": configuration_id,
        "configuration_sha256": configuration_sha,
        "resolved_configuration_path": f"resolved-configuration-{operation}.yaml",
        "status": "completed",
        "failure_kind": None,
        "created_at": "2026-08-29T20:01:02Z",
        "started_at": "2026-08-29T20:01:03Z",
        "finished_at": "2026-08-29T20:02:00Z",
        "produces_artifacts": [],
        "consumes_artifacts": [],
        "feedback": {
            "path": f"executions/{operation}/{execution_id}/feedback.yaml",
            "sha256": "8" * 64,
        },
        "artifact_manifest": {
            "path": f"executions/{operation}/{execution_id}/evidence/artifacts.yaml",
            "sha256": "9" * 64,
        },
    }


def _operation_feedback(operation: str) -> dict[str, Any]:
    execution = _execution(operation)
    return {
        "schema_version": 1,
        "feedback_kind": "operation",
        "instance_id": INSTANCE_ID,
        "definition_sha256": DEFINITION_SHA,
        "work_id": WORK_ID,
        "record_id": RECORD_ID,
        "eda_run_id": EDA_RUN_ID,
        "execution_id": execution["execution_id"],
        "operation": operation,
        "execution_status": "completed",
        "score": 1,
        "text": f"{operation} completed.",
        "failure_kind": None,
        "evidence": [],
        "created_at": "2026-08-29T20:02:01Z",
    }


def _diagnostics() -> list[dict[str, Any]]:
    return [
        {
            "schema_version": 1,
            "diagnostic_id": "setup-constraint-failed",
            "stage_id": "sta-ascon",
            "kind": "timing-constraint",
            "severity": "error",
            "disposition": "failed",
            "message": "Setup timing constraint failed: WNS=-438.77 ps and TNS=-637533.81 ps at RVT/TT.",
            "rule_id": "setup",
            "locations": [
                {
                    "kind": "source",
                    "path": "hw/ip/ascon/yosys_syn/constraint.sdc",
                }
            ],
            "dimensions": {},
            "expected": ">= 0 ps",
            "actual": "-438.77 ps",
            "source_refs": [
                {"kind": "artifact", "id": "timing-report", "locator": None}
            ],
            "extensions": {},
        },
        {
            "schema_version": 1,
            "diagnostic_id": "power-not-comparable",
            "stage_id": "sta-ascon",
            "kind": "power-context",
            "severity": "warning",
            "disposition": "unresolved",
            "message": "Power is not comparable because no candidate-specific switching activity was supplied.",
            "rule_id": None,
            "locations": [],
            "dimensions": {"activity": "none"},
            "expected": "candidate-specific switching activity",
            "actual": None,
            "source_refs": [
                {"kind": "artifact", "id": "power-report", "locator": None}
            ],
            "extensions": {
                "report_available": True,
                "task_verdict_enforced": False,
            },
        },
    ]


def _artifact(
    artifact_id: str,
    artifact_class: str,
    stage_id: str,
    path: str,
    retention_key: str | None,
    *,
    deleted: bool = False,
) -> dict[str, Any]:
    return {
        "artifact_id": artifact_id,
        "artifact_type": artifact_id,
        "artifact_class": artifact_class,
        "producer_execution_id": "synthesis-0001-c4d2",
        "producer_stage_id": stage_id,
        "path": path,
        "media_type": "text/plain",
        "format": "text",
        "production_state": "produced",
        "sha256": OTHER_SHA,
        "size_bytes": 128,
        "retention_key": retention_key,
        "retention_state": "deleted" if deleted else "retained",
        "deletion": (
            {
                "reason": "retention-policy",
                "deleted_at": "2026-08-29T20:02:00Z",
            }
            if deleted
            else None
        ),
        "sensitivity": "public",
        "consumed_by": [],
    }


def _write_evidence(root: Path) -> None:
    evidence = root / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    _write_yaml(
        evidence,
        "identity.yaml",
        {
            "schema_version": 1,
            "execution_id": "synthesis-0001-c4d2",
            "operation": "synthesis",
            "configuration": _identity("yosys-asap7", SYNTHESIS_CONFIGURATION_SHA),
            "configuration_origin": "instance-default",
            "candidate_state_sha256": CANDIDATE_SHA,
            "design_snapshot": _identity("opentitan-iclad26", "7" * 64),
            "tool_environment": _identity("iclad-dev-fixed-3028161", "1" * 64),
            "prepared_environment": _identity(
                "opentitan-ascon-asap7-prepared", "2" * 64
            ),
            "runner": _identity("ascon-yosys-asap7-runner", "3" * 64),
            "evidence_collector": _identity(
                "ascon-evidence-collector", "5" * 64
            ),
            "default_subject": "design:ascon",
            "fixed_dimensions": {
                "flow": "yosys-opensta",
                "library": "ASAP7-NLDM",
                "library-revision": "asap7sc7p5t",
                "corner": "TT",
                "constraint-sha256": OTHER_SHA,
            },
        },
    )
    (evidence / "stages.tsv").write_text(
        "schema_version\tstage_id\tparent_stage_id\tphase\ttarget\tcase_id\trunner_id\ttool_id\tstarted_at\tfinished_at\tprocess_status\texit_code\tcommand_artifact_id\tlog_artifact_id\n"
        "1\tsynthesize-ascon\t-\tsynthesize\tascon\t-\tascon-yosys-asap7-runner\tyosys\t2026-08-29T20:01:03Z\t2026-08-29T20:01:30Z\texited\t0\tsynthesis-command\tsynthesis-log\n"
        "1\tsta-ascon\t-\tsta\tascon\t-\tascon-yosys-asap7-runner\topensta\t2026-08-29T20:01:31Z\t2026-08-29T20:02:00Z\texited\t0\tsta-command\tsta-log\n",
        encoding="utf-8",
    )
    observations = [
        ["1", "total-area", "synthesize-ascon", "synthesis.area.total", "available", "number", "1781.632", "-", "2000", "at-most", "liberty-area-unit", "1781.632", "liberty-area-unit", "estimated", "comparable", "design:ascon", "{}", '[{"id":"area-report","kind":"artifact","locator":null}]'],
        ["1", "yosys-cell-count", "synthesize-ascon", "synthesis.cell.count", "available", "integer", "12024", "-", "-", "-", "cells", "12024", "cells", "reported", "comparable", "design:ascon", "{}", '[{"id":"area-report","kind":"artifact","locator":null}]'],
        ["1", "clock-period", "sta-ascon", "timing.clock.period", "available", "number", "100.00", "-", "-", "-", "ps", "100.00", "ps", "reported", "comparable", "design:ascon", '{"clock":"clk_i"}', '[{"id":"timing-report","kind":"artifact","locator":null}]'],
        ["1", "clock-frequency", "sta-ascon", "timing.clock.frequency", "available", "number", "10000.00", "-", "-", "-", "MHz", "-", "-", "derived", "comparable", "design:ascon", '{"clock":"clk_i"}', '[{"id":"clock-period","kind":"observation","locator":null}]'],
        ["1", "setup-wns", "sta-ascon", "timing.setup.wns", "available", "number", "-438.77", "-", "-", "-", "ps", "-438.77", "ps", "reported", "comparable", "design:ascon", '{"check":"setup"}', '[{"id":"timing-report","kind":"artifact","locator":null}]'],
        ["1", "hold-wns", "sta-ascon", "timing.hold.wns", "available", "number", "0.00", "-", "-", "-", "ps", "0.00", "ps", "reported", "comparable", "design:ascon", '{"check":"hold"}', '[{"id":"timing-report","kind":"artifact","locator":null}]'],
        ["1", "setup-tns", "sta-ascon", "timing.setup.tns", "available", "number", "-637533.81", "-", "-", "-", "ps", "-637533.81", "ps", "reported", "comparable", "design:ascon", '{"check":"setup"}', '[{"id":"timing-report","kind":"artifact","locator":null}]'],
        ["1", "hold-tns", "sta-ascon", "timing.hold.tns", "available", "number", "0.00", "-", "-", "-", "ps", "0.00", "ps", "reported", "comparable", "design:ascon", '{"check":"hold"}', '[{"id":"timing-report","kind":"artifact","locator":null}]'],
        ["1", "constraint-status", "sta-ascon", "timing.constraint.status", "available", "enum", "fail", "-", "-", "-", "-", "fail", "-", "reported", "comparable", "design:ascon", "{}", '[{"id":"timing-report","kind":"artifact","locator":null}]'],
        ["1", "total-power", "sta-ascon", "power.total", "not-measured", "-", "-", "-", "-", "-", "-", "-", "-", "-", "not-comparable", "design:ascon", '{"activity":"none"}', '[{"id":"power-report","kind":"artifact","locator":null}]'],
    ]
    header = [
        "schema_version", "observation_id", "stage_id", "metric_id",
        "availability", "value_type", "value", "max", "target",
        "target_relation", "unit", "raw_value", "raw_unit", "value_role",
        "comparability", "subject", "dimensions", "source_refs",
    ]
    (evidence / "observations.tsv").write_text(
        "\t".join(header) + "\n" + "\n".join("\t".join(row) for row in observations) + "\n",
        encoding="utf-8",
    )
    (evidence / "diagnostics.jsonl").write_text(
        "".join(
            json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n"
            for item in _diagnostics()
        ),
        encoding="utf-8",
    )
    artifacts = [
        _artifact("synthesis-command", "command", "synthesize-ascon", "commands/synthesis.sh", None),
        _artifact("synthesis-log", "raw-log", "synthesize-ascon", "logs/synthesis.log", "keep-synthesis-log"),
        _artifact("sta-command", "command", "sta-ascon", "commands/sta.sh", None),
        _artifact("sta-log", "raw-log", "sta-ascon", "logs/sta.log", "keep-synthesis-log"),
        _artifact("area-report", "compact-report", "synthesize-ascon", "reports/area.rpt", "keep-compact-report"),
        _artifact("timing-report", "detailed-report", "sta-ascon", "reports/timing.rpt", "keep-detailed-report"),
        _artifact("power-report", "compact-report", "sta-ascon", "reports/power.rpt", "keep-compact-report"),
        _artifact("synthesis-netlist", "netlist", "synthesize-ascon", "artifacts/ascon.v", "keep-netlist", deleted=True),
    ]
    _write_yaml(
        evidence,
        "artifacts.yaml",
        {
            "schema_version": 1,
            "manifest_kind": "final",
            "execution_id": "synthesis-0001-c4d2",
            "finalized_at": "2026-08-29T20:02:00Z",
            "artifacts": artifacts,
        },
    )


def _write_eda_runs(root: Path) -> None:
    header = [
        "schema_version", "event_seq", "eda_run_id", "event", "timestamp",
        "status", "requested_scope", "evaluation_plan_id",
        "evaluation_plan_sha256", "resolved_plan_path", "resolved_plan_sha256",
        "expected_operations", "execution_id", "operation", "failure_kind",
        "retention_policy_path", "retention_policy_sha256",
        "scope_feedback_path", "scope_feedback_sha256",
    ]
    common = [
        EDA_RUN_ID, "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-",
    ]
    rows = [
        ["1", "1", EDA_RUN_ID, "requested", "2026-08-29T20:01:00Z", "queued", "rtl-simulation,synthesis", "ascon-default", PLAN_SHA, "resolved-evaluation-plan.yaml", OTHER_SHA, "rtl-simulation,synthesis", "-", "-", "-", "retention-policy.yaml", OTHER_SHA, "-", "-"],
        ["1", "2", EDA_RUN_ID, "started", "2026-08-29T20:01:01Z", "running", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-"],
        ["1", "3", EDA_RUN_ID, "execution-created", "2026-08-29T20:01:02Z", "running", "-", "-", "-", "-", "-", "-", "rtl-simulation-0001-a3f1", "rtl-simulation", "-", "-", "-", "-", "-"],
        ["1", "4", EDA_RUN_ID, "execution-created", "2026-08-29T20:01:04Z", "running", "-", "-", "-", "-", "-", "-", "synthesis-0001-c4d2", "synthesis", "-", "-", "-", "-", "-"],
        ["1", "5", EDA_RUN_ID, "execution-terminal", "2026-08-29T20:01:30Z", "running", "-", "-", "-", "-", "-", "-", "rtl-simulation-0001-a3f1", "rtl-simulation", "-", "-", "-", "-", "-"],
        ["1", "6", EDA_RUN_ID, "execution-terminal", "2026-08-29T20:02:00Z", "running", "-", "-", "-", "-", "-", "-", "synthesis-0001-c4d2", "synthesis", "-", "-", "-", "-", "-"],
        ["1", "7", EDA_RUN_ID, "completed", "2026-08-29T20:02:02Z", "completed", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "scope-feedback.yaml", OTHER_SHA],
    ]
    del common
    (root / "runs.tsv").write_text(
        "\t".join(header) + "\n" + "\n".join("\t".join(row) for row in rows) + "\n",
        encoding="utf-8",
    )


def create_protocol_test_bundle(root: Path) -> Path:
    """Populate and return ``root`` with one internally coherent test bundle."""

    root.mkdir(parents=True, exist_ok=True)
    simulation_ref = _ref(
        "verilator-functional",
        "protocol/test-data/configuration-rtl-simulation.yaml",
        SIMULATION_CONFIGURATION_SHA,
    )
    synthesis_ref = _ref(
        "yosys-asap7",
        "protocol/test-data/configuration-synthesis.yaml",
        SYNTHESIS_CONFIGURATION_SHA,
    )
    _write_yaml(root, 'instance.yaml', {'schema_version': 1, 'instance_id': INSTANCE_ID, 'types': ['rtl-generation'],
        **{key: _ref(identity, 'test-data/' + filename) for key, filename, identity in (
            ('provenance','provenance.yaml','provenance'), ('agent_interface','agent-interface.yaml','agent-interface'),
            ('source_bindings','source-bindings.yaml','source-bindings'), ('evaluation_plan','evaluation-plan.yaml','ascon-default'))}})
    _write_yaml(root, 'agent-interface.yaml', {'schema_version': 1, 'interface_id': 'agent-interface',
        'files': [_ref('task-description','test-data/agent-files/task.md')], 'sources': [],
        'candidate': {'kind': 'rtl-source-tree', 'files': [{'id': 'rtl', 'path': 'rtl/ascon_pkg.sv', 'role': 'rtl', 'required': True}]}})
    _write_yaml(root, 'source-bindings.yaml', {'schema_version': 1, 'bindings_id': 'source-bindings',
        'design_snapshot': {'design_id': 'opentitan', 'snapshot_id': 'opentitan-iclad26', 'manifest_sha256': OTHER_SHA,
            'source_commit': '0123456789abcdef0123456789abcdef01234567'},
        'candidates': [{'candidate_id': 'rtl', 'destination_path': 'hw/ip/ascon/rtl/ascon_pkg.sv'}],
        'inputs': [], 'hidden_oracle': [_ref('golden-testbench','test-data/oracle/tb.sv')],
        'dependencies': [], 'dependency_manifests': [_ref('ascon-definition-dependencies','test-data/definition-dependencies.yaml')]})
    _write_yaml(root, 'evaluation.yaml', {'schema_version': 1, 'policy_id': 'task-evaluation',
        'score_range': {'minimum': 0, 'maximum': 1}, 'scope_aggregator': _ref('aggregator','test-data/aggregate.py'), 'parameters': {}})
    _write_yaml(root, 'provenance.yaml', {'schema_version': 1, 'source': {'project': 'test fixture'}})
    _write_yaml(
        root,
        "definition-dependencies.yaml",
        {
            "schema_version": 1,
            "manifest_id": "ascon-definition-dependencies",
            "dependencies": [
                _ref("runner", "designs/opentitan/lib/run.sh", "1" * 64)
            ],
        },
    )
    _write_yaml(root, "configuration-rtl-simulation.yaml", _configuration("rtl-simulation"))
    _write_yaml(root, "configuration-synthesis.yaml", _configuration("synthesis"))
    _write_yaml(
        root,
        "evaluation-plan.yaml",
        {
            "schema_version": 1,
            "plan_id": "ascon-default",
            "default_scope": ["rtl-simulation", "synthesis"],
            "supported_scopes": [
                ["rtl-simulation"],
                ["synthesis"],
                ["rtl-simulation", "synthesis"],
            ],
            "nodes": [{"node_id": n['node_id'], 'operation': n['operation'], 'configuration': n['configuration']['id']} for n in _plan_nodes()],
            "configurations": [simulation_ref, synthesis_ref],
            "evaluation": _ref('task-evaluation', 'test-data/evaluation.yaml'),
        },
    )
    _write_yaml(
        root,
        "resolved-evaluation-plan.yaml",
        {
            "schema_version": 1,
            "eda_run_id": EDA_RUN_ID,
            "source_plan": _ref(
                "ascon-default", "protocol/test-data/evaluation-plan.yaml", PLAN_SHA
            ),
            "eda_scope": ["rtl-simulation", "synthesis"],
            "configuration_overrides": {},
            "nodes": _plan_nodes(resolved=True),
            "scope_aggregator": _ref(
                "default-scope-aggregator",
                "scripts/aggregate_scope_feedback.py",
            ),
            "resolved_at": "2026-08-29T20:01:00Z",
        },
    )
    _write_yaml(
        root,
        "workspace.yaml",
        {
            "schema_version": 1,
            "workspace_format_version": 6,
            "work_id": WORK_ID,
            "instance_id": INSTANCE_ID,
            "definition_sha256": DEFINITION_SHA,
            "created_at": "2026-08-29T20:00:00Z",
            "instance": {
                "directory": "designs/opentitan/subdesigns/ascon/tasks/rtl/instances/iclad26",
                "complete": True,
                "candidate_map_path": ".state/candidate-map.tsv",
                "candidate_map_sha256": "1" * 64,
                "assets_manifest_path": "designs/opentitan/ASSETS_MANIFEST.tsv",
                "assets_manifest_sha256": "2" * 64,
            },
            "registry": {
                "path": "registry/instances.tsv",
                "sha256": "3" * 64,
            },
            "initial_trajectory_id": "trj-test",
            "retention_defaults": {"keep-run-log": True},
        },
    )
    record = {
        "schema_version": 1,
        "record_format_version": 4,
        "work_id": WORK_ID,
        "record_id": RECORD_ID,
        "instance_id": INSTANCE_ID,
        "definition_sha256": DEFINITION_SHA,
        "state": "sealed",
        "created_at": "2026-08-29T20:00:01Z",
        "sealed_at": "2026-08-29T20:00:03Z",
        "parent_record_id": None,
        "trajectory_id": "trj-test",
        "generation_group_id": None,
        "generation_index": None,
        "step_index": 0,
        "candidate_files_path": "candidate/candidate-files.tsv",
        "candidate_tree_path": "candidate/candidate-tree.tsv",
        "candidate_diff_table_path": "candidate/candidate-diff.tsv",
        "candidate_diff_path": "candidate/candidate.diff",
        "candidate_state_sha256": CANDIDATE_SHA,
        "candidate_diff_status": "not-applicable",
        "candidate_diff_change_count": None,
    }
    _write_yaml(root, "record.yaml", record)
    _write_yaml(
        root,
        "candidate-validation.yaml",
        {
            "schema_version": 1,
            "instance_id": INSTANCE_ID,
            "definition_sha256": DEFINITION_SHA,
            "work_id": WORK_ID,
            "record_id": RECORD_ID,
            "eda_run_id": EDA_RUN_ID,
            "candidate_state_sha256": CANDIDATE_SHA,
            "status": "passed",
            "failure_kind": None,
            "text": "Candidate contract validation passed.",
            "validator": _ref("validator", "test-data/validate.sh", "1" * 64),
            "validator_exit_code": 0,
            "validation_log": {"path": "candidate-validation.log", "sha256": "2" * 64},
            "approved_candidate_paths": ["rtl/ascon_pkg.sv"],
            "checks": [
                {
                    "check": "required-files",
                    "status": "passed",
                    "text": "All required files are present.",
                }
            ],
            "created_at": "2026-08-29T20:01:01Z",
        },
    )
    _write_yaml(root, "resolved-configuration-rtl-simulation.yaml", _resolved_configuration("rtl-simulation"))
    _write_yaml(root, "resolved-configuration-synthesis.yaml", _resolved_configuration("synthesis"))
    _write_yaml(
        root,
        "retention-policy.yaml",
        {
            "schema_version": 1,
            "work_id": WORK_ID,
            "record_id": RECORD_ID,
            "eda_run_id": EDA_RUN_ID,
            "policy": {"keep-run-log": True, "keep-netlist": False},
            "created_at": "2026-08-29T20:01:00Z",
        },
    )
    simulation_execution = _execution("rtl-simulation")
    synthesis_execution = _execution("synthesis")
    _write_yaml(root, "execution-rtl-simulation.yaml", simulation_execution)
    _write_yaml(root, "execution-synthesis.yaml", synthesis_execution)
    simulation_feedback = _operation_feedback("rtl-simulation")
    synthesis_feedback = _operation_feedback("synthesis")
    _write_yaml(root, "operation-feedback-rtl-simulation.yaml", simulation_feedback)
    _write_yaml(root, "operation-feedback-synthesis.yaml", synthesis_feedback)
    scope_feedback = {
        "schema_version": 1,
        "feedback_kind": "scope",
        "instance_id": INSTANCE_ID,
        "definition_sha256": DEFINITION_SHA,
        "work_id": WORK_ID,
        "record_id": RECORD_ID,
        "eda_run_id": EDA_RUN_ID,
        "eda_run_status": "completed",
        "eda_scope": ["rtl-simulation", "synthesis"],
        "score": 1,
        "text": "Both requested Operations completed.",
        "failure_kind": None,
        "operation_feedback": [
            {
                "operation": "rtl-simulation",
                "execution_id": simulation_execution["execution_id"],
                "score": 1,
                "path": "executions/rtl-simulation/feedback.yaml",
                "sha256": "1" * 64,
            },
            {
                "operation": "synthesis",
                "execution_id": synthesis_execution["execution_id"],
                "score": 1,
                "path": "executions/synthesis/feedback.yaml",
                "sha256": "2" * 64,
            },
        ],
        "created_at": "2026-08-29T20:02:02Z",
    }
    _write_yaml(root, "scope-feedback.yaml", scope_feedback)
    qualification_evidence = [
        {
            "evidence_id": "reference-run",
            "kind": "eda-run",
            "work_id": WORK_ID,
            "record_id": RECORD_ID,
            "eda_run_id": EDA_RUN_ID,
            "candidate_state_sha256": CANDIDATE_SHA,
            "scope_feedback_sha256": "1" * 64,
            "score": 1,
            "failure_kind": None,
        },
        {
            "evidence_id": "negative-run",
            "kind": "eda-run",
            "work_id": WORK_ID,
            "record_id": "rec-negative",
            "eda_run_id": "er-negative",
            "candidate_state_sha256": "3" * 64,
            "scope_feedback_sha256": "4" * 64,
            "score": 0,
            "failure_kind": "candidate_failure",
        },
        {
            "evidence_id": "agent-view-report",
            "kind": "audit-report",
            "path": "qualification/agent-view.yaml",
            "sha256": "5" * 64,
        },
    ]
    facet = lambda ids, summary: {"status": "passed", "evidence_ids": ids, "summary": summary}
    _write_yaml(
        root,
        "qualification-result.yaml",
        {
            "schema_version": 1,
            "qualification_id": "ascon-test-qualification",
            "instance": {"id": INSTANCE_ID, "definition_sha256": DEFINITION_SHA},
            "key": {
                "eda_scope": ["rtl-simulation", "synthesis"],
                "evaluation_plan": {
                    "id": "ascon-default",
                    "source_sha256": PLAN_SHA,
                    "resolved_sha256": OTHER_SHA,
                },
                "configurations": [
                    {"operation": "rtl-simulation", "id": "verilator-functional", "sha256": SIMULATION_CONFIGURATION_SHA},
                    {"operation": "synthesis", "id": "yosys-asap7", "sha256": SYNTHESIS_CONFIGURATION_SHA},
                ],
                "environments": [
                    {"operation": "rtl-simulation", "provider_identity_sha256": "6" * 64, "tool_environment": _identity("iclad-dev-fixed-3028161", "1" * 64), "prepared_environment": None},
                    {"operation": "synthesis", "provider_identity_sha256": "7" * 64, "tool_environment": _identity("iclad-dev-fixed-3028161", "1" * 64), "prepared_environment": _identity("opentitan-ascon-asap7-prepared", "2" * 64)},
                ],
                "suite": {"id": "protocol-test", "version": "one", "path": "scripts/tests/test_protocol_schemas.py", "sha256": OTHER_SHA},
            },
            "facets": {
                "executable": facet(["reference-run"], "The scope is executable."),
                "reference_candidate": facet(["reference-run"], "Reference passes."),
                "negative_paths": {
                    "status": "passed",
                    "evidence_ids": ["negative-run"],
                    "summary": "A candidate failure is classified.",
                    "cases": [
                        {"case_id": "syntax-error", "status": "passed", "expected_failure_kind": "candidate_failure", "evidence_id": "negative-run", "summary": "Syntax error is rejected."}
                    ],
                },
                "oracle_isolation": facet(["agent-view-report"], "Oracle is isolated."),
                "agent_visibility": facet(["agent-view-report"], "Agent view is reviewed."),
            },
            "evidence": qualification_evidence,
            "qualified_at": "2026-08-29T20:03:00Z",
        },
    )
    dataset_identity = {"id": "ascon-test-dataset", "sha256": OTHER_SHA}
    _write_yaml(
        root,
        "dataset-batch.yaml",
        {
            "schema_version": 1,
            "batch_id": "batch-0000",
            "dataset": dataset_identity,
            "dataset_usage": "training",
            "split": "train",
            "batch_index": 0,
            "sampling_seed": 42,
            "requested_batch_size": 1,
            "replacement": False,
            "eda_scope": ["rtl-simulation", "synthesis"],
            "items": [{"item_index": 0, "instance_id": INSTANCE_ID, "definition_sha256": DEFINITION_SHA}],
        },
    )
    executions = [
        {"operation": "rtl-simulation", "execution_id": simulation_execution["execution_id"], "status": "completed", "score": 1, "failure_kind": None},
        {"operation": "synthesis", "execution_id": synthesis_execution["execution_id"], "status": "completed", "score": 1, "failure_kind": None},
    ]
    _write_yaml(
        root,
        "batch-feedback.yaml",
        {
            "schema_version": 1,
            "batch_id": "batch-0000",
            "dataset": dataset_identity,
            "dataset_usage": "training",
            "split": "train",
            "batch_index": 0,
            "eda_scope": ["rtl-simulation", "synthesis"],
            "status": "completed",
            "items": [
                {
                    "item_index": 0,
                    "instance_id": INSTANCE_ID,
                    "definition_sha256": DEFINITION_SHA,
                    "work_id": WORK_ID,
                    "score": 1,
                    "text": "Both Operations completed.",
                    "rounds": [
                        {
                            "round_index": 0,
                            "record_id": RECORD_ID,
                            "parent_record_id": None,
                            "candidate_state_sha256": CANDIDATE_SHA,
                            "model_adapter_id": "test-model",
                            "model_exit_code": 0,
                            "model_timed_out": False,
                            "eda_run_id": EDA_RUN_ID,
                            "executions": executions,
                            "score": 1,
                            "text": "Both Operations completed.",
                            "failure_kind": None,
                        }
                    ],
                }
            ],
            "created_at": "2026-08-29T20:03:00Z",
        },
    )
    _write_evidence(root)
    _write_eda_runs(root)
    return root
