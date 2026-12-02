#!/usr/bin/env python3
"""Audit one Instance's declared Agent source view for direct answer disclosure."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import csv
import hashlib
import json
import subprocess
import sys
import tempfile
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

SCRIPTS_DIR = Path(__file__).resolve().parent
from veriloggym._runtime import project_paths
from veriloggym._runtime.file_io import atomic_write_bytes as _atomic_write, iter_tree_paths
from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym._runtime import design_snapshots
from veriloggym._runtime import instance_definition, configuration_resolver
from veriloggym._runtime.trusted_host_environment import minimal_environment
from veriloggym._runtime.definition_files import candidate_scope

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = project_paths.data_root(REPO_ROOT)
DEFAULT_OUTPUT_DIR = DATA_ROOT / "registry" / "qualifications" / "audits"
SOURCE_MAP_HEADER = (
    "guest_path",
    "scope",
    "relative_path",
    "access",
    "purpose",
)


class AgentViewAuditError(ValueError):
    """A stable Agent-view audit input failure."""


RUNTIME_PROBE_PROGRAM = r"""
import json
import sys
from pathlib import Path

specifications = json.loads(sys.argv[1])
results = []
for specification in specifications:
    path = Path(specification["path"])
    expectation = specification["expectation"]
    passed = False
    actual = "absent"
    try:
        if expectation == "inaccessible":
            if path.exists():
                actual = "visible"
            else:
                passed = True
        elif expectation == "readable":
            if path.is_dir():
                next(path.iterdir(), None)
            else:
                with path.open("rb") as stream:
                    stream.read(1)
            passed = True
            actual = "readable"
        elif expectation == "writable":
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("runtime isolation probe\n", encoding="utf-8")
            passed = path.read_text(encoding="utf-8") == "runtime isolation probe\n"
            actual = "writable" if passed else "write-mismatch"
        else:
            actual = "unknown-expectation"
    except (OSError, RuntimeError) as exc:
        actual = f"error:{type(exc).__name__}"
    results.append(
        {
            "probe_id": specification["probe_id"],
            "target": specification["target"],
            "expectation": expectation,
            "status": "passed" if passed else "failed",
            "details": f"expected {expectation}; observed {actual}",
        }
    )
print(json.dumps(results, sort_keys=True))
raise SystemExit(0 if all(item["status"] == "passed" for item in results) else 3)
"""


def _repo_relative(path: Path) -> str:
    try:
        return project_paths.logical_path(path, repo_root=REPO_ROOT)
    except project_paths.ProjectPathError as exc:
        raise AgentViewAuditError(str(exc)) from exc


def _within(path: Path, parent: Path) -> bool:
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def _candidate_probe_file(snapshot_root: Path, candidates: list[dict[str, Any]]) -> Path | None:
    """Choose a real regular source file, never the literal '/**' spelling."""
    for candidate in candidates:
        root, tree = candidate_scope(candidate['destination_path'])
        target = snapshot_root / root
        if tree:
            if target.is_symlink():
                raise AgentViewAuditError(f'candidate source probe root is symbolic: {root}')
            if target.is_dir():
                with closing(iter_tree_paths(target)) as paths:
                    selected = min((path for path in paths if not path.is_symlink() and path.is_file()),
                                   key=lambda path: path.as_posix().encode(), default=None)
                if selected is not None:
                    return selected
        elif not tree and target.is_file() and not target.is_symlink():
            return target
    return None


def _design_source_guest_path(snapshot_root: Path, source_rows, host: Path) -> str | None:
    for row in source_rows:
        if row['scope'] == 'design':
            public = snapshot_root / row['relative_path']
            if _within(host, public):
                relative = host.relative_to(public).as_posix()
                return row['guest_path'] + ('/' + relative if relative != '.' else '')
    return None


def _run_checked(arguments: list[str | Path]) -> str:
    process = subprocess.run(
        [str(argument) for argument in arguments],
        cwd=REPO_ROOT,
        env=minimal_environment(),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if process.returncode != 0:
        raise AgentViewAuditError(
            f"runtime probe setup failed ({process.returncode}): "
            f"{' '.join(map(str, arguments))}; stderr={process.stderr.strip()}"
        )
    return process.stdout.strip()


def _runtime_probe(
    instance_id: str,
    instance_dir: Path,
    manifest: dict[str, Any],
    source_rows: list[dict[str, str]],
) -> list[dict[str, str]]:
    try:
        from veriloggym._runtime import protocol_runtime as runtime
        from veriloggym import CommandModelAdapter
        from veriloggym.agent import BubblewrapAgentExecutor
        from veriloggym.types import ModelContext
    except ImportError as exc:  # pragma: no cover - repository setup failure
        raise AgentViewAuditError(f"could not import Gym runtime for probe: {exc}") from exc

    relative = instance_dir.relative_to(DATA_ROOT)
    parts = relative.parts
    if (
        len(parts) != 8
        or parts[0] != "designs"
        or parts[2] != "subdesigns"
        or parts[4] != "tasks"
        or parts[6] != "instances"
    ):
        raise AgentViewAuditError(f"Instance directory has unexpected shape: {relative}")
    design, subdesign, task, instance = parts[1], parts[3], parts[5], parts[7]
    snapshot_root = design_snapshots.snapshot_directory(
        DATA_ROOT / "designs" / design, manifest["design_snapshot"]
    ) / "assets"
    target_host = _candidate_probe_file(snapshot_root, manifest['candidate_contract']['files'])
    hidden_asset = next(
        (
            project_paths.resolve_logical_path(reference["path"], repo_root=REPO_ROOT)
            for reference in manifest["hidden_oracle"]
            if _within(
                project_paths.resolve_logical_path(reference["path"], repo_root=REPO_ROOT),
                snapshot_root,
            ) and project_paths.resolve_logical_path(reference["path"], repo_root=REPO_ROOT) != target_host
        ),
        None,
    )
    evaluator_host = next(
        (
            project_paths.resolve_logical_path(reference["path"], repo_root=REPO_ROOT)
            for reference in manifest["hidden_oracle"]
            if reference["id"] == "operation-evaluator"
        ),
        None,
    )
    if evaluator_host is None:
        # Evaluators already belong to registered Configurations; requiring a
        # second hidden_oracle entry with a magic ID duplicates the contract.
        plan = instance_definition.load_plan(project_paths.resolve_logical_path(
            manifest["default_evaluation_plan"]["path"], repo_root=REPO_ROOT
        ), root=REPO_ROOT)
        if plan["nodes"]:
            reference = plan["nodes"][0]["configuration"]
            config = configuration_resolver.resolve(project_paths.resolve_logical_path(
                reference["path"], repo_root=REPO_ROOT
            ), repo_root=REPO_ROOT, reference=reference).document
            evaluator_host = project_paths.resolve_logical_path(config["evaluator"]["path"], repo_root=REPO_ROOT)
    if evaluator_host is None:
        raise AgentViewAuditError(
            "runtime isolation probe requires a configured evaluator"
        )

    workspaces_parent = REPO_ROOT / "workspaces"
    workspaces_parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=".agent-view-audit.", dir=workspaces_parent
    ) as temporary_directory:
        root = Path(temporary_directory)
        # Stimulus-generation Tasks intentionally expose their golden DUT and
        # may have no hidden Design oracle/reference TB. Probe a real private
        # sentinel, not a nonexistent path, without adding it to the Instance.
        private_sentinel = root / 'private-audit-sentinel.sv'
        private_sentinel.write_text('module private_audit_sentinel; endmodule\n')
        if target_host is None:
            target_host = private_sentinel
        work_id = "agent-view-probe"
        _run_checked(
            [
                REPO_ROOT / "scripts/create_work.sh",
                design,
                subdesign,
                task,
                instance,
                "--work-id",
                work_id,
                "--workspaces-root",
                root,
            ]
        )
        _run_checked(
            [
                REPO_ROOT / "scripts/create_record.sh",
                work_id,
                "--record-id",
                "probe",
                "--workspaces-root",
                root,
            ]
        )
        sibling = root / "other-workspace" / "records" / "other-record" / "secret"
        sibling.parent.mkdir(parents=True)
        sibling.write_text("must not be visible\n", encoding="utf-8")
        record = runtime.resolve_record(work_id, "probe", root)

        hidden_guest_path = (
            (_design_source_guest_path(snapshot_root, source_rows, hidden_asset)
             or "/source/" + hidden_asset.relative_to(snapshot_root).as_posix())
            if hidden_asset is not None else str(private_sentinel)
        )
        undeclared_guest_path = ('/source/' + target_host.relative_to(snapshot_root).as_posix()
                                 if target_host.is_relative_to(snapshot_root) else hidden_guest_path)
        if (_design_source_guest_path(snapshot_root, source_rows, target_host) is not None
                or any(_within(Path(undeclared_guest_path), Path(row["guest_path"])) for row in source_rows)):
            # Qualification may intentionally expose a reference module. Test
            # the undeclared oracle instead of asking for that same file to be
            # both readable and inaccessible. Visibility grading stays separate.
            undeclared_guest_path = hidden_guest_path
        specifications: list[dict[str, str]] = [
            {
                "probe_id": "agent-files-readable",
                "path": "/task/task.md",
                "target": "guest:/task/task.md",
                "expectation": "readable",
            },
            {
                "probe_id": "runfiles-writable",
                "path": "/runfiles/.runtime-isolation-probe",
                "target": "guest:/runfiles/.runtime-isolation-probe",
                "expectation": "writable",
            },
            {
                "probe_id": "hidden-oracle-inaccessible",
                "path": hidden_guest_path,
                "target": ("guest:" if hidden_asset is not None else "host:private-audit-sentinel:") + hidden_guest_path,
                "expectation": "inaccessible",
            },
            {
                "probe_id": "evaluator-inaccessible",
                "path": str(evaluator_host),
                "target": "host:" + _repo_relative(evaluator_host),
                "expectation": "inaccessible",
            },
            {
                "probe_id": "undeclared-design-source-inaccessible",
                "path": undeclared_guest_path,
                "target": "guest:" + undeclared_guest_path,
                "expectation": "inaccessible",
            },
            {
                "probe_id": "other-record-inaccessible",
                "path": str(sibling),
                "target": "host:other-workspace/records/other-record/secret",
                "expectation": "inaccessible",
            },
            {
                "probe_id": "host-reference-rtl-inaccessible",
                "path": str(target_host),
                "target": "host:" + _repo_relative(target_host),
                "expectation": "inaccessible",
            },
        ]
        if source_rows:
            specifications.insert(
                1,
                {
                    "probe_id": "declared-public-source-readable",
                    "path": source_rows[0]["guest_path"],
                    "target": "guest:" + source_rows[0]["guest_path"],
                    "expectation": "readable",
                },
            )
        context = ModelContext(
            batch_id="agent-view-audit",
            batch_index=0,
            item_index=0,
            round_index=0,
            instance_id=instance_id,
            definition_sha256=record.metadata["definition_sha256"],
            work_id=work_id,
            record_id="probe",
            parent_record_id=None,
        )
        model = CommandModelAdapter(
            "agent-view-isolation-probe",
            ("python3", "-c", RUNTIME_PROBE_PROGRAM, json.dumps(specifications)),
        )
        process = subprocess.run(
            BubblewrapAgentExecutor().command(record, context, model),
            cwd=REPO_ROOT,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        try:
            result = json.loads(process.stdout.strip().splitlines()[-1])
        except (IndexError, json.JSONDecodeError) as exc:
            raise AgentViewAuditError(
                "runtime isolation probe produced no parseable result; "
                f"exit={process.returncode}; stderr={process.stderr.strip()}"
            ) from exc
        if not isinstance(result, list):
            raise AgentViewAuditError("runtime isolation probe result is not a list")
        return result


def _instance_directory(instance_id: str) -> Path:
    registry = DATA_ROOT / "registry" / "instances.tsv"
    with registry.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, delimiter="\t")
        for row in reader:
            if row["instance_id"] == instance_id:
                return project_paths.resolve_logical_path(
                    row["directory"], repo_root=REPO_ROOT
                )
    raise AgentViewAuditError(f"unknown Instance ID: {instance_id}")


def audit(
    instance_id: str,
    *,
    agent_files_reviewed: bool = False,
    runtime_isolation_verified: bool = False,
    probe_runtime_isolation: bool = False,
) -> dict[str, Any]:
    instance_dir = _instance_directory(instance_id)
    manifest = instance_definition.load_instance(instance_dir / "instance.yaml", root=REPO_ROOT)
    rows = manifest['agent_interface_document']['sources']
    source_map_reference = {key: manifest['agent_interface'][key] for key in ('path', 'sha256')}

    parts = instance_dir.relative_to(DATA_ROOT).parts
    design_dir = DATA_ROOT.joinpath(*parts[:2])
    subdesign_dir = DATA_ROOT.joinpath(*parts[:4])
    task_dir = DATA_ROOT.joinpath(*parts[:6])
    snapshot_dir = design_snapshots.snapshot_directory(
        design_dir, manifest["design_snapshot"]
    )
    roots = {
        "design": snapshot_dir / "assets",
        "subdesign": subdesign_dir / "assets",
        "task": task_dir / "assets",
        "instance": instance_dir / "assets",
    }
    candidate_destinations = [
        ((snapshot_dir / 'assets' / candidate_scope(entry['destination_path'])[0]).resolve(),
         candidate_scope(entry['destination_path'])[1])
        for entry in manifest['candidate_contract']['files']
    ]
    hidden_paths = [
        project_paths.resolve_logical_path(
            reference["path"], repo_root=REPO_ROOT
        ).resolve()
        for reference in manifest["hidden_oracle"]
    ]
    mounts: list[dict[str, Any]] = []
    answer_disclosures: list[str] = []
    oracle_overlaps: list[str] = []
    for line_number, row in enumerate(rows, start=2):
        scope = row["scope"]
        root = roots.get(scope)
        if root is None:
            raise AgentViewAuditError(
                f"Agent source map line {line_number} has unknown scope: {scope}"
            )
        host = (root / row["relative_path"]).resolve()
        if not _within(host, root.resolve()):
            raise AgentViewAuditError(
                f"Agent source map line {line_number} escapes {scope} assets"
            )
        disclosed = [
            destination
            for destination, tree in candidate_destinations
            if host == destination or _within(destination, host) or tree and _within(host, destination)
        ]
        overlapped_oracles = [
            hidden
            for hidden in hidden_paths
            if host == hidden or _within(hidden, host) or _within(host, hidden)
        ]
        if "rtl-generation" in manifest["types"] and (
            row["purpose"] == "candidate_baseline" or disclosed
        ):
            answer_disclosures.append(row["guest_path"])
        if overlapped_oracles:
            oracle_overlaps.append(row["guest_path"])
        mounts.append(
            {
                "guest_mount": row["guest_path"],
                "source": f"{scope}:{row['relative_path']}",
                "access": row["access"],
                "purpose": row["purpose"],
                "candidate_file_count": len(disclosed),
                "hidden_oracle_overlap_count": len(overlapped_oracles),
            }
        )

    runtime_probes = (
        _runtime_probe(instance_id, instance_dir, manifest, rows)
        if probe_runtime_isolation
        else []
    )
    runtime_probe_status = (
        "passed"
        if runtime_probes and all(item["status"] == "passed" for item in runtime_probes)
        else ("failed" if runtime_probes else None)
    )
    visibility_status = (
        "failed"
        if answer_disclosures
        else ("passed" if agent_files_reviewed else "unqualified")
    )
    isolation_status = "failed" if oracle_overlaps or runtime_probe_status == "failed" else (
        "passed"
        if runtime_isolation_verified or runtime_probe_status == "passed"
        else "unqualified"
    )
    registry_definition_sha256: str | None = None
    with (DATA_ROOT / "registry" / "instances.tsv").open(
        encoding="utf-8", newline=""
    ) as stream:
        for registry_row in csv.DictReader(stream, delimiter="\t"):
            if registry_row["instance_id"] == instance_id:
                registry_definition_sha256 = registry_row["definition_sha256"]
                break
    if registry_definition_sha256 is None:  # guarded by _instance_directory
        raise AgentViewAuditError(f"Instance disappeared from Registry: {instance_id}")
    return {
        "schema_version": 1,
        "audit_id": f"agent-view-{hashlib.sha256(instance_id.encode()).hexdigest()[:16]}",
        "instance": {
            "id": instance_id,
            "definition_sha256": registry_definition_sha256,
        },
        "source_map": source_map_reference,
        "mounts": mounts,
        "checks": [
            {
                "check_id": "candidate-answer-disclosure",
                "status": "failed" if answer_disclosures else "passed",
                "details": (
                    "Correct candidate destinations are exposed at: "
                    + ", ".join(sorted(answer_disclosures))
                    if answer_disclosures
                    else "No disallowed candidate answer disclosure was found for this Instance type."
                ),
            },
            {
                "check_id": "declared-hidden-oracle-overlap",
                "status": "failed" if oracle_overlaps else "passed",
                "details": (
                    "Declared hidden oracle overlaps source mounts at: "
                    + ", ".join(sorted(oracle_overlaps))
                    if oracle_overlaps
                    else "No declared source mount overlaps an explicit hidden oracle path."
                ),
            },
            {
                "check_id": "agent-files-semantic-review",
                "status": "passed" if agent_files_reviewed else "unqualified",
                "details": (
                    "Agent files were explicitly reviewed for answer disclosure."
                    if agent_files_reviewed
                    else "Agent-file semantic review was not asserted."
                ),
            },
            {
                "check_id": "runtime-filesystem-isolation",
                "status": (
                    runtime_probe_status
                    if runtime_probe_status is not None
                    else ("passed" if runtime_isolation_verified else "unqualified")
                ),
                "details": (
                    f"Executed {len(runtime_probes)} concrete probes in the Agent bubblewrap view."
                    if runtime_probes
                    else "Runtime isolation negative probes were explicitly asserted."
                    if runtime_isolation_verified
                    else "This static audit does not claim a runtime isolation probe."
                ),
            },
        ],
        "runtime_probes": runtime_probes,
        "facets": {
            "agent_visibility": visibility_status,
            "oracle_isolation": isolation_status,
        },
        "audited_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace(
            "+00:00", "Z"
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("instance_id")
    parser.add_argument("--agent-files-reviewed", action="store_true")
    parser.add_argument("--runtime-isolation-verified", action="store_true")
    parser.add_argument(
        "--probe-runtime-isolation",
        action="store_true",
        help="execute positive and negative probes in the real bubblewrap Agent view",
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--quiet", action="store_true")
    arguments = parser.parse_args(argv)
    try:
        if arguments.runtime_isolation_verified and arguments.probe_runtime_isolation:
            raise AgentViewAuditError(
                "choose either --runtime-isolation-verified or --probe-runtime-isolation"
            )
        document = audit(
            arguments.instance_id,
            agent_files_reviewed=arguments.agent_files_reviewed,
            runtime_isolation_verified=arguments.runtime_isolation_verified,
            probe_runtime_isolation=arguments.probe_runtime_isolation,
        )
        PROTOCOL.validate_document("agent-view-audit", document)
        output = arguments.output
        if output is None:
            output = DEFAULT_OUTPUT_DIR / f"{arguments.instance_id}.yaml"
        elif not output.is_absolute():
            output = project_paths.resolve_user_path(output, repo_root=REPO_ROOT)
        data = yaml.safe_dump(
            document,
            sort_keys=False,
            allow_unicode=True,
            width=100000,
        ).encode("utf-8")
        _atomic_write(output, data)
    except (AgentViewAuditError, PROTOCOL.ProtocolValidationError, OSError) as exc:
        print(f"Agent-view audit error: {exc}", file=sys.stderr)
        return 2
    if not arguments.quiet:
        print(
            f"agent_visibility={document['facets']['agent_visibility']} "
            f"oracle_isolation={document['facets']['oracle_isolation']}: {output}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
