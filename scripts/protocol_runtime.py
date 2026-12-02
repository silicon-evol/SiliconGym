#!/usr/bin/env python3
"""Record, EDA Run, and Execution lifecycle primitives.

This module deliberately implements storage and lifecycle semantics only.  EDA
dispatch and environment materialization remain separate phases.  Every public
mutation is locked, validated against the protocol schemas, and written
atomically; ``executions/runs.tsv`` is the one append-only exception.
"""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import base64
import heapq
from itertools import groupby
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import AbstractContextManager, closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence

import yaml

SCRIPTS_DIR = Path(__file__).resolve().parent
from veriloggym._runtime import project_paths
from veriloggym._runtime.file_io import file_lock
from veriloggym._runtime import storage_accounting as storage
from veriloggym._runtime import design_snapshots
from veriloggym._runtime import instance_definition
from veriloggym._runtime.definition_files import candidate_map_text, candidate_contract_errors, candidate_scope
from veriloggym._runtime import configuration_resolver, evaluation_plan
from veriloggym._runtime import dependency_overrides
from veriloggym._runtime import score_policy
from veriloggym._runtime import durable_process
from veriloggym._runtime import resource_limits as budgets
from veriloggym._runtime.record_store import (
    WorkspaceContext, RecordContext, verify_candidate, read_events as _event_rows,
    utc_now, dump_yaml, atomic_write_bytes, atomic_write_yaml, read_record as _read_stored_record, checked_path,
)
from veriloggym._runtime.file_io import sha256_bytes, sha256_file, sha256_chunks, atomic_write_chunks, iter_tree_paths, fsync_directory as _fsync_directory
from veriloggym.registry import load_registry, RegistryInstance, RegistryReadError
from veriloggym.contracts import OPERATION_ORDER, RuntimeProtocolError, require_safe_id, require_relative_path
from veriloggym._runtime.candidate_files import (
    _parse_candidate_manifest, _candidate_tree_paths, _candidate_entry_type,
    _candidate_state_manifest_bytes, _freeze_runfiles,
    _candidate_state_manifest_chunks, _candidate_file_manifest_chunks,
    _candidate_manifest_rows,
)
from veriloggym._runtime import validate_protocol_schema as protocol


REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = project_paths.data_root(REPO_ROOT)
EDA_RUN_HEADER = protocol.EDA_RUN_HEADER
AGENT_ACCESS_HEADER = (
    "guest_path",
    "path_base",
    "relative_path",
    "access",
    "purpose",
)
# The catalog is the only authority for defaults. Experimental entries whose
# default is undecided must not silently become an effective Boolean policy.
DEFAULT_RETENTION = {
    entry["key"]: entry["default"]
    for entry in protocol.DEFAULT_RETENTION_CATALOG["entries"]
    if isinstance(entry["default"], bool)
}


def utc_now_not_before(lower_bound: str) -> str:
    """Return a canonical UTC timestamp without violating local event order.

    A host clock can step backwards while a short-lived Record is being
    created and sealed.  Both inputs use the same fixed-width UTC encoding, so
    their lexical and chronological order are identical.
    """

    return max(utc_now(), lower_bound)


def atomic_write_text(path: Path, text: str, mode: int = 0o644) -> None:
    atomic_write_bytes(path, text.encode("utf-8"), mode)


def load_document(path: Path, kind: str, *, expected_sha256: str | None = None) -> dict[str, Any]:
    try:
        if kind == 'instance':
            if expected_sha256 is not None:
                raise protocol.ProtocolValidationError('Instance bindings require a definition closure, not a document hash')
            return instance_definition.load_instance(path, root=REPO_ROOT)
        if kind == 'evaluation-plan':
            return instance_definition.load_plan(path, root=REPO_ROOT, expected_sha256=expected_sha256)
        document = protocol.read_document(path, kind, expected_sha256=expected_sha256)[0]
    except (protocol.ProtocolValidationError, OSError, instance_definition.DefinitionError,
            configuration_resolver.ConfigurationError, dependency_overrides.DependencyError) as exc:
        raise RuntimeProtocolError(f"invalid {kind} document {path}: {exc}") from exc
    if not isinstance(document, dict):
        raise RuntimeProtocolError(f"{kind} document is not a mapping: {path}")
    return document


def _publish_immutable_document(path, document, kind):
    data = dump_yaml(document)
    protocol.validate_document(kind, document)
    if path.exists():
        if path.is_symlink() or path.read_bytes() != data:
            raise RuntimeProtocolError(f'Recovery refuses to replace published {kind}')
    else:
        atomic_write_bytes(path, data)



def _registry_row(instance_id: str) -> RegistryInstance:
    try:
        instances = load_registry(DATA_ROOT / "registry" / "instances.tsv")
    except RegistryReadError as exc:
        raise RuntimeProtocolError(str(exc)) from exc
    try:
        return instances[instance_id]
    except KeyError as exc:
        raise RuntimeProtocolError(f"Instance is absent from Registry: {instance_id}") from exc


def resolve_workspace(work_id: str, workspaces_root: Path) -> WorkspaceContext:
    return _resolve_workspace(work_id, workspaces_root)[0]


def _resolve_workspace(work_id: str, workspaces_root: Path):
    """Return the live Workspace and its SAME operation's checked definition.

    The Entry is not stored on WorkspaceContext or retained across requests.
    Callers must enter here again at new/lock/recovery admission boundaries.
    """
    require_safe_id("work ID", work_id)
    if not workspaces_root.is_dir():
        raise RuntimeProtocolError(f"workspaces root does not exist: {workspaces_root}")
    canonical_root = workspaces_root.resolve()
    work_dir = canonical_root / work_id
    metadata = load_document(work_dir / "workspace.yaml", "workspace")
    if metadata.get("workspace_format_version") != 6:
        raise RuntimeProtocolError(
            "unsupported workspace format; create a new format-6 Workspace"
        )
    if metadata.get("work_id") != work_id:
        raise RuntimeProtocolError("workspace metadata does not match its directory")
    row = _registry_row(metadata["instance_id"])
    if row.definition_sha256 != metadata["definition_sha256"]:
        raise RuntimeProtocolError("Instance definition changed after workspace creation")
    if row.directory != metadata["instance"]["directory"]:
        raise RuntimeProtocolError("workspace Instance directory disagrees with Registry")
    instance_dir = project_paths.resolve_logical_path(
        metadata["instance"]["directory"], repo_root=REPO_ROOT
    )
    try:
        current_entry = instance_definition._build_entry(
            REPO_ROOT, instance_dir / "instance.yaml"
        )
    except instance_definition.RegistryError as exc:
        raise RuntimeProtocolError(f"current Instance definition is invalid: {exc}") from exc
    if current_entry.instance_id != metadata["instance_id"]:
        raise RuntimeProtocolError("current Instance identity differs from workspace")
    if current_entry.definition_sha256 != metadata["definition_sha256"]:
        raise RuntimeProtocolError("current Instance definition differs from workspace pin")
    candidate_map = work_dir / '.state/candidate-map.tsv'
    if metadata['instance']['candidate_map_path'] != '.state/candidate-map.tsv':
        raise RuntimeProtocolError('invalid generated candidate map path')
    assets_manifest = project_paths.resolve_logical_path(
        metadata["instance"]["assets_manifest_path"], repo_root=REPO_ROOT
    )
    if score_policy.bounds(metadata) != current_entry.score_range:
        raise RuntimeProtocolError("workspace score range disagrees with its Instance")
    try:
        snapshot_dir = design_snapshots.snapshot_directory(
            instance_dir.parents[5], current_entry.design_snapshot
        )
    except design_snapshots.SnapshotPathError as exc:
        raise RuntimeProtocolError(str(exc)) from exc
    if assets_manifest != snapshot_dir / "ASSETS_MANIFEST.tsv":
        raise RuntimeProtocolError("workspace Snapshot path disagrees with its Instance")
    registry_path = project_paths.resolve_logical_path(
        metadata["registry"]["path"], repo_root=REPO_ROOT
    )
    if registry_path != DATA_ROOT / "registry" / "instances.tsv":
        raise RuntimeProtocolError("workspace Registry path disagrees with runtime")
    # The Registry byte hash is provenance, not a dependency on unrelated
    # Instances. The exact row and definition closure above are binding.
    pinned_files = (
        (candidate_map, metadata["instance"]["candidate_map_sha256"], "candidate map"),
        (assets_manifest, metadata["instance"]["assets_manifest_sha256"], "assets manifest"),
    )
    for path, expected_hash, label in pinned_files:
        if path.is_symlink() or not path.is_file() or sha256_file(path) != expected_hash:
            raise RuntimeProtocolError(f"workspace-pinned {label} changed: {path}")
    return WorkspaceContext(canonical_root, work_dir, metadata, repo_root=REPO_ROOT), current_entry


def resolve_record(
    work_id: str, record_id: str, workspaces_root: Path
) -> RecordContext:
    return _resolve_record(work_id, record_id, workspaces_root)[0]


def _resolve_record(work_id: str, record_id: str, workspaces_root: Path):
    require_safe_id("record ID", record_id)
    workspace, entry = _resolve_workspace(work_id, workspaces_root)
    record_dir = workspace.records_dir / record_id
    metadata = load_document(record_dir / "record.yaml", "record")
    if metadata.get("record_format_version") != 4:
        raise RuntimeProtocolError(
            "unsupported Record format; create a new format-4 Record"
        )
    expected = {
        "work_id": work_id,
        "record_id": record_id,
        "instance_id": workspace.instance_id,
        "definition_sha256": workspace.definition_sha256,
    }
    for key, value in expected.items():
        if metadata.get(key) != value:
            raise RuntimeProtocolError(f"record.yaml disagrees on {key}")
    return RecordContext(workspace, record_dir, metadata), entry


def _instance_id_from_parts(
    design: str, subdesign: str, task: str, instance: str
) -> str:
    parts = (design, subdesign, task, instance)
    labels = ("design", "subdesign", "task", "instance")
    for label, value in zip(labels, parts, strict=True):
        require_safe_id(f"{label} name", value)
        if "--" in value:
            raise RuntimeProtocolError(
                f"invalid {label} name (consecutive '--' is reserved): {value}"
            )
    return (
        f"{design}--subdesigns--{subdesign}--tasks--{task}"
        f"--instances--{instance}"
    )


def _random_id(prefix: str) -> str:
    return f"{prefix}-{os.urandom(4).hex()}"


def _record_documents(workspace: WorkspaceContext) -> Iterator[dict[str, Any]]:
    if not workspace.records_dir.is_dir():
        return
    for path in sorted(workspace.records_dir.glob("*/record.yaml")):
        try:
            yield load_document(path, "record")
        except RuntimeProtocolError:
            continue


def initialize_workspace(
    design: str,
    subdesign: str,
    task: str,
    instance: str,
    workspaces_root: Path,
    requested_work_id: str | None,
    retention_overrides: Sequence[str],
) -> str:
    """Create a format-6 Workspace whose YAML is the sole identity source."""
    return _initialize_workspace(design, subdesign, task, instance, workspaces_root,
                                 requested_work_id, retention_overrides).work_id


def _initialize_workspace(
    design: str,
    subdesign: str,
    task: str,
    instance: str,
    workspaces_root: Path,
    requested_work_id: str | None,
    retention_overrides: Sequence[str],
) -> WorkspaceContext:
    """Return this creation's context only after its metadata is durable.

    This does not open an existing Workspace or retain a trusted Entry. New
    calls, Record creation and recovery still resolve their own live identity.
    """

    instance_id = _instance_id_from_parts(design, subdesign, task, instance)
    logical_instance_dir = (
        f"designs/{design}/subdesigns/{subdesign}/tasks/{task}/instances/{instance}"
    )
    physical_instance_dir = project_paths.resolve_logical_path(
        logical_instance_dir, repo_root=REPO_ROOT
    )
    registry_dir = DATA_ROOT / "registry"
    try:
        registered = instance_definition.check_instance_entry(REPO_ROOT, registry_dir, instance_id)
    except (instance_definition.RegistryError, OSError) as exc:
        raise RuntimeProtocolError(f"Instance Registry is stale or invalid: {exc}") from exc
    if registered.directory != logical_instance_dir:
        raise RuntimeProtocolError("Instance Registry directory disagrees with request")
    if not physical_instance_dir.is_dir():
        raise RuntimeProtocolError(f"Instance directory does not exist: {logical_instance_dir}")

    design_dir = physical_instance_dir.parents[5]
    instance_document = registered.instance
    snapshot_dir = design_snapshots.snapshot_directory(
        design_dir, instance_document["design_snapshot"]
    )
    assets_manifest = snapshot_dir / "ASSETS_MANIFEST.tsv"
    registry_path = registry_dir / "instances.tsv"
    for path, label in (
        (assets_manifest, "Design Snapshot manifest"),
        (registry_path, "Instance Registry"),
    ):
        if path.is_symlink() or not path.is_file():
            raise RuntimeProtocolError(f"{label} is missing or symbolic: {path}")

    retention = dict(DEFAULT_RETENTION)
    retention.update(_parse_retention_overrides(retention_overrides))
    root = workspaces_root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    if requested_work_id is None:
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        requested_work_id = (
            f"{timestamp}-{design}-{subdesign}-{task}-{instance}-{os.urandom(4).hex()}"
        )
    require_safe_id("work ID", requested_work_id)
    work_dir = root / requested_work_id
    if work_dir.exists() or work_dir.is_symlink():
        raise RuntimeProtocolError(
            f"workspace already exists; refusing to overwrite: {requested_work_id}"
        )
    allocation = storage.creation(root, requested_work_id, kind='workspace')
    allocation.__enter__()
    created = False
    try:
        work_dir.mkdir()
        created = True
        (work_dir / "records").mkdir()
        (work_dir / ".state").mkdir()
        candidate_map = work_dir / '.state/candidate-map.tsv'
        atomic_write_text(candidate_map, candidate_map_text(instance_document['candidate_contract']['files']), 0o444)
        document = {
            "schema_version": 1,
            "workspace_format_version": 6,
            "work_id": requested_work_id,
            "instance_id": instance_id,
            "definition_sha256": registered.definition_sha256,
            "created_at": utc_now(),
            "instance": {
                "directory": logical_instance_dir,
                "complete": registered.complete,
                "candidate_map_path": ".state/candidate-map.tsv",
                "candidate_map_sha256": sha256_file(candidate_map),
                "assets_manifest_path": project_paths.logical_path(
                    assets_manifest, repo_root=REPO_ROOT
                ),
                "assets_manifest_sha256": sha256_file(assets_manifest),
            },
            "registry": {
                "path": "registry/instances.tsv",
                "sha256": sha256_file(registry_path),
            },
            "initial_trajectory_id": _random_id("trj"),
            "retention_defaults": retention,
            **score_policy.fields(instance_document),
        }
        atomic_write_yaml(work_dir / "workspace.yaml", document, "workspace")
    except Exception:
        if created:
            shutil.rmtree(work_dir)
        raise
    finally:
        allocation.__exit__(*sys.exc_info())
    return WorkspaceContext(root, work_dir, document, repo_root=REPO_ROOT)


def _copy_agent_files(instance_dir: Path, destination: Path, manifest: dict[str, Any]) -> None:
    base = instance_dir / 'agent-files'
    for reference in manifest['agent_files']:
        source = instance_definition.reference_path(REPO_ROOT, reference, 'Agent file')
        try:
            relative = source.relative_to(base)
        except ValueError as exc:
            raise RuntimeProtocolError('Agent task files must belong to this Instance agent-files/') from exc
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
    public = manifest['agent_interface_document']['candidate']
    atomic_write_text(destination / 'candidate-interface.yaml', yaml.safe_dump(public, sort_keys=False), 0o444)


def _agent_access_rows(workspace: WorkspaceContext, manifest: dict[str, Any]) -> list[tuple[str, ...]]:
    rows: list[tuple[str, ...]] = [
        ("/runfiles", "record", "runfiles", "read-write", "candidate_checkpoint"),
        ("/scratch", "record", "agent/scratch", "read-write", "agent_temporary_files"),
        ("/task", "record", "agent/files", "read-only", "instance_agent_files"),
        ("/feedback", "record", "feedback", "read-only", "sanitized_feedback"),
    ]
    scope_roots = {
        "design": workspace.assets_dir,
        "subdesign": workspace.subdesign_dir / "assets",
        "task": workspace.task_dir / "assets",
        "instance": workspace.instance_dir / "assets",
    }
    for row in manifest['agent_interface_document']['sources']:
        if None in row or row["scope"] not in scope_roots:
            raise RuntimeProtocolError(
                "invalid Agent source binding"
            )
        if row["access"] != "read-only":
            raise RuntimeProtocolError("agent source mappings must be read-only")
        require_relative_path("agent source relative path", row["relative_path"])
        source_root = scope_roots[row["scope"]]
        host_path = checked_path(source_root, row["relative_path"], regular=False)
        try:
            resolved = host_path.resolve(strict=True)
            resolved.relative_to(source_root.resolve(strict=True))
        except (OSError, ValueError) as exc:
            raise RuntimeProtocolError(
                f"agent-visible source escapes its declared scope: {row['guest_path']}"
            ) from exc
        logical = project_paths.logical_path(host_path, repo_root=REPO_ROOT)
        rows.append(
            (
                row["guest_path"],
                "data",
                logical,
                row["access"],
                row["purpose"],
            )
        )
    return rows


def _copy_agent_sources(record_dir: Path, rows: Sequence[tuple[str, ...]]) -> list[tuple[str, ...]]:
    """Copy declared public ranges, never expose their original asset roots.

    Links may only refer within the selected range. Preserving such relative
    links is safe; dereferencing links into undeclared siblings is not.
    """
    copied = []
    for guest, base, relative, access, purpose in rows:
        if base == "data":
            source = project_paths.resolve_logical_path(relative, repo_root=REPO_ROOT)
            if source.is_symlink() or not (source.is_dir() or source.is_file()):
                raise RuntimeProtocolError("Agent source must be a regular file or directory")
            if source.is_dir():
                with closing(iter_tree_paths(source)) as paths:
                    for path in paths:
                        mode = path.lstat().st_mode
                        if stat.S_ISLNK(mode):
                            target = os.readlink(path)
                            if os.path.isabs(target) or not path.resolve(strict=True).is_relative_to(source.resolve()):
                                raise RuntimeProtocolError("Agent source link escapes the declared public range")
                        elif not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                            raise RuntimeProtocolError("Agent source contains a special file")
            relative = "agent" + guest
            target = checked_path(record_dir, relative, regular=False)
            target.parent.mkdir(parents=True, exist_ok=True)
            if source.is_dir():
                shutil.copytree(source, target, symlinks=True)
            else:
                shutil.copy2(source, target)
            base = "record"
        copied.append((guest, base, relative, access, purpose))
    return copied


def _write_agent_access(record_dir: Path, rows: Sequence[tuple[str, ...]]) -> None:
    lines = ["\t".join(AGENT_ACCESS_HEADER) + "\n"]
    for row in rows:
        if len(row) != len(AGENT_ACCESS_HEADER) or any(
            "\t" in value or "\n" in value for value in row
        ):
            raise RuntimeProtocolError("agent access table contains an invalid row")
        lines.append("\t".join(row) + "\n")
    atomic_write_text(record_dir / "agent" / "access.tsv", "".join(lines), 0o444)


def initialize_record(
    work_id: str,
    workspaces_root: Path,
    *,
    parent_record_id: str | None,
    requested_trajectory_id: str | None,
    new_trajectory: bool,
    generation_group_id: str | None,
    generation_index: int | None,
    requested_record_id: str | None,
    inherit_candidate: bool,
) -> str:
    """Create a format-4 draft Record with the canonical storage layout."""

    if requested_trajectory_id is not None and new_trajectory:
        raise RuntimeProtocolError(
            "requested trajectory ID and new-trajectory are mutually exclusive"
        )
    if (generation_group_id is None) != (generation_index is None):
        raise RuntimeProtocolError(
            "generation group ID and generation index must be supplied together"
        )
    if generation_index is not None and generation_index < 1:
        raise RuntimeProtocolError("generation index must be positive")
    for label, value in (
        ("parent Record ID", parent_record_id),
        ("trajectory ID", requested_trajectory_id),
        ("generation group ID", generation_group_id),
        ("Record ID", requested_record_id),
    ):
        if value is not None:
            require_safe_id(label, value)

    workspace, definition = _resolve_workspace(work_id, workspaces_root)
    # Only this creation consumes the just-verified closure's owned view.
    # No Entry or parsed document is retained on the Workspace/Record.
    manifest = definition.instance
    create_lock = workspace.work_dir / ".state" / "record-create.lock"
    with storage.path_mutation(workspaces_root, create_lock), file_lock(create_lock):
        parent: RecordContext | None = None
        if parent_record_id is not None:
            parent = resolve_record(work_id, parent_record_id, workspaces_root)
            if parent.metadata["state"] != "sealed":
                raise RuntimeProtocolError("parent Record must be sealed")
            verify_candidate(parent)
        existing_documents = list(_record_documents(workspace))
        if generation_group_id is not None and any(
            item.get("generation_group_id") == generation_group_id
            and item.get("generation_index") == generation_index
            for item in existing_documents
        ):
            raise RuntimeProtocolError("generation group slot already exists")
        if new_trajectory:
            occupied = {workspace.metadata["initial_trajectory_id"]}
            occupied.update(item["trajectory_id"] for item in existing_documents)
            for _attempt in range(64):
                trajectory_id = _random_id("trj")
                if trajectory_id not in occupied:
                    break
            else:
                raise RuntimeProtocolError("could not allocate a unique trajectory_id")
        elif requested_trajectory_id is not None:
            trajectory_id = requested_trajectory_id
        elif parent is not None:
            trajectory_id = parent.metadata["trajectory_id"]
        else:
            trajectory_id = workspace.metadata["initial_trajectory_id"]
        step_index = 0 if parent is None else parent.metadata["step_index"] + 1

        if requested_record_id is None:
            for _attempt in range(64):
                timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                candidate_id = f"{timestamp}-{os.urandom(4).hex()}"
                if not (workspace.records_dir / candidate_id).exists():
                    requested_record_id = candidate_id
                    break
            else:
                raise RuntimeProtocolError("could not allocate a unique Record ID")
        require_safe_id("Record ID", requested_record_id)
        record_dir = workspace.records_dir / requested_record_id
        if record_dir.exists() or record_dir.is_symlink():
            raise RuntimeProtocolError(
                f"Record already exists; refusing to overwrite: {requested_record_id}"
            )
        allocation = storage.creation(workspaces_root, f'{work_id}/records/{requested_record_id}')
        allocation.__enter__()
        created = False
        try:
            record_dir.mkdir()
            created = True
            for relative in (
                "runfiles",
                "agent/files",
                "agent/scratch",
                "feedback",
                "candidate",
                "executions/plans",
                "executions/keep-policies",
                *(f"executions/{operation}" for operation in OPERATION_ORDER),
                "sealing",
                ".state",
            ):
                (record_dir / relative).mkdir(parents=True, exist_ok=True)
            _copy_agent_files(workspace.instance_dir, record_dir / "agent" / "files", manifest)
            _write_agent_access(record_dir, _copy_agent_sources(record_dir, _agent_access_rows(workspace, manifest)))

            document = {
                "schema_version": 1,
                "record_format_version": 4,
                "work_id": work_id,
                "record_id": requested_record_id,
                "instance_id": workspace.instance_id,
                "definition_sha256": workspace.definition_sha256,
                "state": "draft",
                "created_at": utc_now(),
                "sealed_at": None,
                "parent_record_id": parent_record_id,
                "trajectory_id": trajectory_id,
                "generation_group_id": generation_group_id,
                "generation_index": generation_index,
                "step_index": step_index,
                "candidate_files_path": "candidate/candidate-files.tsv",
                "candidate_tree_path": "candidate/candidate-tree.tsv",
                "candidate_diff_table_path": "candidate/candidate-diff.tsv",
                "candidate_diff_path": "candidate/candidate.diff",
                "candidate_state_sha256": None,
                "candidate_diff_status": (
                    "pending" if parent_record_id is not None else "not-applicable"
                ),
                "candidate_diff_change_count": None,
            }
            atomic_write_yaml(record_dir / "record.yaml", document, "record")

            if parent is not None and inherit_candidate:
                parent_files = _parse_candidate_manifest(
                    parent.record_dir / parent.metadata["candidate_files_path"]
                )
                # A verified header-only manifest is a real empty candidate,
                # not a reason to abandon a failed model's next edit round.
                for relative_path, (expected_hash, _size) in parent_files.items():
                    source = parent.runfiles_dir / relative_path
                    if source.is_symlink() or not source.is_file():
                        raise RuntimeProtocolError(
                            f"parent candidate file is unavailable: {relative_path}"
                        )
                    if sha256_file(source) != expected_hash:
                        raise RuntimeProtocolError(
                            f"parent candidate file changed: {relative_path}"
                        )
                    destination = record_dir / "runfiles" / relative_path
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, destination)
                    destination.chmod(destination.stat().st_mode | stat.S_IWUSR)
                tree_roots = [root for entry in manifest['candidate_contract']['files']
                              for root, tree in [candidate_scope(entry['candidate_path'])] if tree]
                if tree_roots:
                    # Scan from the real runfiles root, never through a symbolic ancestor.
                    with closing(iter_tree_paths(parent.runfiles_dir)) as paths:
                        for source in paths:
                            if source.is_symlink() or not source.is_dir():
                                continue
                            relative = source.relative_to(parent.runfiles_dir).as_posix()
                            if any(relative == root or relative.startswith(root + '/') for root in tree_roots):
                                try:
                                    require_relative_path('inherited candidate directory', relative)
                                except RuntimeProtocolError:
                                    continue
                                (record_dir / 'runfiles' / relative).mkdir(parents=True, exist_ok=True)
        except Exception:
            if created:
                shutil.rmtree(record_dir)
            raise
        finally:
            allocation.__exit__(*sys.exc_info())
    return requested_record_id


def _candidate_contract(record: RecordContext) -> list[dict[str, Any]]:
    manifest = load_document(record.workspace.instance_dir / "instance.yaml", "instance")
    return manifest["candidate_contract"]["files"]


def _candidate_relative_display(runfiles_dir: Path, path: Path) -> tuple[str | None, str]:
    relative = os.path.relpath(path, runfiles_dir).replace(os.sep, "/")
    try:
        require_relative_path("candidate path", relative)
    except RuntimeProtocolError:
        encoded = base64.b64encode(os.fsencode(relative)).decode("ascii")
        return None, f"base64:{encoded}"
    return relative, relative


def validate_sealed_candidate(
    record: RecordContext, eda_run_id: str
) -> tuple[dict[str, Any], dict[str, str]]:
    """Validate one immutable candidate without making validation a seal gate."""

    require_safe_id("EDA Run ID", eda_run_id)
    candidate_hash = verify_candidate(record)
    validation_dir = record.record_dir / "sealing" / eda_run_id
    validation_dir.mkdir(parents=True, exist_ok=True)
    saved = validation_dir / 'candidate-validation.yaml'
    if saved.exists():
        document = load_document(saved, 'candidate-validation')
        for key, expected in {'work_id': record.workspace.work_id, 'record_id': record.record_id,
                              'eda_run_id': eda_run_id, 'candidate_state_sha256': candidate_hash}.items():
            if document[key] != expected:
                raise RuntimeProtocolError('Saved candidate validation identity mismatch')
        reference = document['validation_log']
        if reference and sha256_file(record.record_dir / reference['path']) != reference['sha256']:
            raise RuntimeProtocolError('Saved candidate validation log hash mismatch')
        return document, {'path': str(saved.relative_to(record.record_dir)), 'sha256': sha256_file(saved)}
    candidate_paths_path = validation_dir / "candidate-paths.txt"
    validation_log = validation_dir / "validation.log"
    candidate_paths_path.unlink(missing_ok=True)

    checks: list[dict[str, str]] = []
    candidate_failures: list[str] = []
    infrastructure_failures: list[str] = []
    actual_regular: set[str] = set()
    unsafe_paths: list[str] = []
    symbolic_paths: list[str] = []
    special_paths: list[str] = []
    model_path = record.record_dir / '.state/model-run.yaml'
    model = load_document(model_path, 'model-run') if model_path.exists() else {}
    if model.get('agent_edit') and model['end_reason'] != 'completed':
        text = 'Agent round ended without successful finish: ' + model['end_reason']
        checks.append({'check': 'agent-round', 'status': 'failed', 'text': text})
        candidate_failures.append(text)
    limits = budgets.resolve(model.get('resource_limits'), defaults=budgets.CANDIDATE_LIMITS)
    resource_failure = model.get('resource_failure') or budgets.tree_violation(record.runfiles_dir, limits)
    if resource_failure:
        text = (f"Candidate resource limit: {resource_failure['key']}; "
                f"limit={resource_failure['maximum']}, observed={resource_failure['observed']} "
                f"({resource_failure['enforcement']}).")
        checks.append({'check': 'candidate-resources', 'status': 'failed', 'text': text})
        (infrastructure_failures if resource_failure['key'] == 'min_free_bytes' else candidate_failures).append(text)
    for path in (() if resource_failure else _candidate_tree_paths(record.runfiles_dir)):
        relative, display = _candidate_relative_display(record.runfiles_dir, path)
        entry_type = _candidate_entry_type(path.lstat().st_mode)
        if relative is None:
            unsafe_paths.append(display)
        if entry_type == "regular" and relative is not None:
            actual_regular.add(relative)
        elif entry_type == "symlink":
            symbolic_paths.append(display)
        elif entry_type not in {"regular", "directory"}:
            special_paths.append(f"{display} ({entry_type})")

    structural_messages: list[str] = []
    if unsafe_paths:
        structural_messages.append("unsafe paths: " + ", ".join(sorted(unsafe_paths)))
    if symbolic_paths:
        structural_messages.append("symbolic links: " + ", ".join(sorted(symbolic_paths)))
    if special_paths:
        structural_messages.append("special files: " + ", ".join(sorted(special_paths)))
    if resource_failure:
        checks.append({'check': 'candidate-tree', 'status': 'skipped',
                       'text': 'Tree legality checks skipped after resource-limit failure'})
    elif structural_messages:
        text = "; ".join(structural_messages)
        checks.append({"check": "candidate-tree", "status": "failed", "text": text})
        candidate_failures.append(text)
    else:
        checks.append(
            {
                "check": "candidate-tree",
                "status": "passed",
                "text": "candidate tree contains only canonical regular files and directories",
            }
        )

    contract = _candidate_contract(record)
    missing, extra = candidate_contract_errors(contract, actual_regular)
    if resource_failure:
        checks.append({'check': 'candidate-contract', 'status': 'skipped',
                       'text': 'Candidate contract checks skipped after resource-limit failure'})
    elif missing or extra:
        details: list[str] = []
        if missing:
            details.append("missing required files: " + ", ".join(missing))
        if extra:
            details.append("files outside candidate contract: " + ", ".join(extra))
        text = "; ".join(details)
        checks.append({"check": "candidate-contract", "status": "failed", "text": text})
        candidate_failures.append(text)
    else:
        checks.append(
            {
                "check": "candidate-contract",
                "status": "passed",
                "text": "candidate regular files satisfy the Instance contract",
            }
        )

    validator = record.workspace.task_dir / "validate.sh"
    validator_reference: dict[str, str] | None = None
    validator_exit_code: int | None = None
    returned: list[str] = []
    if validator.is_symlink() or not validator.is_file() or not os.access(validator, os.X_OK):
        text = "Task candidate validator is unavailable"
        atomic_write_text(validation_log, text + "\n")
        checks.append({"check": "task-validator", "status": "error", "text": text})
        infrastructure_failures.append(text)
    elif structural_messages or resource_failure:
        text = "Task validator was not invoked because unsafe or over-budget candidate entries were detected"
        atomic_write_text(validation_log, text + "\n")
        checks.append({"check": "task-validator", "status": "skipped", "text": text})
    else:
        try:
            validator_relative = project_paths.logical_path(
                validator, repo_root=REPO_ROOT
            )
            validator_reference = {
                "id": "task-validator",
                "path": validator_relative,
                "sha256": sha256_file(validator),
            }
            validator_environment = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "LANG": os.environ.get("LANG", "C.UTF-8"),
                "LC_ALL": os.environ.get("LC_ALL", "C.UTF-8"),
                "VG_REPO_ROOT": str(REPO_ROOT),
                "VG_TASK_DIR": str(record.workspace.task_dir),
                "VG_INSTANCE_DIR": str(record.workspace.instance_dir),
                "VG_CANDIDATE_MAP": str(
                    record.workspace.candidate_map
                ),
            }
            with validation_log.open("wb") as stream:
                process = subprocess.run(
                    [str(validator), str(record.runfiles_dir), str(candidate_paths_path)],
                    stdout=stream,
                    stderr=subprocess.STDOUT,
                    env=validator_environment,
                    check=False,
                )
                stream.flush()
                os.fsync(stream.fileno())
            validator_exit_code = process.returncode
        except (OSError, ValueError) as exc:
            text = f"Task candidate validator could not run: {exc}"
            atomic_write_text(validation_log, text + "\n")
            checks.append({"check": "task-validator", "status": "error", "text": text})
            infrastructure_failures.append(text)
        else:
            if validator_exit_code != 0:
                text = f"Task candidate validator rejected the edit (exit {validator_exit_code})"
                checks.append(
                    {"check": "task-validator", "status": "failed", "text": text}
                )
                candidate_failures.append(text)
            elif not candidate_paths_path.is_file() or candidate_paths_path.is_symlink():
                text = "Task validator did not publish a regular candidate path list"
                checks.append({"check": "task-validator", "status": "error", "text": text})
                infrastructure_failures.append(text)
            else:
                raw_paths = candidate_paths_path.read_text(encoding="utf-8").splitlines()
                malformed = False
                for candidate_path in raw_paths:
                    try:
                        require_relative_path("validator candidate path", candidate_path)
                    except RuntimeProtocolError:
                        malformed = True
                        break
                if malformed or len(raw_paths) != len(set(raw_paths)):
                    text = "Task validator published an unsafe or duplicate candidate path list"
                    checks.append(
                        {"check": "task-validator", "status": "error", "text": text}
                    )
                    infrastructure_failures.append(text)
                else:
                    returned = sorted(raw_paths, key=lambda item: item.encode("utf-8"))
                    returned_set = set(returned)
                    if returned_set != actual_regular or any(candidate_contract_errors(contract, returned_set)):
                        text = (
                            "Task validator path set does not match the immutable candidate "
                            "and Instance contract"
                        )
                        checks.append(
                            {"check": "task-validator", "status": "failed", "text": text}
                        )
                        candidate_failures.append(text)
                    else:
                        checks.append(
                            {
                                "check": "task-validator",
                                "status": "passed",
                                "text": "Task validator approved the immutable candidate path set",
                            }
                        )

    validation_log_reference = {
        "path": str(validation_log.relative_to(record.record_dir)),
        "sha256": sha256_file(validation_log),
    }
    if candidate_failures:
        status = "failed"
        failure_kind: str | None = "candidate_failure"
        summary = "Candidate edit is invalid: " + "; ".join(candidate_failures)
    elif infrastructure_failures:
        status = "failed"
        failure_kind = "infrastructure_error"
        summary = "Candidate validation infrastructure error: " + "; ".join(
            infrastructure_failures
        )
    else:
        status = "passed"
        failure_kind = None
        summary = "Candidate passed the pre-Operation validation gate"
    document = {
        "schema_version": 1,
        "instance_id": record.workspace.instance_id,
        "definition_sha256": record.workspace.definition_sha256,
        "work_id": record.workspace.work_id,
        "record_id": record.record_id,
        "eda_run_id": eda_run_id,
        "candidate_state_sha256": candidate_hash,
        "status": status,
        "failure_kind": failure_kind,
        "text": summary,
        "validator": validator_reference,
        "validator_exit_code": validator_exit_code,
        "validation_log": validation_log_reference,
        "approved_candidate_paths": returned if status == "passed" else [],
        "checks": checks,
        "created_at": utc_now(),
    }
    relative = f"sealing/{eda_run_id}/candidate-validation.yaml"
    digest = atomic_write_yaml(
        record.record_dir / relative, document, "candidate-validation"
    )
    return document, {"path": relative, "sha256": digest}


def _write_candidate_diff(record: RecordContext, current: Path) -> tuple[int, bool]:
    parent_id = record.metadata["parent_record_id"]
    table_path = record.record_dir / record.metadata["candidate_diff_table_path"]
    patch_path = record.record_dir / record.metadata["candidate_diff_path"]
    if parent_id is None:
        table_path.unlink(missing_ok=True)
        patch_path.unlink(missing_ok=True)
        return 0, False
    parent = resolve_record(
        record.workspace.work_id, parent_id, record.workspace.workspaces_root
    )
    if parent.metadata["state"] != "sealed":
        raise RuntimeProtocolError("parent Record is not sealed")
    verify_candidate(parent)
    previous = parent.record_dir / parent.metadata["candidate_files_path"]
    rows = heapq.merge(
        ((path, value, None) for path, value in _candidate_manifest_rows(previous)),
        ((path, None, value) for path, value in _candidate_manifest_rows(current)),
        key=lambda row: row[0].encode())
    patch_lines = [
        f"# parent_record_id={parent.record_id}\n",
        f"# record_id={record.record_id}\n",
        "# candidate files only; runner-supplied assets are excluded\n",
    ]
    patch = ''.join(patch_lines).encode()
    changes = omitted = 0
    deadline = time.monotonic() + budgets.DIFF_SECONDS
    def table_chunks():
        nonlocal patch, changes, omitted
        yield b'change_type\told_path\tnew_path\told_sha256\tnew_sha256\n'
        for relative_path, group in groupby(rows, key=lambda row: row[0]):
            pair = list(group)  # At most one row from each validated manifest.
            old = next((row[1] for row in pair if row[1] is not None), None)
            new = next((row[2] for row in pair if row[2] is not None), None)
            if old == new:
                continue
            changes += 1
            kind = 'modified' if old and new else 'deleted' if old else 'added'
            yield (f'{kind}\t{relative_path if old else ""}\t{relative_path if new else ""}\t'
                   f'{old[0] if old else ""}\t{new[0] if new else ""}\n').encode()
            reason, data = None, b''
            remaining = deadline - time.monotonic()
            if any(value and value[1] > budgets.DIFF_INPUT_BYTES for value in (old, new)):
                reason = 'input-size-limit'
            elif remaining <= 0:
                reason = 'time-limit'
            elif len(patch) >= budgets.DIFF_OUTPUT_BYTES - 128:
                reason = 'output-size-limit'
            else:
                try:
                    result = subprocess.run(['diff', '-u', '--label', f'parent/{relative_path}',
                        '--label', f'current/{relative_path}',
                        str(parent.runfiles_dir / relative_path) if old else '/dev/null',
                        str(record.runfiles_dir / relative_path) if new else '/dev/null'],
                        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=remaining)
                    data = result.stdout
                    if result.returncode not in (0, 1):
                        reason = 'diff-tool-error'
                    elif len(patch) + len(data) > budgets.DIFF_OUTPUT_BYTES - 128:
                        reason = 'output-size-limit'
                except subprocess.TimeoutExpired:
                    reason = 'time-limit'
                except OSError:
                    reason = 'diff-tool-unavailable'
            if reason:
                omitted += 1
                note = f'# Diff omitted ({reason}): {relative_path}\n'.encode()
                if len(patch) + len(note) <= budgets.DIFF_OUTPUT_BYTES - 128:
                    patch += note
            else:
                patch += data
    atomic_write_chunks(table_path, table_chunks(), mode=0o644, sync_directory=True)
    if omitted:
        patch += f'# PARTIAL: {omitted} text diffs omitted; candidate-diff.tsv retains all changes and hashes.\n'.encode()
    atomic_write_bytes(patch_path, patch)
    return changes, bool(omitted)


def _seal_record_locked(record: RecordContext) -> str:
    """Seal one Record while its editor lease and metadata lock are held."""

    if record.metadata["state"] == "sealed":
        return verify_candidate(record)
    if record.metadata["state"] != "draft":
        raise RuntimeProtocolError(f"Record is not draft: {record.metadata['state']}")

    record.runfiles_dir.mkdir(exist_ok=True)
    before_freeze = sha256_chunks(_candidate_state_manifest_chunks(record.runfiles_dir))
    _freeze_runfiles(record.runfiles_dir)
    state_manifest_data = sha256_chunks(_candidate_state_manifest_chunks(record.runfiles_dir))
    if state_manifest_data != before_freeze:
        raise RuntimeProtocolError("candidate changed while sealing")
    files_path = record.record_dir / record.metadata["candidate_files_path"]
    tree_path = record.record_dir / record.metadata["candidate_tree_path"]
    atomic_write_chunks(files_path, _candidate_file_manifest_chunks(record.runfiles_dir),
                        mode=0o644, sync_directory=True)
    atomic_write_chunks(tree_path, _candidate_state_manifest_chunks(record.runfiles_dir),
                        mode=0o644, sync_directory=True)
    change_count, partial_diff = _write_candidate_diff(record, files_path)
    if (sha256_chunks(_candidate_state_manifest_chunks(record.runfiles_dir)) != state_manifest_data
            or sha256_file(tree_path) != state_manifest_data):
        raise RuntimeProtocolError("candidate changed while sealing")

    sealed_at = utc_now_not_before(record.metadata["created_at"])
    candidate_hash = state_manifest_data
    metadata = dict(record.metadata)
    metadata["state"] = "sealed"
    metadata["sealed_at"] = sealed_at
    metadata["candidate_state_sha256"] = candidate_hash
    metadata["candidate_diff_status"] = (
        ("partial" if partial_diff else "created") if record.metadata["parent_record_id"] is not None else "not-applicable"
    )
    metadata["candidate_diff_change_count"] = (
        change_count if record.metadata["parent_record_id"] is not None else None
    )
    atomic_write_yaml(record.record_dir / "record.yaml", metadata, "record")
    return candidate_hash


def seal_record(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    *,
    blocking: bool,
) -> str:
    # Only locate checked storage before waiting. The complete current
    # definition is verified below, while the mutation locks are held.
    record = _read_stored_record(workspaces_root, work_id, record_id)
    edit_lock = record.workspace.work_dir / ".state/editors" / (record_id + ".lock")
    edit_lock.parent.mkdir(exist_ok=True, mode=0o700)
    with file_lock(edit_lock, blocking=blocking), file_lock(
        record.record_lock, blocking=blocking
    ):
        record = resolve_record(work_id, record_id, workspaces_root)
        return _seal_record_locked(record)


def managed_edit_and_seal(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    command: Sequence[str],
    *,
    timeout_seconds: int | None = None,
    model_context: dict[str, Any] | None = None,
    resource_limits: dict | None = None,
    edit_lease: AbstractContextManager[str | None] | None = None,
) -> dict[str, Any]:
    """Run one managed Agent command and unconditionally seal its candidate.

    The same Workspace edit and Record locks cover the complete edit-to-seal
    transition.  A nonzero exit, launch failure, or timeout does not reopen or
    abandon the draft Record; whatever candidate state exists is sealed and is
    independently validated by the later EDA Scope scheduler.

    A trusted interaction owner may supply the same Workspace edit lease,
    yielding its absolute deadline. Do not acquire that lock a second time.
    """

    if not command:
        raise RuntimeProtocolError("managed edit-and-seal requires a command")
    if timeout_seconds is not None and timeout_seconds < 1:
        raise RuntimeProtocolError("model timeout must be a positive integer")
    limits = budgets.resolve(resource_limits, defaults=budgets.CANDIDATE_LIMITS)
    record = _read_stored_record(workspaces_root, work_id, record_id)
    edit_lock = record.workspace.work_dir / ".state/editors" / (record_id + ".lock")
    edit_lock.parent.mkdir(exist_ok=True, mode=0o700)
    with (edit_lease if edit_lease is not None else file_lock(edit_lock)) as deadline, file_lock(record.record_lock):
        record = resolve_record(work_id, record_id, workspaces_root)
        if record.metadata["state"] != "draft":
            raise RuntimeProtocolError(
                "only a draft Record can enter an edit-and-seal session"
            )
        process_environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
        for name in ("LANG", "LC_ALL", "TZ"):
            value = os.environ.get(name)
            if value:
                process_environment[name] = value
        timed_out = False
        model_path = record.record_dir / ".state/model-run.yaml"
        if model_path.exists() or model_path.is_symlink():
            raise RuntimeProtocolError("Record already has a managed model invocation")
        model_document = {
            "schema_version": 1, "work_id": work_id, "record_id": record_id,
            "context": model_context, "status": "running",
            "started_at": utc_now_not_before(record.metadata["created_at"]),
            "finished_at": None, "exit_code": None, "timed_out": None,
            "end_reason": None, "candidate_state_sha256": None,
            "elapsed_seconds": None,
            "resource_limits": limits, "resource_failure": None,
        }
        atomic_write_yaml(model_path, model_document, "model-run")
        model_started_tick = time.monotonic()
        try:
            effective_timeout = timeout_seconds
            if deadline is not None:
                remaining = (datetime.fromisoformat(deadline) - datetime.now(timezone.utc)).total_seconds()
                if remaining <= 0:
                    # Admission was timely but preparation exhausted its time.
                    # Seal the candidate without launching another process.
                    raise subprocess.TimeoutExpired(command, 0)
                effective_timeout = min(remaining, timeout_seconds) if timeout_seconds is not None else remaining
            receipt = durable_process.run(record.record_dir / '.state/model-job',
                budgets.process_arguments(command, limits),
                cwd=record.runfiles_dir, environment=process_environment,
                stdout=record.record_dir / '.state/model-job/stdout.log',
                stderr=record.record_dir / '.state/model-job/stderr.log',
                timeout=effective_timeout, resource_limits=limits,
                watch_paths=(record.runfiles_dir,), discard_output=True)
            exit_code = receipt['exit_code']
            timed_out = receipt['status'] == 'timed-out'
            if timed_out:
                exit_code = 124
            model_document['resource_failure'] = receipt.get('resource_failure')
            end_reason = ('resource-limit' if model_document['resource_failure'] else
                          'timed-out' if timed_out else
                          'completed' if exit_code == 0 else 'nonzero-exit')
        except subprocess.TimeoutExpired:
            exit_code = 124
            timed_out = True
            end_reason = "timed-out"
        except OSError:
            exit_code = 127
            end_reason = "launch-failed"
        # Persist the observed process outcome before seal/EDA can fail. Do not
        # duplicate the command, prompts, environment, or arbitrary model output
        # in this summary. The durable job request remains Runtime-private.
        model_document.update(
            status="exited", exit_code=exit_code, timed_out=timed_out,
            end_reason=end_reason,
            finished_at=utc_now_not_before(model_document["started_at"]),
            elapsed_seconds=time.monotonic() - model_started_tick,
        )
        atomic_write_yaml(model_path, model_document, "model-run")
        record = resolve_record(work_id, record_id, workspaces_root)
        candidate_hash = _seal_record_locked(record)
        model_document.update(status="sealed", candidate_state_sha256=candidate_hash)
        atomic_write_yaml(model_path, model_document, "model-run")
        return {
            "exit_code": exit_code,
            "timed_out": timed_out,
            "candidate_state_sha256": candidate_hash,
        }


def managed_edit(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    command: Sequence[str],
) -> int:
    if not command:
        raise RuntimeProtocolError("managed edit requires a command after --")
    record = _read_stored_record(workspaces_root, work_id, record_id)
    edit_lock = record.workspace.work_dir / ".state/editors" / (record_id + ".lock")
    edit_lock.parent.mkdir(exist_ok=True, mode=0o700)
    with file_lock(edit_lock), file_lock(record.record_lock):
        record = resolve_record(work_id, record_id, workspaces_root)
        if record.metadata["state"] != "draft":
            raise RuntimeProtocolError("only a draft Record can enter an edit session")
        environment = dict(os.environ)
        environment.update(
            {
                "VG_WORK_ID": work_id,
                "VG_RECORD_ID": record_id,
                "VG_RUNFILES_DIR": str(record.runfiles_dir),
                "VG_AGENT_FILES_DIR": str(record.record_dir / "agent" / "files"),
                "VG_FEEDBACK_DIR": str(record.record_dir / "feedback"),
            }
        )
        return subprocess.run(command, env=environment, check=False).returncode


def _read_retention_defaults(workspace: WorkspaceContext) -> dict[str, bool]:
    result = dict(workspace.metadata["retention_defaults"])
    if not result:
        raise RuntimeProtocolError("workspace retention policy is empty")
    return result


def _parse_retention_overrides(values: Sequence[str]) -> dict[str, bool]:
    result: dict[str, bool] = {}
    for value in values:
        if "=" not in value:
            raise RuntimeProtocolError(f"retention override must be KEY=BOOL: {value}")
        key, raw_boolean = value.split("=", 1)
        if re.fullmatch(r"keep-[a-z0-9]+(?:-[a-z0-9]+)*", key) is None:
            raise RuntimeProtocolError(f"invalid retention key: {key}")
        if raw_boolean not in {"true", "false"}:
            raise RuntimeProtocolError(f"invalid retention Boolean: {value}")
        result[key] = raw_boolean == "true"
    return result


def _serialize_event(event: dict[str, Any]) -> str:
    def encode(value: Any) -> str:
        if value is None:
            return "-"
        if isinstance(value, list):
            return ",".join(value)
        return str(value)

    return "\t".join(encode(event[key]) for key in EDA_RUN_HEADER) + "\n"


def _append_event(record: RecordContext, event: dict[str, Any]) -> None:
    path = record.record_dir / "executions" / "runs.tsv"
    lock = record.record_dir / ".state" / "execution-runs.lock"
    with file_lock(lock):
        current = (
            path.read_bytes()
            if path.exists()
            else ("\t".join(EDA_RUN_HEADER) + "\n").encode("utf-8")
        )
        rows = _event_rows(path) if path.exists() else []
        run_rows = [row for row in rows if row["eda_run_id"] == event["eda_run_id"]]
        event["event_seq"] = len(run_rows) + 1
        if run_rows and event["timestamp"] < run_rows[-1]["timestamp"]:
            event["timestamp"] = run_rows[-1]["timestamp"]
        proposed = current + _serialize_event(event).encode("utf-8")
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=".execution-runs.", suffix=".tsv", dir=record.record_dir / ".state"
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(proposed)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                protocol.validate_eda_run_log(temporary)
            except protocol.ProtocolValidationError as exc:
                raise RuntimeProtocolError(f"refusing invalid EDA Run event: {exc}") from exc
            # Logically append-only, atomically published: a killed writer
            # cannot leave a torn final TSV row that blocks every recovery.
            atomic_write_bytes(path, proposed)
            _fsync_directory(path.parent)
        finally:
            temporary.unlink(missing_ok=True)


def _base_event(
    eda_run_id: str,
    event: str,
    status: str,
    *,
    requested_scope: list[str] | None = None,
    plan_id: str | None = None,
    plan_hash: str | None = None,
    resolved_plan_path: str | None = None,
    resolved_plan_hash: str | None = None,
    expected_operations: list[str] | None = None,
    execution_id: str | None = None,
    operation: str | None = None,
    failure_kind: str | None = None,
    retention_path: str | None = None,
    retention_hash: str | None = None,
    feedback_path: str | None = None,
    feedback_hash: str | None = None,
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "event_seq": 0,
        "eda_run_id": eda_run_id,
        "event": event,
        "timestamp": utc_now(),
        "status": status,
        "requested_scope": requested_scope,
        "evaluation_plan_id": plan_id,
        "evaluation_plan_sha256": plan_hash,
        "resolved_plan_path": resolved_plan_path,
        "resolved_plan_sha256": resolved_plan_hash,
        "expected_operations": expected_operations,
        "execution_id": execution_id,
        "operation": operation,
        "failure_kind": failure_kind,
        "retention_policy_path": retention_path,
        "retention_policy_sha256": retention_hash,
        "scope_feedback_path": feedback_path,
        "scope_feedback_sha256": feedback_hash,
    }


def _allocate_id(record: RecordContext, kind: str, prefix: str) -> str:
    require_safe_id("ID prefix", prefix)
    state_dir = record.record_dir / ".state"
    with file_lock(state_dir / "id-allocation.lock"):
        counter_path = state_dir / f"next-{kind}-sequence"
        try:
            sequence = int(counter_path.read_text(encoding="utf-8").strip())
        except FileNotFoundError:
            sequence = 1
        except ValueError as exc:
            raise RuntimeProtocolError(f"invalid {kind} sequence file") from exc
        if sequence < 1:
            raise RuntimeProtocolError(f"invalid {kind} sequence value")
        atomic_write_text(counter_path, f"{sequence + 1}\n")
        random_suffix = os.urandom(3).hex()
        return f"{prefix}-{sequence:04d}-{random_suffix}"


def _load_resolved_plan(
    record: RecordContext, eda_run_id: str
) -> tuple[dict[str, Any], dict[str, Any]]:
    rows = _run_events(record, eda_run_id)
    request = rows[0]
    relative = request["resolved_plan_path"]
    expected_hash = request["resolved_plan_sha256"]
    if relative is None or expected_hash is None:
        raise RuntimeProtocolError("EDA Run request has no resolved EvaluationPlan")
    path = record.record_dir / relative
    plan = load_document(path, "resolved-evaluation-plan", expected_sha256=expected_hash)
    if "dependency_override" in plan:
        reference = plan["dependency_override"]["source"]
        snapshot = record.record_dir / reference["path"]
        if snapshot.is_symlink() or not snapshot.is_file() or sha256_file(snapshot) != reference["sha256"]:
            raise RuntimeProtocolError("dependency override snapshot hash mismatch")
    if plan["eda_run_id"] != eda_run_id:
        raise RuntimeProtocolError("resolved EvaluationPlan names another EDA Run")
    if plan["source_plan"]["id"] != request["evaluation_plan_id"]:
        raise RuntimeProtocolError("resolved EvaluationPlan source ID mismatch")
    if plan["source_plan"]["sha256"] != request["evaluation_plan_sha256"]:
        raise RuntimeProtocolError("resolved EvaluationPlan source hash mismatch")
    if plan["eda_scope"] != request["expected_operations"]:
        raise RuntimeProtocolError("resolved EvaluationPlan Scope mismatch")
    return plan, request


def request_eda_run(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    raw_scope: str | None,
    retention_overrides: Sequence[str],
    requested_id: str | None,
    configurations: evaluation_plan.ConfigurationSelection | None = None,
    dependency_override: dict[str, Any] | None = None,
) -> str:
    record = _read_stored_record(workspaces_root, work_id, record_id)
    with file_lock(record.record_lock):
        record, definition = _resolve_record(work_id, record_id, workspaces_root)
        verify_candidate(record)
        eda_run_id = requested_id or _allocate_id(record, "eda-run", "er")
        require_safe_id("EDA Run ID", eda_run_id)
        rows = _event_rows(record.record_dir / "executions" / "runs.tsv")
        if any(row["eda_run_id"] == eda_run_id for row in rows):
            raise RuntimeProtocolError(f"EDA Run ID already exists: {eda_run_id}")
        resolved_plan = evaluation_plan._compile_entry(
            definition, eda_run_id, None if raw_scope is None else raw_scope.split(","),
            repo_root=REPO_ROOT, configurations=configurations, dependency_override=dependency_override,
        )
        scope = resolved_plan["eda_scope"]
        resolved_plan_relative = f"executions/plans/{eda_run_id}.yaml"
        resolved_plan_path = record.record_dir / resolved_plan_relative
        custom_snapshot_root = (
            record.record_dir / "executions" / "plans" / eda_run_id
        )
        retention_relative = f"executions/keep-policies/{eda_run_id}.yaml"
        retention_path = record.record_dir / retention_relative
        occupied_paths = [
            path
            for path in (resolved_plan_path, custom_snapshot_root, retention_path,
                         record.record_dir / 'executions/.state' / eda_run_id / 'request-result.json')
            if path.exists() or path.is_symlink()
        ]
        if occupied_paths:
            raise RuntimeProtocolError(
                "EDA Run control path already exists without a matching event: "
                + ", ".join(
                    str(path.relative_to(record.record_dir))
                    for path in occupied_paths
                )
            )
        try:
            if "dependency_override" in resolved_plan:
                metadata = resolved_plan["dependency_override"]
                atomic_write_bytes(record.record_dir / metadata["source"]["path"],
                                   dependency_overrides.encode(metadata["document"]), 0o444)
            for operation in OPERATION_ORDER:
                custom_entry = configurations.custom.get(operation) if configurations else None
                if custom_entry is None:
                    continue
                reference = custom_entry.reference(eda_run_id)
                snapshot_path = record.record_dir / reference["path"]
                atomic_write_bytes(snapshot_path, custom_entry.data, 0o444)
                if sha256_file(snapshot_path) != reference["sha256"]:
                    raise RuntimeProtocolError(
                        f"Custom Configuration snapshot hash mismatch for {operation}"
                    )
            resolved_plan_hash = atomic_write_yaml(
                resolved_plan_path,
                resolved_plan,
                "resolved-evaluation-plan",
            )
            retention = _read_retention_defaults(record.workspace)
            retention.update(_parse_retention_overrides(retention_overrides))
            retention_document = {
                "schema_version": 1,
                "work_id": work_id,
                "record_id": record_id,
                "eda_run_id": eda_run_id,
                "policy": retention,
                "created_at": utc_now(),
            }
            retention_hash = atomic_write_yaml(
                retention_path,
                retention_document,
                "retention-policy",
            )
            event = _base_event(
                eda_run_id,
                "requested",
                "queued",
                requested_scope=scope,
                plan_id=resolved_plan["source_plan"]["id"],
                plan_hash=resolved_plan["source_plan"]["sha256"],
                resolved_plan_path=resolved_plan_relative,
                resolved_plan_hash=resolved_plan_hash,
                expected_operations=scope,
                retention_path=retention_relative,
                retention_hash=retention_hash,
            )
            _append_event(record, event)
        except Exception:
            resolved_plan_path.unlink(missing_ok=True)
            retention_path.unlink(missing_ok=True)
            if custom_snapshot_root.exists():
                shutil.rmtree(custom_snapshot_root)
            raise
        return eda_run_id


def prepare_eda_run(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    raw_scope: str | None,
    retention_overrides: Sequence[str],
    requested_id: str | None,
    configurations: evaluation_plan.ConfigurationSelection | None = None,
) -> dict[str, Any]:
    """Persist a request, start it, and create all planned queued Executions."""

    eda_run_id = request_eda_run(
        work_id,
        record_id,
        workspaces_root,
        raw_scope,
        retention_overrides,
        requested_id,
        configurations,
    )
    start_eda_run(work_id, record_id, workspaces_root, eda_run_id)
    record = resolve_record(work_id, record_id, workspaces_root)
    requested_scope = _run_events(record, eda_run_id)[0]["requested_scope"] or []
    executions = {
        operation: create_execution(
            work_id,
            record_id,
            workspaces_root,
            eda_run_id,
            operation,
            None,
        )
        for operation in requested_scope
    }
    return {"eda_run_id": eda_run_id, "executions": executions}


def _run_events(record: RecordContext, eda_run_id: str) -> list[dict[str, Any]]:
    require_safe_id("EDA Run ID", eda_run_id)
    rows = [
        row
        for row in _event_rows(record.record_dir / "executions" / "runs.tsv")
        if row["eda_run_id"] == eda_run_id
    ]
    if not rows:
        raise RuntimeProtocolError(f"EDA Run does not exist: {eda_run_id}")
    return rows


def _require_active_eda_run(record: RecordContext, eda_run_id: str) -> list[dict[str, Any]]:
    rows = _run_events(record, eda_run_id)
    if rows[-1]["status"] in {"completed", "failed", "cancelled"}:
        raise RuntimeProtocolError("EDA Run is terminal")
    if not any(row["event"] == "started" for row in rows):
        raise RuntimeProtocolError("EDA Run has not started")
    return rows


def start_eda_run(
    work_id: str, record_id: str, workspaces_root: Path, eda_run_id: str
) -> None:
    record = resolve_record(work_id, record_id, workspaces_root)
    with file_lock(record.record_lock):
        verify_candidate(record)
        rows = _run_events(record, eda_run_id)
        if rows[-1]["event"] != "requested":
            raise RuntimeProtocolError("EDA Run can start only immediately after request")
        _append_event(record, _base_event(eda_run_id, "started", "running"))


def _provider_identity_sha256(provider: dict[str, Any]) -> str:
    # Provider identity is deliberately orthogonal to the Tool and Prepared
    # Environment identities carried beside it.  Hashing the whole static
    # provider block made the same local-container Provider appear different
    # between RTL Simulation (no Prepared Environment) and Synthesis.
    canonical = json.dumps(
        {"kind": provider["kind"], "provider_id": provider["provider_id"]},
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return sha256_bytes(canonical)


def _resolved_configuration(
    record: RecordContext,
    reference: dict[str, str],
    configuration_origin: str = "instance-default",
) -> dict[str, Any]:
    if configuration_origin == "user-supplied":
        raw_source_path = record.record_dir / reference["path"]
        try:
            source_path = raw_source_path.resolve(strict=True)
            source_path.relative_to(record.record_dir.resolve())
        except (OSError, ValueError) as exc:
            raise RuntimeProtocolError(
                f"Custom Configuration snapshot escapes its Record: {reference['path']}"
            ) from exc
        if raw_source_path.is_symlink() or not source_path.is_file():
            raise RuntimeProtocolError(
                f"Custom Configuration snapshot is not a regular file: {reference['path']}"
            )
    elif configuration_origin in {"instance-default", "instance-registered"}:
        source_path = project_paths.resolve_logical_path(
            reference["path"], repo_root=REPO_ROOT
        )
    else:
        raise RuntimeProtocolError(
            f"unknown Configuration origin: {configuration_origin}"
        )
    if sha256_file(source_path) != reference["sha256"]:
        raise RuntimeProtocolError(f"Configuration hash mismatch: {reference['path']}")
    try:
        resolution = configuration_resolver.resolve(
            source_path, repo_root=REPO_ROOT, reference=reference,
            caller=configuration_origin == "user-supplied",
        )
    except configuration_resolver.ConfigurationError as exc:
        raise RuntimeProtocolError(str(exc)) from exc
    source = resolution.document
    if source["configuration_id"] != reference["id"]:
        raise RuntimeProtocolError("resolved Configuration ID disagrees with source reference")
    instance = load_document(record.workspace.instance_dir / "instance.yaml", "instance")
    provider = dict(source["provider"])
    resolved_provider = {
        "kind": provider["kind"],
        "provider_id": provider["provider_id"],
        "provider_identity_sha256": _provider_identity_sha256(provider),
        "tool_environment": provider["tool_environment"],
        "prepared_environment": provider["prepared_environment"],
    }
    resolved: dict[str, Any] = {
        "schema_version": 1,
        "configuration_id": source["configuration_id"],
        "source_configuration": reference,
        "configuration_origin": configuration_origin,
        "operation": source["operation"],
        "resolved_at": utc_now(),
        "provider": resolved_provider,
        "design_snapshot": {
            "id": f"{instance['design_snapshot']['design_id']}-"
            f"{instance['design_snapshot']['snapshot_id']}",
            "sha256": instance["design_snapshot"]["manifest_sha256"],
        },
        "runner": source["runner"],
        "evaluator": source["evaluator"],
        "parameters": source["parameters"],
        "environment": source["environment"],
        "secret_refs": source["secret_refs"],
        "retention": source["retention"],
        "produces_artifacts": source["produces_artifacts"],
        "requires_artifacts": source["requires_artifacts"],
    }
    for optional_key in (
        "evaluation_policy",
        "operating_point",
        "observation_targets",
        "dependencies",
    ):
        if optional_key in source:
            resolved[optional_key] = source[optional_key]
    # Task reward semantics and Configuration-specific acceptance criteria are
    # separately authored, then frozen together for this Execution.
    task_policy = instance['evaluation_policy']['parameters']
    overlap = set(task_policy) & set(source.get('evaluation_policy', {}))
    if overlap:
        raise RuntimeProtocolError('Configuration duplicates Task evaluation parameters: ' + ', '.join(sorted(overlap)))
    if task_policy:
        resolved['evaluation_policy'] = {**task_policy, **source.get('evaluation_policy', {})}
        plan_path = project_paths.resolve_logical_path(
            instance['default_evaluation_plan']['path'], repo_root=REPO_ROOT)
        policy_reference = load_document(plan_path, 'evaluation-plan')['evaluation']
        policy_path = project_paths.resolve_logical_path(policy_reference['path'], repo_root=REPO_ROOT)
        resolved['task_evaluation_policy_source'] = {
            'reference': policy_reference, 'text': policy_path.read_bytes().decode('utf-8')}
    if "evidence_collector" in source:
        resolved["evidence_collector"] = source["evidence_collector"]
    if "accepted_artifact_inputs" in source:
        resolved["accepted_artifact_inputs"] = source["accepted_artifact_inputs"]
    if resolution.inherited:
        resolved["configuration_inheritance"] = resolution.metadata
    protocol.validate_document("resolved-configuration", resolved)
    return resolved


def _execution_path(record: RecordContext, operation: str, execution_id: str) -> Path:
    if operation not in OPERATION_ORDER:
        raise RuntimeProtocolError(f"unknown Operation: {operation}")
    require_safe_id("Execution ID", execution_id)
    return record.record_dir / "executions" / operation / execution_id


def create_execution(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    eda_run_id: str,
    operation: str,
    requested_id: str | None,
) -> str:
    record = _read_stored_record(workspaces_root, work_id, record_id)
    with file_lock(record.record_lock):
        record = resolve_record(work_id, record_id, workspaces_root)
        verify_candidate(record)
        rows = _run_events(record, eda_run_id)
        if not any(row["event"] == "started" for row in rows):
            raise RuntimeProtocolError("EDA Run must be started before creating Executions")
        if rows[-1]["status"] in {"completed", "failed", "cancelled"}:
            raise RuntimeProtocolError("EDA Run is terminal")
        request = rows[0]
        if operation not in (request["expected_operations"] or []):
            raise RuntimeProtocolError(f"Operation is not expected by EDA Run: {operation}")
        if any(
            row["event"] in protocol.EXECUTION_BIND_EVENTS and row["operation"] == operation
            for row in rows
        ):
            raise RuntimeProtocolError(
                f"EDA Run already has an Execution for Operation: {operation}"
            )
        resolved_plan, request = _load_resolved_plan(record, eda_run_id)
        node = next(
            (node for node in resolved_plan["nodes"] if node["operation"] == operation),
            None,
        )
        if node is None:
            raise RuntimeProtocolError(f"EvaluationPlan has no node for {operation}")
        execution_id = requested_id or _allocate_id(
            record, "execution", operation
        )
        require_safe_id("Execution ID", execution_id)
        execution_dir = _execution_path(record, operation, execution_id)
        if execution_dir.exists():
            raise RuntimeProtocolError(f"Execution path already exists: {execution_dir}")
        temporary_dir = execution_dir.parent / f".{execution_id}.{os.urandom(3).hex()}.tmp"
        temporary_dir.mkdir(parents=True)
        try:
            for name in ("logs", "evidence", "artifacts", "feedback", "worktree", ".state"):
                (temporary_dir / name).mkdir()
            resolved = _resolved_configuration(
                record,
                node["configuration"],
                node.get("configuration_origin", "instance-default"),
            )
            try:
                dependency_overrides.verify_configuration(resolved_plan, operation, resolved)
            except dependency_overrides.DependencyError as exc:
                raise RuntimeProtocolError(str(exc)) from exc
            resolved_data = dump_yaml(resolved)
            atomic_write_bytes(temporary_dir / "resolved-configuration.yaml", resolved_data)
            resolved_hash = sha256_bytes(resolved_data)
            execution_document = {
                "schema_version": 1,
                "work_id": work_id,
                "record_id": record_id,
                "execution_id": execution_id,
                "eda_run_id": eda_run_id,
                "operation": operation,
                "configuration_id": resolved["configuration_id"],
                "configuration_sha256": resolved_hash,
                "resolved_configuration_path": "resolved-configuration.yaml",
                "environment_resolution": None,
                "status": "queued",
                "failure_kind": None,
                "created_at": utc_now(),
                "started_at": None,
                "finished_at": None,
                "produces_artifacts": [],
                "consumes_artifacts": [],
                "feedback": None,
                "artifact_manifest": None,
            }
            atomic_write_yaml(
                temporary_dir / "execution.yaml", execution_document, "execution"
            )
            os.replace(temporary_dir, execution_dir)
            _fsync_directory(execution_dir.parent)
        finally:
            if temporary_dir.exists():
                shutil.rmtree(temporary_dir)
        _append_event(
            record,
            _base_event(
                eda_run_id,
                "execution-created",
                "running",
                execution_id=execution_id,
                operation=operation,
            ),
        )
        return execution_id


def _find_execution(record: RecordContext, execution_id: str) -> tuple[Path, dict[str, Any]]:
    require_safe_id("Execution ID", execution_id)
    matches = [
        path
        for operation in OPERATION_ORDER
        if (path := record.record_dir / "executions" / operation / execution_id).is_dir()
    ]
    if len(matches) != 1:
        raise RuntimeProtocolError(
            f"Execution is absent or duplicated in Record: {execution_id}"
        )
    path = matches[0]
    document = load_document(path / "execution.yaml", "execution")
    if document["execution_id"] != execution_id:
        raise RuntimeProtocolError("Execution document ID disagrees with directory")
    if (document['work_id'] != record.workspace.work_id or document['record_id'] != record.record_id
            or path.parent.name != document['operation']):
        raise RuntimeProtocolError('Execution does not belong to this Record/Operation')
    resolved_path = path / document["resolved_configuration_path"]
    load_document(resolved_path, "resolved-configuration", expected_sha256=document["configuration_sha256"])
    environment_reference = document.get("environment_resolution")
    if environment_reference is not None:
        environment_path = path / environment_reference["path"]
        load_document(environment_path, "environment-resolution", expected_sha256=environment_reference["sha256"])
    artifact_manifest = document.get("artifact_manifest")
    if artifact_manifest is not None:
        manifest_path = path / artifact_manifest["path"]
        manifest = load_document(manifest_path, "artifact-manifest", expected_sha256=artifact_manifest["sha256"])
        if manifest["execution_id"] != execution_id:
            raise RuntimeProtocolError("final Artifact manifest names another Execution")
    return path, document


def start_execution(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_id: str,
) -> None:
    record = resolve_record(work_id, record_id, workspaces_root)
    verify_candidate(record)
    with file_lock(record.record_lock):
        execution_dir, document = _find_execution(record, execution_id)
        _require_active_eda_run(record, document["eda_run_id"])
        with file_lock(execution_dir / ".state" / "execution.lock"):
            execution_dir, document = _find_execution(record, execution_id)
            if document["status"] != "queued":
                raise RuntimeProtocolError("only a queued Execution can start")
            document["status"] = "running"
            document["started_at"] = utc_now_not_before(document["created_at"])
            atomic_write_yaml(execution_dir / "execution.yaml", document, "execution")


def _owned_output_file(execution_dir: Path, relative: str, label: str) -> Path:
    require_relative_path(label, relative)
    if relative.startswith("../") or relative == "..":  # defence beyond schema checks
        raise RuntimeProtocolError(f"{label} escapes its Execution")
    path = execution_dir / relative
    if path.is_symlink() or not path.is_file():
        raise RuntimeProtocolError(f"{label} is missing or is not a regular file: {relative}")
    try:
        path.resolve().relative_to(execution_dir.resolve())
    except ValueError as exc:
        raise RuntimeProtocolError(f"{label} escapes its Execution: {relative}") from exc
    return path


def _infer_artifact_class(artifact_type: str, path: str) -> str:
    lowered = f"{artifact_type} {path}".lower()
    if "netlist" in lowered or path.endswith((".v", ".vg")):
        return "netlist"
    if any(token in lowered for token in ("path-report", "detailed", "coverage-detail")):
        return "detailed-report"
    if "report" in lowered or path.endswith((".yaml", ".json", ".tsv")):
        return "compact-report"
    if path.endswith((".vcd", ".fst", ".fsdb")):
        return "waveform"
    return "other"


def _canonical_artifact_retention_key(key: str, artifact_class: str) -> str:
    if key == "keep-synthesis-report":
        return (
            "keep-detailed-report"
            if artifact_class == "detailed-report"
            else "keep-compact-report"
        )
    aliases = protocol.DEFAULT_RETENTION_ALIAS_BY_KEY.get(key)
    if aliases is None:
        return key
    compatible = [
        target
        for target in aliases["expands_to"]
        if artifact_class
        in protocol.DEFAULT_RETENTION_BY_KEY[target]["artifact_classes"]
    ]
    if len(compatible) != 1:
        raise RuntimeProtocolError(
            f"legacy retention key {key} is ambiguous for Artifact class {artifact_class}"
        )
    return compatible[0]


def _infer_artifact_media(path: str) -> tuple[str | None, str | None]:
    suffix = Path(path).suffix.lower()
    return {
        ".v": ("text/x-verilog", "verilog"),
        ".sv": ("text/x-systemverilog", "systemverilog"),
        ".yaml": ("application/yaml", "yaml"),
        ".yml": ("application/yaml", "yaml"),
        ".json": ("application/json", "json"),
        ".tsv": ("text/tab-separated-values", "tsv"),
        ".txt": ("text/plain", "plain-text"),
        ".log": ("text/plain", "plain-text"),
    }.get(suffix, (None, None))


def _operation_output_metadata(
    execution_dir: Path,
    execution_id: str,
    evidence: Sequence[dict[str, str]],
    artifacts: Sequence[dict[str, str]],
) -> tuple[list[dict[str, str]], list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Hash outputs and normalize their attributes without saving side files."""
    evidence_rows: list[dict[str, str]] = []
    seen_evidence_ids: set[str] = set()
    seen_evidence_paths: set[str] = set()
    for entry in evidence:
        evidence_id = entry["id"]
        relative = entry["path"]
        require_safe_id("Evidence ID", evidence_id)
        if evidence_id in seen_evidence_ids or relative in seen_evidence_paths:
            raise RuntimeProtocolError("Operation Evidence contains a duplicate ID or path")
        if not relative.startswith("evidence/"):
            raise RuntimeProtocolError("Operation Evidence must be under evidence/")
        path = _owned_output_file(execution_dir, relative, "Evidence path")
        evidence_rows.append(
            {"id": evidence_id, "path": relative, "sha256": sha256_file(path)}
        )
        seen_evidence_ids.add(evidence_id)
        seen_evidence_paths.add(relative)

    artifact_rows: list[dict[str, Any]] = []
    artifact_attributes: dict[str, dict[str, Any]] = {}
    seen_artifact_ids: set[str] = set()
    seen_artifact_paths: set[str] = set()
    for entry in artifacts:
        artifact_id = entry["artifact_id"]
        artifact_type = entry["artifact_type"]
        relative = entry["path"]
        retention_key = entry["retention_key"]
        require_safe_id("Artifact ID", artifact_id)
        require_safe_id("Artifact type", artifact_type)
        if re.fullmatch(r"keep-[a-z0-9]+(?:-[a-z0-9]+)*", retention_key) is None:
            raise RuntimeProtocolError(f"invalid Artifact retention key: {retention_key}")
        if artifact_id in seen_artifact_ids or relative in seen_artifact_paths:
            raise RuntimeProtocolError("Operation Artifacts contain a duplicate ID or path")
        if not relative.startswith("artifacts/"):
            raise RuntimeProtocolError("Operation Artifacts must be under artifacts/")
        path = _owned_output_file(execution_dir, relative, "Artifact path")
        artifact_class = entry.get("artifact_class") or _infer_artifact_class(
            artifact_type, relative
        )
        canonical_retention_key = _canonical_artifact_retention_key(
            retention_key, artifact_class
        )
        media_type, artifact_format = _infer_artifact_media(relative)
        media_type = entry.get("media_type", media_type)
        artifact_format = entry.get("format", artifact_format)
        artifact_rows.append(
            {
                "artifact_id": artifact_id,
                "artifact_type": artifact_type,
                "producer_execution_id": execution_id,
                "path": relative,
                "sha256": sha256_file(path),
                "size_bytes": path.stat().st_size,
                "retained": True,
            }
        )
        artifact_attributes[artifact_id] = {
            "artifact_class": artifact_class,
            "producer_stage_id": entry.get("producer_stage_id"),
            "media_type": media_type,
            "format": artifact_format,
            "retention_key": canonical_retention_key,
            "sensitivity": entry.get("sensitivity", "unknown"),
        }
        seen_artifact_ids.add(artifact_id)
        seen_artifact_paths.add(relative)
    return evidence_rows, artifact_rows, artifact_attributes


def _check_artifact_attributes(artifacts, attributes):
    """Private attributes must belong to exactly the committed output IDs."""
    ids = [artifact["artifact_id"] for artifact in artifacts]
    fields = {"artifact_class", "producer_stage_id", "media_type", "format",
              "retention_key", "sensitivity"}
    if (not isinstance(attributes, dict) or len(ids) != len(set(ids))
            or set(attributes) != set(ids)
            or any(not isinstance(row, dict) or set(row) != fields
                   for row in attributes.values())):
        raise RuntimeProtocolError("Artifact attributes do not match committed outputs")


def _validate_evidence_before_feedback(
    execution_dir: Path,
    execution_id: str,
    artifact_rows: Sequence[dict[str, Any]],
    artifact_attributes: dict[str, dict[str, Any]],
) -> dict[str, str] | None:
    """Reject inconsistent normalized Evidence without publishing a final manifest.

    Preflight/legacy workers without normalized planes retain their existing
    path. Once any normalized plane exists, all planes and all cross-file
    references must be valid. No Artifact is deleted here, even if keep=false.
    """
    names = ("identity.yaml", "stages.tsv", "observations.tsv", "diagnostics.jsonl")
    evidence_dir = execution_dir / "evidence"
    if not any(
        (evidence_dir / name).exists() or (evidence_dir / name).is_symlink()
        for name in names
    ):
        return None
    report_relative = "evidence/evidence-validation.yaml"
    report: dict[str, Any] = {
        "schema_version": 1,
        "execution_id": execution_id,
        "phase": "pre-feedback",
        "status": "passed",
        "text": "Complete Evidence bundle passed pre-Feedback validation; no retention was applied.",
        "checked_at": utc_now(),
    }
    try:
        for name in names:
            _owned_output_file(execution_dir, f"evidence/{name}", "normalized Evidence")
        stages = protocol.validate_stage_table(evidence_dir / "stages.tsv")
        manifest = _build_execution_artifact_inventory(
            execution_dir, execution_id, artifact_rows, artifact_attributes,
            stages=stages, policy={}, consumers={},
        )
        protocol.validate_evidence_bundle(evidence_dir, artifact_manifest=manifest)
        report["plane_sha256"] = {name: sha256_file(evidence_dir / name) for name in names}
        # Hash the checked entries, not the transient inventory timestamp. No
        # provisional artifacts.yaml or duplicate Artifact authority is saved.
        report["artifact_inventory_sha256"] = sha256_bytes(
            dump_yaml(manifest["artifacts"])
        )
    except (RuntimeProtocolError, protocol.ProtocolValidationError, OSError, ValueError, KeyError, TypeError) as exc:
        report.update({"status": "failed", "text": f"Evidence bundle rejected before Feedback: {exc}"})
        atomic_write_bytes(execution_dir / report_relative, dump_yaml(report))
        raise RuntimeProtocolError(report["text"]) from exc
    atomic_write_bytes(execution_dir / report_relative, dump_yaml(report))
    return {
        "id": "runtime-evidence-validation",
        "path": report_relative,
        "sha256": sha256_file(execution_dir / report_relative),
    }


def _commit_execution(record: RecordContext, execution_dir: Path, document: dict[str, Any], *,
                      status: str, failure_kind: str | None, score: float | None = None,
                      text: str | None = None, evidence=(), artifacts=None,
                      artifact_attributes=None) -> None:
    """Commit one terminal result under the caller's Record/Execution locks.

    All terminal transitions use this write-ahead path. Cancellation carries
    no Feedback; a scored result carries the Workspace's score policy.
    """
    feedback = None
    if status != 'cancelled':
        feedback = {
            'schema_version': 1, 'feedback_kind': 'operation',
            'instance_id': record.workspace.instance_id,
            'definition_sha256': record.workspace.definition_sha256,
            'work_id': record.workspace.work_id, 'record_id': record.record_id,
            'eda_run_id': document['eda_run_id'], 'execution_id': document['execution_id'],
            'operation': document['operation'], 'execution_status': status,
            'score': score, **score_policy.fields(record.workspace.metadata),
            'text': text, 'failure_kind': failure_kind,
            'evidence': list(evidence), 'created_at': utc_now(),
        }
        protocol.validate_document('operation-feedback', feedback)
    terminal = {**document, 'status': status, 'failure_kind': failure_kind,
                'finished_at': utc_now_not_before(document['started_at'] or document['created_at']),
                'feedback': None if feedback is None else {
                    'path': 'feedback/operation.yaml', 'sha256': sha256_bytes(dump_yaml(feedback))}}
    if artifacts is not None:
        terminal['produces_artifacts'] = artifacts
    protocol.validate_document('execution', terminal)
    attributes = {} if artifact_attributes is None else artifact_attributes
    _check_artifact_attributes(terminal['produces_artifacts'], attributes)
    transaction = {'execution': terminal, 'feedback': feedback, 'artifact_attributes': attributes}
    path = execution_dir / '.state/terminal-commit.json'
    if path.exists():
        if durable_process.read(path) != transaction:
            raise RuntimeProtocolError('Execution has a different terminal commit')
    else:
        durable_process.write(path, transaction)
    _apply_execution_commit(record, execution_dir, transaction)


def _apply_execution_commit(record: RecordContext, execution_dir: Path, transaction) -> None:
    """Replay the saved result without rebuilding scores, timestamps or text."""
    document, feedback = transaction['execution'], transaction['feedback']
    protocol.validate_document('execution', document)
    _check_artifact_attributes(document['produces_artifacts'], transaction['artifact_attributes'])
    if document['status'] not in ('completed', 'failed', 'cancelled'):
        raise RuntimeProtocolError('Terminal commit requires a terminal Execution')
    if (document['work_id'] != record.workspace.work_id or document['record_id'] != record.record_id):
        raise RuntimeProtocolError('Terminal commit does not belong to this Record')
    if document['status'] == 'cancelled':
        if feedback is not None or document['feedback'] is not None:
            raise RuntimeProtocolError('Cancelled Execution must not publish Feedback')
    else:
        protocol.validate_document('operation-feedback', feedback)
        for key in ('work_id', 'record_id', 'execution_id', 'eda_run_id', 'operation', 'failure_kind'):
            if feedback[key] != document[key]:
                raise RuntimeProtocolError('Terminal commit identity mismatch')
        if feedback['execution_status'] != document['status']:
            raise RuntimeProtocolError('Terminal commit status mismatch')
        if document['feedback'] != {'path': 'feedback/operation.yaml', 'sha256': sha256_bytes(dump_yaml(feedback))}:
            raise RuntimeProtocolError('Terminal commit Feedback hash mismatch')
    current = load_document(execution_dir / 'execution.yaml', 'execution')
    for key in ('work_id', 'record_id', 'execution_id', 'eda_run_id', 'operation', 'configuration_sha256'):
        if current[key] != document[key]:
            raise RuntimeProtocolError('Terminal commit does not belong to this Execution')
    if feedback is not None:
        _publish_immutable_document(execution_dir / 'feedback/operation.yaml', feedback, 'operation-feedback')
    if current['status'] in ('queued', 'running'):
        atomic_write_yaml(execution_dir / 'execution.yaml', document, 'execution')
    elif any(current[key] != document[key] for key in ('feedback', 'status', 'failure_kind', 'finished_at')):
        raise RuntimeProtocolError('Terminal Execution differs from commit')
    # Artifact retention may have updated its own fields after this commit.
    # A repeated replay must preserve those later changes.
    rows = _run_events(record, document['eda_run_id'])
    if not any(row['event'] == 'execution-terminal' and row['execution_id'] == document['execution_id'] for row in rows):
        _append_event(record, _base_event(document['eda_run_id'], 'execution-terminal', 'running',
            execution_id=document['execution_id'], operation=document['operation']))


def finish_execution(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_id: str,
    status: str,
    failure_kind: str | None,
    score: float,
    text: str,
    *,
    evidence: Sequence[dict[str, str]] = (),
    artifacts: Sequence[dict[str, str]] = (),
    not_dispatched: bool = False,
) -> None:
    if not text:
        raise RuntimeProtocolError("Operation Feedback text must not be empty")
    record = resolve_record(work_id, record_id, workspaces_root)
    verify_candidate(record)
    with file_lock(record.record_lock):
        execution_dir, document = _find_execution(record, execution_id)
        _require_active_eda_run(record, document["eda_run_id"])
        with file_lock(execution_dir / ".state" / "execution.lock"):
            execution_dir, document = _find_execution(record, execution_id)
            if not_dispatched:
                # Scheduler-only short circuits must not invent an EDA start.
                # They may publish a zero, never a successful measurement or
                # an output Artifact, and cannot close a dispatched worker.
                if (document['status'] != 'queued' or document['started_at'] is not None
                        or document['environment_resolution'] is not None
                        or document['produces_artifacts'] or document['consumes_artifacts']
                        or artifacts or score != 0
                        or failure_kind not in {'candidate_failure', 'dependency_failure', 'infrastructure_error'}):
                    raise RuntimeProtocolError('undispatched finish requires an untouched queued failure with zero score')
                for relative in ('execution-environment.yaml', 'evidence/stages.tsv',
                                 '.state/worker-job', '.state/worker-recovery-job', '.state/phases'):
                    if (execution_dir / relative).exists() or (execution_dir / relative).is_symlink():
                        raise RuntimeProtocolError('undispatched finish has tool dispatch evidence')
                worktree = execution_dir / 'worktree'
                if worktree.is_symlink() or worktree.exists() and any(worktree.iterdir()):
                    raise RuntimeProtocolError('undispatched finish has a materialized worktree')
            elif document["status"] != "running":
                raise RuntimeProtocolError("only a running Execution can finish")
            if status not in {"completed", "failed"}:
                raise RuntimeProtocolError("terminal Execution status must be completed or failed")
            if status == "failed" and failure_kind != "infrastructure_error":
                raise RuntimeProtocolError(
                    "failed Execution requires failure_kind=infrastructure_error"
                )
            if status == "completed" and failure_kind not in {
                None,
                "candidate_failure",
                "dependency_failure",
            }:
                raise RuntimeProtocolError("completed Execution has an invalid failure_kind")
            try:
                score_policy.validate(score, record.workspace.metadata)
            except ValueError as exc:
                raise RuntimeProtocolError(str(exc)) from exc
            if failure_kind == "infrastructure_error" and score != 0:
                raise RuntimeProtocolError("Infrastructure failure Feedback score must be 0")
            evidence_rows, artifact_rows, artifact_attributes = _operation_output_metadata(
                execution_dir, execution_id, evidence, artifacts
            )
            # An infrastructure-error fallback must remain publishable even
            # when the rejected normalized Evidence is malformed. Never
            # overwrite that evidence or convert a validation error into a
            # candidate failure. The failed validation report remains linked.
            if failure_kind != "infrastructure_error":
                validation_reference = _validate_evidence_before_feedback(
                    execution_dir, execution_id, artifact_rows, artifact_attributes
                )
                if validation_reference is not None:
                    if any(
                        row["id"] == validation_reference["id"]
                        or row["path"] == validation_reference["path"]
                        for row in evidence_rows
                    ):
                        raise RuntimeProtocolError("worker claimed Runtime-owned Evidence validation report")
                    evidence_rows.append(validation_reference)
            _commit_execution(record, execution_dir, document, status=status,
                failure_kind=failure_kind, score=score, text=text,
                evidence=evidence_rows, artifacts=artifact_rows, artifact_attributes=artifact_attributes)


def bind_execution_environment(record: RecordContext, execution_id: str, resolution_sha256: str) -> None:
    """The Runtime alone binds prepared Environment facts to an Execution."""
    with file_lock(record.record_lock):
        execution_dir, execution = _find_execution(record, execution_id)
        with file_lock(execution_dir / ".state/execution.lock"):
            execution_dir, execution = _find_execution(record, execution_id)
            _require_active_eda_run(record, execution["eda_run_id"])
            if execution["status"] != "queued":
                raise RuntimeProtocolError("Execution left queued state during Environment materialization")
            reference = {"id": "execution-environment", "path": "execution-environment.yaml",
                         "sha256": resolution_sha256}
            if execution["environment_resolution"] not in (None, reference):
                raise RuntimeProtocolError("Execution already references a different Environment resolution")
            document = load_document(execution_dir / reference["path"], "environment-resolution",
                                     expected_sha256=resolution_sha256)
            if (document["execution_id"] != execution_id
                    or document["execution_workspace"]["candidate_state_sha256"] != record.metadata["candidate_state_sha256"]):
                raise RuntimeProtocolError("Environment resolution names another Execution/candidate")
            execution["environment_resolution"] = reference
            atomic_write_yaml(execution_dir / "execution.yaml", execution, "execution")


def fail_execution_preflight(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_id: str,
    text: str,
    evidence_reference: dict[str, str],
) -> None:
    """Terminate a queued Execution when deployment preflight fails.

    Preflight is deliberately allowed before ``started_at``: creating an
    Execution is a storage operation, while starting it means the selected EDA
    may now run.  A missing image, dependency snapshot, executable, or write
    permission must therefore become an auditable Infrastructure failure
    without pretending that EDA execution began.
    """

    if not text:
        raise RuntimeProtocolError("preflight failure text must not be empty")
    record = resolve_record(work_id, record_id, workspaces_root)
    verify_candidate(record)
    with file_lock(record.record_lock):
        execution_dir, document = _find_execution(record, execution_id)
        _require_active_eda_run(record, document["eda_run_id"])
        with file_lock(execution_dir / ".state" / "execution.lock"):
            execution_dir, document = _find_execution(record, execution_id)
            if document["status"] != "queued":
                raise RuntimeProtocolError(
                    "only a queued Execution can fail deployment preflight"
                )
            _commit_execution(record, execution_dir, document, status='failed',
                failure_kind='infrastructure_error', score=0, text=text, evidence=[evidence_reference])


def bind_execution_inputs(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_id: str,
) -> list[dict[str, str]]:
    """Bind a consumer from its frozen graph and this Run's Execution events."""
    record = resolve_record(work_id, record_id, workspaces_root)
    with file_lock(record.record_lock):
        verify_candidate(record)
        consumer_dir, consumer = _find_execution(record, execution_id)
        _require_active_eda_run(record, consumer["eda_run_id"])
        if consumer["status"] not in {"queued", "running"}:
            raise RuntimeProtocolError("Artifact consumer must be queued or reconnecting")
        plan, _ = _load_resolved_plan(record, consumer["eda_run_id"])
        events = _run_events(record, consumer["eda_run_id"])
        bindings = {row["operation"]: row for row in events
                    if row["event"] in protocol.EXECUTION_BIND_EVENTS}
        if bindings.get(consumer["operation"], {}).get("execution_id") != execution_id:
            raise RuntimeProtocolError("Artifact consumer is not bound by its Run")
        node = next(row for row in plan["nodes"] if row["operation"] == consumer["operation"])
        configuration = load_document(consumer_dir / consumer["resolved_configuration_path"],
                                      "resolved-configuration")
        if (configuration["source_configuration"] != node["configuration"]
                or configuration["requires_artifacts"] != node["consumes"]):
            raise RuntimeProtocolError("Artifact consumer Configuration differs from its frozen Plan")
        consumed: list[dict[str, str]] = []
        ephemeral: list[dict[str, str]] = []
        for target, source, artifact_type in dependency_overrides.artifact_sources(plan["nodes"]):
            if target["node_id"] != node["node_id"]:
                continue
            binding = bindings.get(source["operation"])
            if binding is None:
                raise RuntimeProtocolError("Artifact producer is not bound by the current Run")
            producer_dir, producer = _find_execution(record, binding["execution_id"])
            if (producer["operation"] != source["operation"]
                    or producer["eda_run_id"] != consumer["eda_run_id"]
                    and binding["event"] != "execution-reused"):
                raise RuntimeProtocolError("Cross-Run Artifact producer must be explicitly bound")
            if producer["status"] != "completed" or producer["failure_kind"] is not None:
                raise RuntimeProtocolError("Artifact producer did not complete successfully")
            producer_config = load_document(producer_dir / producer["resolved_configuration_path"],
                                            "resolved-configuration")
            reference = producer_config["source_configuration"]
            if (any(reference[key] != source["configuration"][key] for key in ("id", "sha256"))
                    or producer_config["produces_artifacts"] != source["produces"]):
                raise RuntimeProtocolError("Artifact producer Configuration differs from its frozen Plan")
            try:
                dependency_overrides.require_accepted_input(configuration, reference, artifact_type)
            except dependency_overrides.DependencyError as exc:
                raise RuntimeProtocolError(str(exc)) from exc
            artifacts = [row for row in producer["produces_artifacts"] if row["artifact_type"] == artifact_type]
            if len(artifacts) != 1 or not artifacts[0]["retained"]:
                raise RuntimeProtocolError(f"Required Artifact is unavailable or ambiguous: {artifact_type}")
            artifact = artifacts[0]
            path = _owned_output_file(producer_dir, artifact["path"], "Artifact input path")
            if path.stat().st_size != artifact["size_bytes"] or sha256_file(path) != artifact["sha256"]:
                raise RuntimeProtocolError(f"Artifact input hash/size mismatch: {artifact['artifact_id']}")
            consumed.append({"artifact_id": artifact["artifact_id"],
                             "producer_execution_id": producer["execution_id"], "sha256": artifact["sha256"]})
            ephemeral.append({"artifact_id": artifact["artifact_id"], "artifact_type": artifact_type,
                              "path": str(path), "sha256": artifact["sha256"]})
        if consumer["status"] == "running" or consumer["consumes_artifacts"]:
            if consumer["consumes_artifacts"] != consumed:
                raise RuntimeProtocolError("Execution input binding changed")
        elif consumed:
            consumer["consumes_artifacts"] = consumed
            atomic_write_yaml(consumer_dir / "execution.yaml", consumer, "execution")
        return ephemeral


def _build_execution_artifact_inventory(
    execution_dir: Path,
    execution_id: str,
    artifacts: Sequence[dict[str, Any]],
    artifact_attributes: dict[str, dict[str, Any]],
    *,
    stages: Sequence[dict[str, Any]],
    policy: dict[str, bool],
    consumers: dict[str, set[str]],
) -> dict[str, Any]:
    """Compute the manifest without publishing, deleting or changing inputs.

    Pre-Feedback validation retains every file. Finalization supplies the
    frozen policy; its deletion plan uses these same checked hashes.
    """
    _check_artifact_attributes(artifacts, artifact_attributes)
    stage_ids = {stage["stage_id"] for stage in stages}
    finalized_at = utc_now()
    manifest_entries: list[dict[str, Any]] = []

    def append_manifest_entry(
        *,
        artifact_id: str,
        artifact_type: str,
        artifact_class: str,
        producer_stage_id: str | None,
        relative: str,
        media_type: str | None,
        artifact_format: str | None,
        retention_key: str | None,
        sensitivity: str,
        expected_sha256: str | None = None,
        expected_size: int | None = None,
    ) -> None:
        if any(entry["artifact_id"] == artifact_id for entry in manifest_entries):
            raise RuntimeProtocolError(f"duplicate final Artifact ID: {artifact_id}")
        if any(entry["path"] == relative for entry in manifest_entries):
            raise RuntimeProtocolError(f"duplicate final Artifact path: {relative}")
        require_relative_path("final Artifact path", relative)
        path = execution_dir / relative
        produced = path.is_file() and not path.is_symlink()
        if path.exists() and not produced:
            raise RuntimeProtocolError(f"final Artifact is not a regular file: {relative}")
        if produced:
            path = _owned_output_file(execution_dir, relative, "Artifact inventory path")
        digest = sha256_file(path) if produced else None
        size = path.stat().st_size if produced else None
        if expected_sha256 is not None and digest != expected_sha256:
            raise RuntimeProtocolError(f"Artifact hash mismatch: {artifact_id}")
        if expected_size is not None and size != expected_size:
            raise RuntimeProtocolError(f"Artifact size mismatch: {artifact_id}")
        if producer_stage_id is not None and producer_stage_id not in stage_ids:
            raise RuntimeProtocolError(
                f"Artifact {artifact_id} names an unknown producer stage"
            )
        keep = True if retention_key is None else policy.get(retention_key, True)
        if produced:
            retention_state = "retained" if keep else "deleted"
            deletion = (
                None
                if keep
                else {"reason": "retention-policy", "deleted_at": finalized_at}
            )
        else:
            retention_state = "not-applicable"
            deletion = None
        manifest_entries.append(
            {
                "artifact_id": artifact_id,
                "artifact_type": artifact_type,
                "artifact_class": artifact_class,
                "producer_execution_id": execution_id,
                "producer_stage_id": producer_stage_id,
                "path": relative,
                "media_type": media_type,
                "format": artifact_format,
                "production_state": "produced" if produced else "missing",
                "sha256": digest,
                "size_bytes": size,
                "retention_key": retention_key,
                "retention_state": retention_state,
                "deletion": deletion,
                "sensitivity": sensitivity,
                "consumed_by": sorted(consumers.get(artifact_id, set())),
            }
        )

    for artifact in artifacts:
        attributes = artifact_attributes[artifact["artifact_id"]]
        append_manifest_entry(
            artifact_id=artifact["artifact_id"],
            artifact_type=artifact["artifact_type"],
            artifact_class=attributes["artifact_class"],
            producer_stage_id=attributes["producer_stage_id"],
            relative=artifact["path"],
            media_type=attributes["media_type"],
            artifact_format=attributes["format"],
            retention_key=attributes["retention_key"],
            sensitivity=attributes["sensitivity"],
            expected_sha256=artifact["sha256"],
            expected_size=artifact["size_bytes"],
        )

    def stage_log_policy(phase: str) -> tuple[str, str]:
        if phase == "inspect":
            return "keep-tool-version-log", "tool-version-log"
        if phase in {"compile", "elaborate"}:
            return "keep-compile-log", "compile-log"
        if phase == "simulate":
            return "keep-simulation-log", "simulation-log"
        if phase in {"synthesize", "sta", "power"}:
            return "keep-synthesis-log", "synthesis-log"
        if phase in {
            "floorplan",
            "placement",
            "cts",
            "route",
            "extraction",
            "implementation",
        }:
            return "keep-implementation-log", "implementation-log"
        return "keep-run-log", "run-log"

    for stage in stages:
        stage_id = stage["stage_id"]
        if stage["command_artifact_id"] is not None:
            append_manifest_entry(
                artifact_id=stage["command_artifact_id"],
                artifact_type="execution-command",
                artifact_class="command",
                producer_stage_id=stage_id,
                relative=f"commands/{stage_id}.command",
                media_type="text/plain",
                artifact_format="shell-command",
                retention_key=None,
                sensitivity="public",
            )
        if stage["log_artifact_id"] is not None:
            key, artifact_type = stage_log_policy(stage["phase"])
            append_manifest_entry(
                artifact_id=stage["log_artifact_id"],
                artifact_type=artifact_type,
                artifact_class="raw-log",
                producer_stage_id=stage_id,
                relative=f"logs/{stage_id}.log",
                media_type="text/plain",
                artifact_format="plain-text",
                retention_key=key,
                sensitivity="public",
            )

    runtime_logs = (
        "runner.log",
        "runner-stderr.log",
        "evidence-collector.log",
        "evidence-collector-stderr.log",
        "evaluator.log",
        "evaluator-stderr.log",
        "worker-stdout.log",
        "worker-stderr.log",
    )
    for filename in runtime_logs:
        path = execution_dir / "logs" / filename
        if not path.is_file() or path.is_symlink():
            continue
        append_manifest_entry(
            artifact_id=f"runtime-log-{filename.removesuffix('.log')}",
            artifact_type="runtime-log",
            artifact_class="raw-log",
            producer_stage_id=None,
            relative=f"logs/{filename}",
            media_type="text/plain",
            artifact_format="plain-text",
            retention_key="keep-run-log",
            sensitivity="unknown",
        )

    manifest = {
        "schema_version": 1,
        "manifest_kind": "final",
        "execution_id": execution_id,
        "finalized_at": finalized_at,
        "artifacts": manifest_entries,
    }
    try:
        protocol.validate_document("artifact-manifest", manifest)
    except protocol.ProtocolValidationError as exc:
        raise RuntimeProtocolError(f"invalid Artifact inventory: {exc}") from exc
    return manifest


def _finish_artifact_cleanup(execution_dir, transaction):
    """Apply a saved deletion plan; missing files mean an earlier deletion,
    changed files mean corruption, never permission to rebuild or erase them.
    """
    execution = load_document(execution_dir / 'execution.yaml', 'execution')
    for key in ('execution_id', 'configuration_sha256'):
        if execution[key] != transaction[key]:
            raise RuntimeProtocolError('Artifact cleanup identity mismatch')
    if execution['status'] not in ('completed', 'failed', 'cancelled'):
        raise RuntimeProtocolError('Cleanup requires a terminal Execution')
    feedback = execution['feedback']
    if execution['status'] != 'cancelled' and feedback is None:
        raise RuntimeProtocolError('Cleanup requires published Operation Feedback')
    if feedback is not None and sha256_file(execution_dir / feedback['path']) != feedback['sha256']:
        raise RuntimeProtocolError('Cleanup Feedback hash mismatch')
    current_artifacts = [{key: value for key, value in row.items() if key != 'retained'}
                         for row in execution['produces_artifacts']]
    finalized_artifacts = transaction['produces_artifacts']
    if current_artifacts != [{key: value for key, value in row.items() if key != 'retained'}
                             for row in finalized_artifacts]:
        raise RuntimeProtocolError('Produced Artifact identity changed during cleanup')
    manifest = transaction['manifest']
    if manifest is not None:
        try:
            protocol.validate_evidence_bundle(execution_dir / 'evidence', artifact_manifest=manifest)
        except protocol.ProtocolValidationError as exc:
            raise RuntimeProtocolError(f'refusing invalid final Evidence bundle: {exc}') from exc
        _publish_immutable_document(execution_dir / 'evidence/artifacts.yaml', manifest, 'artifact-manifest')
    for item in transaction['delete']:
        require_relative_path('Artifact cleanup path', item['path'])
        path = execution_dir / item['path']
        if not path.resolve().is_relative_to(execution_dir.resolve()) or path.is_symlink():
            raise RuntimeProtocolError('Unsafe Artifact cleanup path')
        if path.exists():
            if not path.is_file() or sha256_file(path) != item['sha256']:
                raise RuntimeProtocolError('Artifact changed before retention cleanup')
            path.unlink()
    staged = execution_dir / 'evidence/reports'
    if manifest is not None and staged.is_dir():
        if staged.is_symlink():
            raise RuntimeProtocolError('Symbolic staged reports directory')
        shutil.rmtree(staged)
    if manifest is not None:
        execution['artifact_manifest'] = {'path': 'evidence/artifacts.yaml',
            'sha256': sha256_file(execution_dir / 'evidence/artifacts.yaml')}
    execution['produces_artifacts'] = finalized_artifacts
    atomic_write_yaml(execution_dir / 'execution.yaml', execution, 'execution')
    audit = {'schema_version': 1, 'execution_id': execution['execution_id'],
             'finalized_at': transaction['finalized_at'], **transaction['result']}
    path = execution_dir / 'artifact-retention.yaml'
    if path.exists() and path.read_bytes() != dump_yaml(audit):
        raise RuntimeProtocolError('Artifact retention audit already differs')
    if not path.exists():
        atomic_write_bytes(path, dump_yaml(audit))
    durable_process.write(execution_dir / '.state/artifact-finalization-done.json', transaction['result'])
    return transaction['result']


def finalize_execution_artifacts(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_id: str,
) -> dict[str, list[str]]:
    """Apply retention and publish the final normalized Artifact authority."""

    record = resolve_record(work_id, record_id, workspaces_root)
    with file_lock(record.record_lock):
        execution_dir, execution = _find_execution(record, execution_id)
        if execution["status"] not in {"completed", "failed", "cancelled"}:
            raise RuntimeProtocolError("Artifact finalization requires a terminal Execution")
        events = _run_events(record, execution["eda_run_id"])
        if events[-1]["event"] not in {"completed", "failed", "cancelled"}:
            raise RuntimeProtocolError("Artifact finalization requires a terminal EDA Run")
        if events[-1]["event"] == "completed":
            scope = record.record_dir / events[-1]["scope_feedback_path"]
            if sha256_file(scope) != events[-1]["scope_feedback_sha256"]:
                raise RuntimeProtocolError("Cleanup Scope Feedback hash mismatch")
        pending = execution_dir / ".state/artifact-finalization.json"
        done = execution_dir / ".state/artifact-finalization-done.json"
        if done.exists():
            return durable_process.read(done)
        if pending.exists():
            return _finish_artifact_cleanup(execution_dir, durable_process.read(pending))
        retention_path = record.record_dir / events[0]["retention_policy_path"]
        if sha256_file(retention_path) != events[0]["retention_policy_sha256"]:
            raise RuntimeProtocolError("EDA Run retention policy hash mismatch")
        raw_policy = load_document(retention_path, "retention-policy")["policy"]
        try:
            policy = protocol.resolve_retention_policy(raw_policy)
        except protocol.ProtocolValidationError as exc:
            raise RuntimeProtocolError(f"invalid effective retention policy: {exc}") from exc
        commit = durable_process.read(execution_dir / ".state/terminal-commit.json")
        for key in ("work_id", "record_id", "eda_run_id", "execution_id", "configuration_sha256", "produces_artifacts"):
            if commit["execution"][key] != execution[key]:
                raise RuntimeProtocolError("Artifact commit differs from terminal Execution")

        normalized_evidence = (execution_dir / "evidence" / "identity.yaml").is_file()
        try:
            stages = (
                protocol.validate_stage_table(execution_dir / "evidence" / "stages.tsv")
                if normalized_evidence
                else []
            )
        except protocol.ProtocolValidationError as exc:
            raise RuntimeProtocolError(
                f"invalid normalized Stage Evidence during Artifact finalization: {exc}"
            ) from exc
        consumers: dict[str, set[str]] = {}
        for consumer_path in (record.record_dir / "executions").glob("*/*/execution.yaml"):
            try:
                consumer = load_document(consumer_path, "execution")
            except RuntimeProtocolError:
                continue
            for consumed in consumer["consumes_artifacts"]:
                if consumed["producer_execution_id"] == execution_id:
                    consumers.setdefault(consumed["artifact_id"], set()).add(
                        consumer["execution_id"]
                    )

        manifest = _build_execution_artifact_inventory(
            execution_dir, execution_id, execution["produces_artifacts"], commit["artifact_attributes"],
            stages=stages, policy=policy, consumers=consumers,
        )
        removed = [row for row in manifest["artifacts"] if row["retention_state"] == "deleted"]
        retained = {row["artifact_id"] for row in manifest["artifacts"] if row["retention_state"] == "retained"}
        result = {"removed": sorted(row["artifact_id"] for row in removed), "retained": sorted(retained)}
        transaction = {
            "execution_id": execution_id,
            "configuration_sha256": execution["configuration_sha256"],
            "manifest": manifest if normalized_evidence else None,
            "result": result,
            "finalized_at": manifest["finalized_at"],
            "produces_artifacts": [{**row, "retained": row["artifact_id"] in retained}
                                   for row in execution["produces_artifacts"]],
            "delete": [{"path": row["path"], "sha256": row["sha256"]} for row in removed],
        }
        durable_process.write(execution_dir / '.state/artifact-finalization.json', transaction)
        return _finish_artifact_cleanup(execution_dir, transaction)


def cancel_execution(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_id: str,
) -> None:
    record = resolve_record(work_id, record_id, workspaces_root)
    verify_candidate(record)
    with file_lock(record.record_lock):
        execution_dir, document = _find_execution(record, execution_id)
        _require_active_eda_run(record, document["eda_run_id"])
        with file_lock(execution_dir / ".state" / "execution.lock"):
            execution_dir, document = _find_execution(record, execution_id)
            if document["status"] not in {"queued", "running"}:
                raise RuntimeProtocolError("only a queued or running Execution can be cancelled")
            _commit_execution(record, execution_dir, document, status='cancelled', failure_kind=None)


def candidate_diff_feedback(record: RecordContext, include: bool) -> tuple[dict[str, Any], str | None]:
    """Copy the existing candidate diff into a presentation, not Evidence.

    Diff availability is independent of the Task verdict. Never dereference
    links or silently truncate text. Oversized presentations are unavailable;
    generated partial diffs explicitly preserve omission notices.
    """
    if type(include) is not bool:
        raise RuntimeProtocolError("include_candidate_diff must be Boolean")
    if not include:
        return {"status": "excluded", "source_sha256": None}, None
    if record.metadata["parent_record_id"] is None:
        return {"status": "not-applicable", "source_sha256": None}, "Not applicable: root Record has no parent."
    path = record.record_dir
    for part in Path(record.metadata["candidate_diff_path"]).parts:
        path = path / part
        if path.is_symlink():
            return {"status": "unavailable", "source_sha256": None}, "Unavailable: candidate diff is symbolic."
    if not path.is_file() or not stat.S_ISREG(path.stat().st_mode):
        return {"status": "unavailable", "source_sha256": None}, "Unavailable: candidate diff is missing or non-regular."
    with path.open('rb') as stream:
        content = stream.read(budgets.DIFF_OUTPUT_BYTES + 1)
    if len(content) > budgets.DIFF_OUTPUT_BYTES:
        return {"status": "unavailable", "source_sha256": None}, "Unavailable: candidate diff exceeds presentation budget."
    if not content:
        return {"status": "unavailable", "source_sha256": None}, "Unavailable: candidate diff file is empty."
    status = 'partial' if record.metadata['candidate_diff_status'] == 'partial' else 'available'
    return {"status": status, "source_sha256": sha256_bytes(content)}, content.decode("utf-8", errors="replace")


def undispatched_executions(record: RecordContext, eda_run_id: str, *, terminal: bool = False) -> dict[str, str]:
    """Prove that this run has no dispatched (or ambiguous orphan) Execution.

    Only queued directories, or our pre-start terminal failures during recovery,
    are allowed. This is not a test of whether a remote worker happens to reply.
    """
    rows = _run_events(record, eda_run_id)
    created = {row['operation']: row['execution_id'] for row in rows if row['event'] == 'execution-created'}
    found = {}
    for path in (record.record_dir / 'executions').glob('*/*/execution.yaml'):
        document = load_document(path, 'execution')
        if document['eda_run_id'] != eda_run_id:
            continue
        directory, execution = _find_execution(record, document['execution_id'])
        if (directory != path.parent or execution['work_id'] != record.workspace.work_id
                or execution['record_id'] != record.record_id
                or execution['operation'] in found):
            raise RuntimeProtocolError('Ambiguous startup Execution identity')
        found[execution['operation']] = execution['execution_id']
        allowed = execution['status'] == 'queued' or (terminal and execution['status'] == 'failed'
                                                    and execution['failure_kind'] == 'infrastructure_error')
        if (not allowed or execution['started_at'] is not None or execution.get('environment_resolution') is not None
                or execution['produces_artifacts'] or execution['consumes_artifacts']):
            raise RuntimeProtocolError('Cannot turn a dispatched Execution into a startup failure')
        for relative in ('execution-environment.yaml', 'evidence/stages.tsv', 'evidence/environment-preflight.yaml',
                         '.state/worker-job', '.state/worker-recovery-job', '.state/phases', '.state/worker-initialized.json'):
            entry = directory / relative
            if entry.exists() or entry.is_symlink():
                raise RuntimeProtocolError('Startup failure contradicts existing tool/environment evidence')
        worktree = directory / 'worktree'
        if worktree.is_symlink() or (worktree.exists() and any(worktree.iterdir())):
            raise RuntimeProtocolError('Startup failure contradicts a materialized worktree')
    if found != created:
        raise RuntimeProtocolError('Startup failure has unreconciled Execution directories')
    return created


def load_startup_failure(record: RecordContext, eda_run_id: str, reference=None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Read the existing private startup receipt; no environment/tool invocation."""
    plan, event = _load_resolved_plan(record, eda_run_id)
    relative = f'executions/.state/{eda_run_id}/startup-failure.json'
    path = _owned_output_file(record.record_dir, relative, 'startup failure')
    if path.stat().st_size > 2 * 1024 * 1024:
        raise RuntimeProtocolError('Oversized startup failure receipt')
    evidence = {'path': relative, 'sha256': sha256_file(path)}
    document = durable_process.read(path)
    expected = {key: record.metadata[key] for key in ('work_id', 'record_id', 'candidate_state_sha256')}
    expected.update(eda_run_id=eda_run_id, resolved_plan_sha256=event['resolved_plan_sha256'])
    if (document.get('schema_version') != 1 or any(document.get(key) != value for key, value in expected.items())
            or document.get('created_executions') != undispatched_executions(record, eda_run_id, terminal=True)
            or document.get('configurations') != [{'operation': node['operation'],
                **{key: node['configuration'][key] for key in ('id', 'sha256')}} for node in plan['nodes']]):
        raise RuntimeProtocolError('Startup failure identity/Plan/Execution binding mismatch')
    summary = {key: document[key] for key in ('phase', 'exception_type', 'errno')}
    summary['evidence'] = evidence
    validator = protocol._schema_validator('scope-feedback').evolve(
        schema={'$ref': 'https://veriloggym.org/protocol/schemas/common.schema.json#/$defs/startupFailure'})
    if not validator.is_valid(summary) or reference is not None and reference != summary:
        raise RuntimeProtocolError('Startup failure summary/hash mismatch')
    return document, summary


def _commit_scope_feedback(record, eda_run_id, feedback, event):
    rows = _run_events(record, eda_run_id)
    event['event_seq'] = len(rows) + 1
    event['timestamp'] = max(event['timestamp'], rows[-1]['timestamp'])
    path = record.record_dir / 'executions/.state' / eda_run_id / 'scope-commit.json'
    transaction = {'feedback': feedback, 'event': event}
    if path.exists():
        saved = durable_process.read(path)
        # Reconnecting never recomputes publication timestamps or text.
        if saved['feedback'] != feedback:
            raise RuntimeProtocolError('Scope has a different terminal commit')
        transaction = saved
    else:
        durable_process.write(path, transaction)
    _apply_scope_commit(record, transaction)


def _apply_scope_commit(record, transaction):
    feedback, event = transaction['feedback'], transaction['event']
    protocol.validate_document('scope-feedback', feedback)
    protocol.validate_document('eda-run-event', event)
    eda_run_id = event['eda_run_id']
    if (feedback['eda_run_id'] != eda_run_id or feedback['work_id'] != record.workspace.work_id
            or feedback['record_id'] != record.record_id
            or event['scope_feedback_sha256'] != sha256_bytes(dump_yaml(feedback))):
        raise RuntimeProtocolError('Scope commit identity/hash mismatch')
    if event['scope_feedback_path'] != f'feedback/{eda_run_id}.yaml':
        raise RuntimeProtocolError('Unexpected Scope commit path')
    if 'startup_failure' in feedback:
        load_startup_failure(record, eda_run_id, feedback['startup_failure'])
    _publish_immutable_document(record.record_dir / event['scope_feedback_path'], feedback, 'scope-feedback')
    rows = _run_events(record, eda_run_id)
    if rows[-1]['status'] not in ('completed', 'failed', 'cancelled'):
        _append_event(record, event)
    elif rows[-1] != event:
        raise RuntimeProtocolError('Terminal Scope event differs from commit')


def reconcile_eda_run(record: RecordContext, eda_run_id: str) -> None:
    """Repair saved publication under the Record lock; never start a run/tool.

    Recover orphan creation and write-ahead Execution/Scope commits. Recovery
    consumes saved facts; scheduling owns the decision to start queued work.
    """
    verify_candidate(record)
    with file_lock(record.record_lock):
        plan, request = _load_resolved_plan(record, eda_run_id)
        rows = _run_events(record, eda_run_id)
        by_operation = {row['operation']: row['execution_id'] for row in rows if row['event'] in protocol.EXECUTION_BIND_EVENTS}
        for path in sorted((record.record_dir / 'executions').glob('*/*/execution.yaml')):
            document = load_document(path, 'execution')
            if document['eda_run_id'] != eda_run_id:
                continue
            operation, execution_id = document['operation'], document['execution_id']
            if operation not in request['expected_operations']:
                raise RuntimeProtocolError('Orphan Execution is outside the requested scope')
            execution_dir, checked = _find_execution(record, execution_id)
            if execution_dir != path.parent or document['work_id'] != record.workspace.work_id or document['record_id'] != record.record_id:
                raise RuntimeProtocolError('Orphan Execution identity mismatch')
            node = next(node for node in plan['nodes'] if node['operation'] == operation)
            config = load_document(execution_dir / checked['resolved_configuration_path'], 'resolved-configuration')
            if config['source_configuration'] != node['configuration']:
                raise RuntimeProtocolError('Orphan Execution Configuration mismatch')
            if operation not in by_operation:
                _append_event(record, _base_event(eda_run_id, 'execution-created', 'running',
                    execution_id=execution_id, operation=operation))
                by_operation[operation] = execution_id
            elif by_operation[operation] != execution_id:
                raise RuntimeProtocolError('Multiple Executions claim the same run Operation')
            commit = execution_dir / '.state/terminal-commit.json'
            if commit.exists():
                _apply_execution_commit(record, execution_dir, durable_process.read(commit))
            elif document['status'] in ('completed', 'failed', 'cancelled'):
                raise RuntimeProtocolError('Terminal Execution has no saved terminal commit')
        commit = record.record_dir / 'executions/.state' / eda_run_id / 'scope-commit.json'
        if commit.exists():
            _apply_scope_commit(record, durable_process.read(commit))


def complete_eda_run(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    eda_run_id: str,
    score: float,
    text: str | None,
    scope_failure_kind: str | None = None,
    *,
    include_candidate_diff: bool = False,
    startup_failure: dict[str, Any] | None = None,
) -> str:
    if scope_failure_kind not in {None, "infrastructure_error"}:
        raise RuntimeProtocolError("Scope failure kind must be infrastructure_error")
    if scope_failure_kind == "infrastructure_error" and score != 0:
        raise RuntimeProtocolError("Scope Infrastructure failure score must be 0")
    record = resolve_record(work_id, record_id, workspaces_root)
    with file_lock(record.record_lock):
        try:
            score_policy.validate(score, record.workspace.metadata)
        except ValueError as exc:
            raise RuntimeProtocolError(str(exc)) from exc
        verify_candidate(record)
        rows = _run_events(record, eda_run_id)
        if rows[-1]["status"] in {"completed", "failed", "cancelled"}:
            raise RuntimeProtocolError("EDA Run is already terminal")
        request = rows[0]
        created = {
            row["operation"]: row["execution_id"]
            for row in rows
            if row["event"] in protocol.EXECUTION_BIND_EVENTS
        }
        terminal = {
            row["execution_id"]
            for row in rows
            if row["event"] in protocol.EXECUTION_TERMINAL_EVENTS
        }
        expected = request["expected_operations"] or []
        if startup_failure is not None:
            if scope_failure_kind != 'infrastructure_error' or score != 0:
                raise RuntimeProtocolError('Startup failure requires infrastructure zero')
            load_startup_failure(record, eda_run_id, startup_failure)
        if ((startup_failure is None and set(created) != set(expected))
                or set(created.values()) != terminal):
            raise RuntimeProtocolError(
                "EDA Run cannot complete before every expected Execution is terminal"
            )
        operation_rows: list[dict[str, Any]] = []
        texts: list[str] = []
        failure_kinds: list[str] = []
        for operation in expected:
            if operation not in created:  # Only the verified startup path permits this.
                continue
            execution_id = created[operation]
            execution_dir, execution = _find_execution(record, execution_id)
            if execution["status"] not in {"completed", "failed"}:
                raise RuntimeProtocolError(f"Execution is not terminal: {execution_id}")
            feedback_ref = execution["feedback"]
            if feedback_ref is None:
                raise RuntimeProtocolError(f"Execution has no Feedback: {execution_id}")
            feedback_path = execution_dir / feedback_ref["path"]
            feedback = load_document(feedback_path, "operation-feedback", expected_sha256=feedback_ref["sha256"])
            if feedback["failure_kind"] is not None:
                failure_kinds.append(feedback["failure_kind"])
            texts.append(f"[{operation}]\n{feedback['text']}")
            operation_rows.append(
                {
                    "operation": operation,
                    "execution_id": execution_id,
                    "score": feedback["score"],
                    "path": str(feedback_path.relative_to(record.record_dir)),
                    "sha256": feedback_ref["sha256"],
                }
            )
        if scope_failure_kind == "infrastructure_error" or "infrastructure_error" in failure_kinds:
            failure_kind: str | None = "infrastructure_error"
            if score != 0:
                raise RuntimeProtocolError(
                    "Scope Feedback score must be 0 after Infrastructure failure"
                )
        elif "dependency_failure" in failure_kinds:
            failure_kind = "dependency_failure"
        elif "candidate_failure" in failure_kinds:
            failure_kind = "candidate_failure"
        else:
            failure_kind = None
        diff_metadata, diff_text = candidate_diff_feedback(record, include_candidate_diff)
        combined_text = text or "\n\n".join(texts)
        # A custom aggregate summary must not erase the explanation of an
        # underlying failure. Copy the needed text before log retention runs.
        if failure_kind is not None:
            for stage_text in texts:
                if stage_text.split('\n', 1)[1] not in combined_text:
                    combined_text += '\n\n' + stage_text
        if diff_text is not None:
            combined_text += "\n\n[candidate-diff]\n" + diff_text
        feedback_document = {
            "schema_version": 1,
            "feedback_kind": "scope",
            "instance_id": record.workspace.instance_id,
            "definition_sha256": record.workspace.definition_sha256,
            "work_id": work_id,
            "record_id": record_id,
            "eda_run_id": eda_run_id,
            "eda_run_status": "completed",
            "eda_scope": expected,
            "score": score,
            **score_policy.fields(record.workspace.metadata),
            "text": combined_text,
            "feedback_options": {"include_candidate_diff": include_candidate_diff},
            "candidate_diff": diff_metadata,
            "failure_kind": failure_kind,
            "operation_feedback": operation_rows,
            **({'startup_failure': startup_failure} if startup_failure is not None else {}),
            "created_at": utc_now(),
        }
        feedback_relative = f"feedback/{eda_run_id}.yaml"
        feedback_hash = sha256_bytes(dump_yaml(feedback_document))
        _commit_scope_feedback(record, eda_run_id,
            feedback_document, _base_event(
                eda_run_id,
                "completed",
                "completed",
                failure_kind=(
                    "infrastructure_error"
                    if failure_kind == "infrastructure_error"
                    else None
                ),
                feedback_path=feedback_relative,
                feedback_hash=feedback_hash,
            ))
        return feedback_relative


def fail_eda_run(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    eda_run_id: str,
) -> None:
    record = resolve_record(work_id, record_id, workspaces_root)
    with file_lock(record.record_lock):
        rows = _run_events(record, eda_run_id)
        if rows[-1]["status"] in {"completed", "failed", "cancelled"}:
            raise RuntimeProtocolError("EDA Run is already terminal")
        _append_event(
            record,
            _base_event(
                eda_run_id,
                "failed",
                "failed",
                failure_kind="infrastructure_error",
            ),
        )


def cancel_eda_run(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    eda_run_id: str,
) -> None:
    record = resolve_record(work_id, record_id, workspaces_root)
    if _run_events(record, eda_run_id)[-1]["status"] in {"completed", "failed", "cancelled"}:
        raise RuntimeProtocolError("EDA Run is already terminal")
    # Signal supervised probes/workers before waiting for lifecycle locks.
    # The direct CLI and the durable owner use the same Run cancellation file.
    from veriloggym._runtime import durable_process
    control = record.record_dir / "executions/.state" / eda_run_id
    control.mkdir(parents=True, exist_ok=True)
    durable_process.write(control / "cancel.json", {"requested_at": utc_now()})
    reconcile_eda_run(record, eda_run_id)
    with file_lock(record.record_lock):
        rows = _run_events(record, eda_run_id)
        if rows[-1]["status"] in {"completed", "failed", "cancelled"}:
            raise RuntimeProtocolError("EDA Run is already terminal")
        terminal_ids = {
            row["execution_id"]
            for row in rows
            if row["event"] in protocol.EXECUTION_TERMINAL_EVENTS
        }
        created = [
            row
            for row in rows
            if row["event"] == "execution-created"
            and row["execution_id"] not in terminal_ids
        ]
        for row in created:
            execution_dir, document = _find_execution(record, row["execution_id"])
            with file_lock(execution_dir / ".state" / "execution.lock"):
                execution_dir, document = _find_execution(record, row["execution_id"])
                if document["status"] not in {"queued", "running"}:
                    raise RuntimeProtocolError(
                        f"non-terminal event disagrees with Execution {document['execution_id']}"
                    )
                _commit_execution(record, execution_dir, document, status='cancelled', failure_kind=None)
        _append_event(record, _base_event(eda_run_id, "cancelled", "cancelled"))


def query_eda_run(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    eda_run_id: str,
) -> dict[str, Any]:
    record = resolve_record(work_id, record_id, workspaces_root)
    return _query_eda_run(record, eda_run_id)


def _query_eda_run(record: RecordContext, eda_run_id: str) -> dict[str, Any]:
    """Read fresh Run state using the caller's just-verified Record identity.

    Only internal callers in the same validation boundary use this projection;
    public queries and later lifecycle/recovery calls resolve independently.
    """
    rows = _run_events(record, eda_run_id)
    resolved_plan, request = _load_resolved_plan(record, eda_run_id)
    all_events = _event_rows(record.record_dir / 'executions/runs.tsv')
    producers = {row['execution_id']: row['eda_run_id'] for row in all_events
                 if row['event'] == 'execution-created'}
    created = {
        row["operation"]: row["execution_id"]
        for row in rows
        if row["event"] in protocol.EXECUTION_BIND_EVENTS
    }
    terminal_ids = {
        row["execution_id"]
        for row in rows
        if row["event"] in protocol.EXECUTION_TERMINAL_EVENTS
    }
    execution_by_operation: dict[str, dict[str, Any]] = {}
    executions: list[dict[str, Any]] = []
    expected = request["expected_operations"] or []
    for operation in expected:
        execution_id = created.get(operation)
        if execution_id is None:
            continue
        try:
            execution_dir, execution = _find_execution(record, execution_id)
            path = str(execution_dir.relative_to(record.record_dir))
            file_status = execution["status"]
            execution_by_operation[operation] = execution
        except RuntimeProtocolError:
            path = f"executions/{operation}/{execution_id}"
            file_status = "missing"
        else:
            if execution['eda_run_id'] != producers[execution_id] or execution['operation'] != operation:
                raise RuntimeProtocolError('Execution disagrees with its producing Run')
        executions.append(
            {
                "operation": operation,
                "execution_id": execution_id,
                "path": path,
                "status": file_status,
                "terminal_event": execution_id in terminal_ids,
                "source_eda_run_id": producers[execution_id],
                "reused": producers[execution_id] != eda_run_id,
            }
        )
    operation_by_node = {
        node["node_id"]: node["operation"] for node in resolved_plan["nodes"]
    }
    nodes: list[dict[str, Any]] = []
    for node in resolved_plan["nodes"]:
        operation = node["operation"]
        execution_id = created.get(operation)
        execution = execution_by_operation.get(operation)
        dependencies = [operation_by_node[node_id] for node_id in node["depends_on"]]
        blocked_by = [
            dependency
            for dependency in dependencies
            if dependency not in execution_by_operation
            or execution_by_operation[dependency]["status"] not in {"completed", "failed", "cancelled"}
            or ((execution_by_operation[dependency]["status"] != "completed"
                 or execution_by_operation[dependency]["failure_kind"] is not None)
                and not any(edge["upstream"] == dependency and edge["downstream"] == operation
                            and edge["condition"] == "after"
                            for edge in dependency_overrides.resolved_edges(resolved_plan)))
        ]
        if execution_id is None:
            scheduling_state = ("not-dispatched" if rows[-1]['status'] in {'completed', 'failed', 'cancelled'} else "planned")
        elif execution is None:
            scheduling_state = "missing-directory"
        elif execution["status"] in {"completed", "failed", "cancelled"}:
            scheduling_state = "terminal"
        else:
            scheduling_state = execution["status"]
        nodes.append(
            {
                "node_id": node["node_id"],
                "operation": operation,
                "depends_on": dependencies,
                "execution_id": execution_id,
                "scheduling_state": scheduling_state,
                "ready": rows[-1]['status'] not in {'completed', 'failed', 'cancelled'}
                         and not blocked_by and scheduling_state in {"planned", "queued"},
                "blocked_by": blocked_by,
            }
        )
    # "Orphan" means no Execution-created event anywhere in this Record.  A
    # valid Execution belonging to an earlier/later EDA Run is unrelated to the
    # current query, but it is not orphaned.
    known_dirs = {
        f"executions/{row['operation']}/{row['execution_id']}"
        for row in all_events
        if row["event"] == "execution-created"
    }
    orphan_directories = sorted(
        str(path.parent.relative_to(record.record_dir))
        for path in (record.record_dir / "executions").glob("*/*/execution.yaml")
        if str(path.parent.relative_to(record.record_dir)) not in known_dirs
    )
    return {
        "eda_run_id": eda_run_id,
        "status": rows[-1]["status"],
        "last_event": rows[-1]["event"],
        "requested_scope": request["requested_scope"],
        "expected_operations": expected,
        **({"dependency_override": resolved_plan["dependency_override"]} if "dependency_override" in resolved_plan else {}),
        **({"configuration_dependencies": resolved_plan["configuration_dependencies"]} if "configuration_dependencies" in resolved_plan else {}),
        "resolved_plan": {
            "path": request["resolved_plan_path"],
            "sha256": request["resolved_plan_sha256"],
        },
        "created_operations": [operation for operation in expected
                               if operation in created and producers[created[operation]] == eda_run_id],
        "reused_operations": [operation for operation in expected
                              if operation in created and producers[created[operation]] != eda_run_id],
        "missing_operations": [operation for operation in expected if operation not in created],
        "queued_operations": [
            operation
            for operation in expected
            if execution_by_operation.get(operation, {}).get("status") == "queued"
        ],
        "running_operations": [
            operation
            for operation in expected
            if execution_by_operation.get(operation, {}).get("status") == "running"
        ],
        "terminal_operations": [
            operation
            for operation in expected
            if execution_by_operation.get(operation, {}).get("status")
            in {"completed", "failed", "cancelled"}
        ],
        "nodes": nodes,
        "executions": executions,
        "orphan_execution_directories": orphan_directories,
        "event_count": len(rows),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    init_workspace = subparsers.add_parser("initialize-workspace")
    init_workspace.add_argument("design")
    init_workspace.add_argument("subdesign")
    init_workspace.add_argument("task")
    init_workspace.add_argument("instance")
    init_workspace.add_argument(
        "--workspaces-root", type=Path, default=REPO_ROOT / "workspaces"
    )
    init_workspace.add_argument("--work-id")
    init_workspace.add_argument("--retention", action="append", default=[])

    init_record = subparsers.add_parser("initialize-record")
    init_record.add_argument("work_id")
    init_record.add_argument(
        "--workspaces-root", type=Path, default=REPO_ROOT / "workspaces"
    )
    init_record.add_argument("--parent")
    init_record.add_argument("--trajectory-id")
    init_record.add_argument("--new-trajectory", action="store_true")
    init_record.add_argument("--generation-group-id")
    init_record.add_argument("--generation-index", type=int)
    init_record.add_argument("--record-id")
    init_record.add_argument("--no-inherit-candidate", action="store_true")

    def add_record_target(command: argparse.ArgumentParser) -> None:
        command.add_argument("work_id")
        command.add_argument("record_id")
        command.add_argument("--workspaces-root", type=Path, default=REPO_ROOT / "workspaces")

    seal = subparsers.add_parser("seal")
    add_record_target(seal)
    seal.add_argument("--wait", action="store_true")

    verify = subparsers.add_parser("verify-record")
    add_record_target(verify)

    edit = subparsers.add_parser("edit")
    add_record_target(edit)
    edit.add_argument("edit_command", nargs=argparse.REMAINDER)

    request = subparsers.add_parser("request-eda-run")
    add_record_target(request)
    request.add_argument("--scope")
    request.add_argument(
        "--configuration",
        action="append",
        default=[],
        metavar="OPERATION=CONFIGURATION_ID",
    )
    request.add_argument(
        "--custom-configuration",
        action="append",
        default=[],
        metavar="OPERATION=PATH",
    )
    request.add_argument("--eda-run-id")
    request.add_argument("--retention", action="append", default=[])

    prepare = subparsers.add_parser("prepare-eda-run")
    add_record_target(prepare)
    prepare.add_argument("--scope")
    prepare.add_argument(
        "--configuration",
        action="append",
        default=[],
        metavar="OPERATION=CONFIGURATION_ID",
    )
    prepare.add_argument(
        "--custom-configuration",
        action="append",
        default=[],
        metavar="OPERATION=PATH",
    )
    prepare.add_argument("--eda-run-id")
    prepare.add_argument("--retention", action="append", default=[])

    start_run = subparsers.add_parser("start-eda-run")
    add_record_target(start_run)
    start_run.add_argument("eda_run_id")

    create = subparsers.add_parser("create-execution")
    add_record_target(create)
    create.add_argument("eda_run_id")
    create.add_argument("operation", choices=OPERATION_ORDER)
    create.add_argument("--execution-id")

    start = subparsers.add_parser("start-execution")
    add_record_target(start)
    start.add_argument("execution_id")

    finish = subparsers.add_parser("finish-execution")
    add_record_target(finish)
    finish.add_argument("execution_id")
    finish.add_argument("--status", choices=("completed", "failed"), required=True)
    finish.add_argument(
        "--failure-kind",
        choices=("candidate_failure", "dependency_failure", "infrastructure_error"),
    )
    finish.add_argument("--score", type=float, required=True)
    finish.add_argument("--text", required=True)

    cancel_execution_parser = subparsers.add_parser("cancel-execution")
    add_record_target(cancel_execution_parser)
    cancel_execution_parser.add_argument("execution_id")

    complete = subparsers.add_parser("complete-eda-run")
    add_record_target(complete)
    complete.add_argument("eda_run_id")
    complete.add_argument("--score", type=float, required=True)
    complete.add_argument("--text")
    complete.add_argument(
        "--scope-failure-kind", choices=("infrastructure_error",)
    )

    fail = subparsers.add_parser("fail-eda-run")
    add_record_target(fail)
    fail.add_argument("eda_run_id")

    cancel_run = subparsers.add_parser("cancel-eda-run")
    add_record_target(cancel_run)
    cancel_run.add_argument("eda_run_id")

    query = subparsers.add_parser("query-eda-run")
    add_record_target(query)
    query.add_argument("eda_run_id")

    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    try:
        if arguments.command == "initialize-workspace":
            print(
                initialize_workspace(
                    arguments.design,
                    arguments.subdesign,
                    arguments.task,
                    arguments.instance,
                    arguments.workspaces_root,
                    arguments.work_id,
                    arguments.retention,
                )
            )
        elif arguments.command == "initialize-record":
            print(
                initialize_record(
                    arguments.work_id,
                    arguments.workspaces_root,
                    parent_record_id=arguments.parent,
                    requested_trajectory_id=arguments.trajectory_id,
                    new_trajectory=arguments.new_trajectory,
                    generation_group_id=arguments.generation_group_id,
                    generation_index=arguments.generation_index,
                    requested_record_id=arguments.record_id,
                    inherit_candidate=not arguments.no_inherit_candidate,
                )
            )
        elif arguments.command == "seal":
            print(
                seal_record(
                    arguments.work_id,
                    arguments.record_id,
                    arguments.workspaces_root,
                    blocking=arguments.wait,
                )
            )
        elif arguments.command == "verify-record":
            record = resolve_record(
                arguments.work_id, arguments.record_id, arguments.workspaces_root
            )
            print(verify_candidate(record))
        elif arguments.command == "edit":
            command = arguments.edit_command
            if command and command[0] == "--":
                command = command[1:]
            return managed_edit(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                command,
            )
        elif arguments.command == "request-eda-run":
            print(
                request_eda_run(
                    arguments.work_id,
                    arguments.record_id,
                    arguments.workspaces_root,
                    arguments.scope,
                    arguments.retention,
                    arguments.eda_run_id,
                    evaluation_plan.ConfigurationSelection.from_cli(
                        arguments.configuration, arguments.custom_configuration, repo_root=REPO_ROOT),
                )
            )
        elif arguments.command == "prepare-eda-run":
            print(
                json.dumps(
                    prepare_eda_run(
                        arguments.work_id,
                        arguments.record_id,
                        arguments.workspaces_root,
                        arguments.scope,
                        arguments.retention,
                        arguments.eda_run_id,
                        evaluation_plan.ConfigurationSelection.from_cli(
                            arguments.configuration, arguments.custom_configuration, repo_root=REPO_ROOT),
                    ),
                    ensure_ascii=False,
                    sort_keys=True,
                )
            )
        elif arguments.command == "start-eda-run":
            start_eda_run(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.eda_run_id,
            )
        elif arguments.command == "create-execution":
            print(
                create_execution(
                    arguments.work_id,
                    arguments.record_id,
                    arguments.workspaces_root,
                    arguments.eda_run_id,
                    arguments.operation,
                    arguments.execution_id,
                )
            )
        elif arguments.command == "start-execution":
            start_execution(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.execution_id,
            )
        elif arguments.command == "finish-execution":
            finish_execution(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.execution_id,
                arguments.status,
                arguments.failure_kind,
                arguments.score,
                arguments.text,
            )
        elif arguments.command == "cancel-execution":
            cancel_execution(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.execution_id,
            )
        elif arguments.command == "complete-eda-run":
            print(
                complete_eda_run(
                    arguments.work_id,
                    arguments.record_id,
                    arguments.workspaces_root,
                    arguments.eda_run_id,
                    arguments.score,
                    arguments.text,
                    arguments.scope_failure_kind,
                )
            )
        elif arguments.command == "fail-eda-run":
            fail_eda_run(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.eda_run_id,
            )
        elif arguments.command == "cancel-eda-run":
            cancel_eda_run(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.eda_run_id,
            )
        elif arguments.command == "query-eda-run":
            print(
                json.dumps(
                    query_eda_run(
                        arguments.work_id,
                        arguments.record_id,
                        arguments.workspaces_root,
                        arguments.eda_run_id,
                    ),
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:  # pragma: no cover - argparse guards this branch
            raise RuntimeProtocolError(f"unknown command: {arguments.command}")
    except (RuntimeProtocolError, protocol.ProtocolValidationError,
            project_paths.ProjectPathError, OSError) as exc:
        print(f"runtime error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
