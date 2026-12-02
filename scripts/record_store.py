"""Record storage primitives shared by lifecycle writers and history readers.

No current Registry, definition builder, scheduler or environment is consulted.
Paths, immutable candidate integrity and event validation belong here; mutation
ordering, locks, admission and EDA transitions remain in protocol_runtime.
"""
from __future__ import annotations

from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import stat
from typing import Any

from veriloggym._runtime import file_io, project_paths
from veriloggym._runtime.project_paths import REPO_ROOT
from veriloggym._runtime.file_io import sha256_bytes, dump_yaml
from veriloggym.contracts import RuntimeProtocolError, require_relative_path, require_safe_id


class RecordStoreError(ValueError):
    pass


def checked_path(root: Path, relative: str, *, regular: bool = True) -> Path:
    require_relative_path("stored reference", relative)
    root = Path(root).absolute()
    for part in (*reversed(root.parents), root):
        if part.is_symlink():
            raise RecordStoreError("symbolic storage root")
    path = root
    for part in Path(relative).parts:
        path = path / part
        if path.is_symlink():
            raise RecordStoreError(f"symbolic stored reference: {relative}")
    if regular and not stat.S_ISREG(path.lstat().st_mode):
        raise RecordStoreError(f"non-regular stored reference: {relative}")
    return path


def read_document(root: Path, relative: str, kind: str) -> dict[str, Any]:
    from veriloggym._runtime import validate_protocol_schema as protocol
    return protocol.read_document(checked_path(root, relative), kind)[0]


def read_reference(root: Path, reference, kind: str) -> dict[str, Any]:
    from veriloggym._runtime import validate_protocol_schema as protocol
    return protocol.read_document(checked_path(root, reference["path"]), kind,
                                  expected_sha256=reference["sha256"])[0]


def require_identity(document, expected) -> None:
    for key, value in expected.items():
        if document.get(key) != value:
            raise RecordStoreError(f"stored document identity mismatch: {key}")


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )


def atomic_write_bytes(path: Path, data: bytes, mode: int = 0o644) -> None:
    file_io.atomic_write_bytes(path, data, mode=mode, sync_directory=True)


def atomic_write_yaml(path: Path, document: dict[str, Any], kind: str) -> str:
    from veriloggym._runtime import validate_protocol_schema as protocol
    protocol.validate_document(kind, document)
    data = dump_yaml(document)
    atomic_write_bytes(path, data)
    return sha256_bytes(data)


@dataclass(frozen=True)
class WorkspaceContext:
    workspaces_root: Path
    work_dir: Path
    metadata: dict[str, Any]
    repo_root: Path = REPO_ROOT

    @property
    def work_id(self) -> str:
        return self.metadata["work_id"]

    @property
    def instance_id(self) -> str:
        return self.metadata["instance_id"]

    @property
    def definition_sha256(self) -> str:
        return self.metadata["definition_sha256"]

    @property
    def instance_dir(self) -> Path:
        return project_paths.resolve_logical_path(
            self.metadata["instance"]["directory"], repo_root=self.repo_root
        )

    @property
    def task_dir(self) -> Path:
        return self.instance_dir.parent.parent

    @property
    def subdesign_dir(self) -> Path:
        return self.task_dir.parent.parent

    @property
    def design_dir(self) -> Path:
        return self.subdesign_dir.parent.parent

    @property
    def assets_dir(self) -> Path:
        return self.assets_manifest.parent / "assets"

    @property
    def assets_manifest(self) -> Path:
        return project_paths.resolve_logical_path(
            self.metadata["instance"]["assets_manifest_path"], repo_root=self.repo_root
        )

    @property
    def candidate_map(self) -> Path:
        return self.work_dir / '.state/candidate-map.tsv'

    @property
    def records_dir(self) -> Path:
        return self.work_dir / "records"


@dataclass(frozen=True)
class RecordContext:
    workspace: WorkspaceContext
    record_dir: Path
    metadata: dict[str, Any]

    @property
    def record_id(self) -> str:
        return self.metadata["record_id"]

    @property
    def runfiles_dir(self) -> Path:
        return self.record_dir / "runfiles"

    @property
    def record_lock(self) -> Path:
        return self.record_dir / ".state" / "record.lock"


def verify_candidate(record: RecordContext) -> str:
    from veriloggym._runtime.candidate_files import (
        _candidate_file_manifest_chunks, _candidate_state_manifest_chunks,
    )
    if record.metadata["state"] != "sealed":
        raise RuntimeProtocolError("Record must be sealed before candidate verification")
    if record.runfiles_dir.is_symlink() or not record.runfiles_dir.is_dir():
        raise RuntimeProtocolError("sealed candidate runfiles directory is missing or symbolic")
    manifest_path = record.record_dir / record.metadata["candidate_files_path"]
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise RuntimeProtocolError('candidate manifest is missing or symbolic')
    # Rebuild from the actual tree, not the supplied table: otherwise a table
    # truncated to just its header can hide existing regular candidate files.
    rebuilt_manifest = file_io.sha256_chunks(_candidate_file_manifest_chunks(record.runfiles_dir))
    if rebuilt_manifest != file_io.sha256_file(manifest_path):
        raise RuntimeProtocolError("sealed candidate regular files no longer match the manifest")
    state_path = record.record_dir / record.metadata["candidate_tree_path"]
    if state_path.is_symlink() or not state_path.is_file():
        raise RuntimeProtocolError("candidate tree manifest is missing or symbolic")
    digest = file_io.sha256_chunks(_candidate_state_manifest_chunks(record.runfiles_dir))
    if digest != file_io.sha256_file(state_path):
        raise RuntimeProtocolError("sealed candidate tree no longer matches its tree manifest")
    if digest != record.metadata["candidate_state_sha256"]:
        raise RuntimeProtocolError("sealed candidate state hash no longer matches record.yaml")
    return digest


def read_events(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    from veriloggym._runtime import validate_protocol_schema as protocol
    try:
        return protocol.validate_eda_run_log(path)
    except protocol.ProtocolValidationError as exc:
        raise RuntimeProtocolError(f"invalid EDA Run event log: {exc}") from exc


def read_record(root: Path, work_id: str, record_id: str) -> RecordContext:
    """Read stored identities without consulting current Instance definitions."""
    require_safe_id("work ID", work_id)
    require_safe_id("record ID", record_id)
    root = Path(root).resolve()
    work_dir = checked_path(root, work_id, regular=False)
    workspace = read_document(work_dir, "workspace.yaml", "workspace")
    require_identity(workspace, {"work_id": work_id})
    record_dir = checked_path(work_dir, f"records/{record_id}", regular=False)
    metadata = read_document(record_dir, "record.yaml", "record")
    require_identity(metadata, {"record_id": record_id,
        **{key: workspace[key] for key in ("work_id", "instance_id", "definition_sha256")}})
    return RecordContext(WorkspaceContext(root, work_dir, workspace), record_dir, metadata)
