"""Select a pinned source snapshot without equating Design with source version.

Old manifests retain the Design-root assets layout. New source versions opt in
explicitly to ``snapshots/<snapshot_id>`` beneath the same Design. Selection is
never inferred from which directories happen to exist on a deployment.
"""

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

from pathlib import Path
from typing import Any


class SnapshotPathError(ValueError):
    pass


def snapshot_directory(design_dir: Path, snapshot: dict[str, Any]) -> Path:
    if snapshot["design_id"] != design_dir.name:
        raise SnapshotPathError("Design Snapshot belongs to another Design")
    directory = snapshot.get("directory")
    if directory is None:
        return design_dir
    expected = f"snapshots/{snapshot['snapshot_id']}"
    if directory != expected or any(
        token in snapshot["snapshot_id"] for token in ("/", "\\", "\x00")
    ) or snapshot["snapshot_id"] in {".", ".."}:
        raise SnapshotPathError(
            "Design Snapshot directory must be snapshots/<snapshot_id>"
        )
    selected = design_dir / directory
    if (design_dir / "snapshots").is_symlink() or selected.is_symlink():
        raise SnapshotPathError("Design Snapshot directory must not be symbolic")
    if selected.resolve().parent != (design_dir / "snapshots").resolve():
        raise SnapshotPathError("Design Snapshot directory escapes its Design")
    return selected
