"""Optional, local-only HF view. No Hub, model, Record, or EDA calls here.

The resolved YAML remains authoritative. Only the declared task statement is
inlined; source mounts, answers, oracles, configurations and logs are excluded.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import re
import stat
from pathlib import Path
from typing import Any, TYPE_CHECKING

from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from . import dataset_registry
from veriloggym._runtime import project_paths
from veriloggym._runtime import instance_definition
from veriloggym._runtime.file_io import atomic_write_bytes, sha256_file
from .types import GymError

if TYPE_CHECKING:
    from .dataset import VerilogGymDataset

SPLITS = ("train", "test", "validation")
STATEMENT_MAX_BYTES = 1024 * 1024


def _hf():
    try:
        hf = importlib.import_module("datasets")
    except ImportError as exc:
        raise GymError('HF support is optional; install it with `python3 -m pip install -e ".[hf]"`') from exc
    if not all(hasattr(hf, name) for name in ("Dataset", "DatasetDict", "Features", "Value", "List")):
        raise GymError('incompatible datasets library; reinstall with `python3 -m pip install -e ".[hf]"`')
    return hf


def _features(hf):
    def text():
        return hf.Value("string")

    return hf.Features({
        "schema_version": hf.Value("int64"), "id": text(), "definition_sha256": text(),
        "types": hf.List(text()), "design": text(), "subdesign": text(), "task": text(),
        "problem_statement": text(),
        "agent_files": hf.List({"id": text(), "path": text(), "sha256": text(), "size_bytes": hf.Value("int64")}),
        "candidate_files": hf.List({"path": text(), "role": text(), "required": hf.Value("bool")}),
    })


def _local_path(value: str | Path) -> Path:
    if "://" in str(value) or "\x00" in str(value):
        raise GymError("HF bridge accepts local paths only")
    path = Path(os.path.abspath(value))
    for component in (*reversed(path.parents), path):
        if component.is_symlink():
            raise GymError(f"symbolic HF path is not allowed: {component}")
    return path


def _file(root: Path, relative: str) -> Path:
    PROTOCOL._validate_relative_path(relative, "HF file reference")
    path = _local_path(root / relative)
    if not path.is_relative_to(root) or not path.exists() or not stat.S_ISREG(path.lstat().st_mode):
        raise GymError(f"missing or non-regular HF file: {relative}")
    return path


def _bytes(root: Path, relative: str, expected: str | None = None) -> bytes:
    content = _file(root, relative).read_bytes()
    if expected is not None and hashlib.sha256(content).hexdigest() != expected:
        raise GymError(f"HF file hash mismatch: {relative}")
    return content


def _source_bytes(dataset: VerilogGymDataset) -> bytes:
    content = _bytes(dataset.path.parent, dataset.path.name, dataset.sha256)
    # Bind both the original bytes and the object's document, including custom
    # in-memory mutation of internal state; never relabel a different Dataset.
    if len(content) > 8 * 1024 * 1024:
        raise GymError(f"protocol document exceeds 8 MiB: {dataset.path}")
    if PROTOCOL._parse_text(content.decode("utf-8"), dataset.path.suffix.lower() == ".json") != dataset.document:
        raise GymError("resolved Dataset changed after loading")
    return content


def _public_projection(dataset: VerilogGymDataset) -> tuple[bytes, dict[str, list[dict[str, Any]]]]:
    content = _source_bytes(dataset)
    registry = dataset_registry.DatasetRegistry(
        dataset._registry.root, dataset._registry.registry_path, dataset._registry.qualification_index_path)
    document = dataset.document
    dataset_registry.validate_resolved_dataset(document, registry)
    result = {}
    for split in SPLITS:
        if split not in document["splits"]:
            continue
        rows = []
        for member in document["splits"][split]:
            entry = registry.instances[member["id"]]
            instance_dir = project_paths.resolve_logical_path(entry.directory, repo_root=registry.root)
            # Check the actual selected definition closure, not only a stale TSV
            # row or cached capability decision. Never publish that closure.
            fresh = instance_definition._build_entry(registry.root, instance_dir / "instance.yaml")
            if fresh.definition_sha256 != member["definition_sha256"]:
                raise GymError(f"current Instance definition is stale: {entry.instance_id}")
            manifest = fresh.instance
            files, statement = [], None
            prefix = f"{entry.directory}/agent-files/"
            for reference in manifest["agent_files"]:
                # The initial public profile has no generic host/source export.
                if not reference["path"].startswith(prefix):
                    raise GymError(f"public agent file must be within this Instance's agent-files: {reference['id']}")
                relative = reference["path"][len(prefix):]
                path = _file(instance_dir / "agent-files", relative)
                digest = sha256_file(path)
                if digest != reference["sha256"]:
                    raise GymError(f"declared public file changed: {reference['id']}")
                size = path.stat().st_size
                files.append({"id": reference["id"], "path": relative, "sha256": digest, "size_bytes": size})
                if reference["id"] == "task-statement" and path.suffix.lower() in {".md", ".txt"} and size <= STATEMENT_MAX_BYTES:
                    statement = _bytes(instance_dir / "agent-files", relative, digest).decode("utf-8")
            row = {
                "schema_version": 1, "id": member["id"], "definition_sha256": member["definition_sha256"],
                "types": sorted(entry.types), "design": entry.design, "subdesign": entry.subdesign,
                "task": entry.directory.split("/")[5], "problem_statement": statement,
                "agent_files": sorted(files, key=lambda item: (item["path"], item["id"])),
                "candidate_files": [{"path": item["candidate_path"], "role": item["role"], "required": item["required"]}
                                    for item in manifest["candidate_contract"]["files"]],
            }
            PROTOCOL.validate_document("public-instance", row)
            rows.append(row)
        result[split] = rows
    return content, result


def _as_hf(rows):
    hf = _hf()
    features = _features(hf)
    return hf.DatasetDict({split: hf.Dataset.from_list(members, features=features) for split, members in rows.items()})


def to_hf(dataset: VerilogGymDataset):
    """Create an in-memory DatasetDict; no records, caches, network or EDA."""
    _hf()  # Fast actionable error if the optional dependency is absent.
    _, rows = _public_projection(dataset)
    return _as_hf(rows)


def validate_hf(dataset: VerilogGymDataset, view) -> dict[str, Any]:
    """Resolve an entire HF view against current definitions and split membership.

    Row order may change, but members, fields and content may not. HF operations
    do not implicitly change the resolved Dataset's sampling or EDA Scope.
    """
    hf = _hf()
    _, expected = _public_projection(dataset)
    if not isinstance(view, hf.DatasetDict) or set(view) != set(expected):
        raise GymError("HF view must be a DatasetDict with the exact resolved splits")
    features = _features(hf)
    for split, members in expected.items():
        table = view[split]
        if not isinstance(table, hf.Dataset) or table.features != features:
            raise GymError(f"HF column/type mismatch for split {split}")
        if len(table) != len(members):
            raise GymError(f"HF member count changed for split {split}")
        expected_by_id = {member["id"]: member for member in members}
        seen = set()
        # Clear arbitrary caller display transforms; only compare plain values.
        for row in table.with_format(None):
            PROTOCOL.validate_document("public-instance", row)
            identity = row["id"]
            if identity in seen:
                raise GymError(f"duplicate HF Instance in split {split}: {identity}")
            seen.add(identity)
            if identity not in expected_by_id:
                raise GymError(f"unknown or wrong-split HF Instance: {identity}")
            if row != expected_by_id[identity]:
                raise GymError(f"stale or altered HF public row: {identity}")
    return {"dataset_id": dataset.dataset_id, "dataset_sha256": dataset.sha256,
            "split_counts": {split: len(members) for split, members in expected.items()}}


def export_hf(dataset: VerilogGymDataset, directory: str | Path) -> Path:
    """Write a new local bundle; manifest published last is its completion marker."""
    _hf()
    root = _local_path(directory)
    if root.exists():
        raise GymError(f"HF export destination already exists; choose a new directory: {root}")
    content, rows = _public_projection(dataset)
    view = _as_hf(rows)
    root.mkdir(parents=True, exist_ok=False)
    # Never replace/remove a user's old export. An interrupted new export has
    # no manifest and is rejected by the importer, but remains inspectable.
    atomic_write_bytes(root / "dataset.yaml", content, mode=0o644, sync_directory=True)
    manifest = {"schema_version": 1, "profile": "task-metadata",
                "dataset": {"id": dataset.dataset_id, "path": "dataset.yaml", "sha256": dataset.sha256}, "splits": {}}
    for split, table in view.items():
        path = root / f"{split}.parquet"
        with path.open("xb") as stream:
            table.to_parquet(stream)
            stream.flush()
            os.fsync(stream.fileno())
        manifest["splits"][split] = {"path": path.name, "sha256": sha256_file(path), "row_count": len(table)}
    PROTOCOL.validate_document("hf-export", manifest)
    atomic_write_bytes(root / "manifest.json",
                      (json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode(),
                      mode=0o644, sync_directory=True)
    return root


def from_hf(directory: str | Path, dataset_class, *, expected_manifest_sha256: str | None = None,
            registry_path: str | Path | None = None, qualification_index_path: str | Path | None = None):
    """Import a local public view, re-admit it, and return the existing facade.

    There is no HF script/URL loading, source installation, or EDA execution.
    The same Dataset YAML bytes yield the same deterministic sample identity.
    """
    hf = _hf()
    import pyarrow as pa
    import pyarrow.parquet as pq

    if expected_manifest_sha256 is not None and (not isinstance(expected_manifest_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", expected_manifest_sha256) is None):
        raise GymError("expected_manifest_sha256 must be a lowercase SHA-256")
    root = _local_path(directory)
    manifest = json.loads(_bytes(root, "manifest.json", expected_manifest_sha256))
    PROTOCOL.validate_document("hf-export", manifest)
    _bytes(root, "dataset.yaml", manifest["dataset"]["sha256"])
    dataset = dataset_class(root / "dataset.yaml", registry_path=registry_path,
                            qualification_index_path=qualification_index_path)
    if dataset.dataset_id != manifest["dataset"]["id"] or dataset.sha256 != manifest["dataset"]["sha256"]:
        raise GymError("HF manifest disagrees with resolved Dataset identity")
    if set(dataset.document["splits"]) != set(manifest["splits"]):
        raise GymError("HF manifest split names disagree with resolved Dataset")
    features = _features(hf)
    view = hf.DatasetDict()
    for split, reference in manifest["splits"].items():
        if reference["path"] != f"{split}.parquet":
            raise GymError("HF split reference must use its fixed local filename")
        content = _bytes(root, reference["path"], reference["sha256"])
        # Read the checked bytes, never let an HF row/metadata choose a loader,
        # remote script, URL, image decoder, or arbitrary Features extension.
        parquet = pq.ParquetFile(pa.BufferReader(content))
        if not parquet.schema_arrow.equals(features.arrow_schema, check_metadata=False):
            raise GymError(f"HF Parquet schema mismatch for split {split}")
        count = dataset.document["split_counts"][split]
        if parquet.metadata.num_rows != count or reference["row_count"] != count:
            raise GymError(f"HF Parquet member count mismatch for split {split}")
        rows = parquet.read().replace_schema_metadata(None).to_pylist()
        view[split] = hf.Dataset.from_list(rows, features=features)
    validate_hf(dataset, view)
    return dataset
