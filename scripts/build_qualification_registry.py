#!/usr/bin/env python3
"""Validate Qualification results and build their byte-stable admission index."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import sys
from pathlib import Path

from veriloggym._runtime import project_paths
from veriloggym._runtime.file_io import atomic_write_bytes as _atomic_write
from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym.registry import load_registry, RegistryReadError
from veriloggym.qualifications import (
    FACET_NAMES, QUALIFICATION_HEADER, QualificationError, read_result,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = project_paths.data_root(REPO_ROOT)
DEFAULT_INSTANCE_REGISTRY = DATA_ROOT / "registry" / "instances.tsv"
DEFAULT_QUALIFICATION_DIR = DATA_ROOT / "registry" / "qualifications"
RESULTS_SUBDIRECTORY = "results"
INDEX_NAME = "index.tsv"


def build_index(
    root: Path = REPO_ROOT,
    *,
    instance_registry: Path | None = None,
    qualification_dir: Path | None = None,
) -> bytes:
    root = root.resolve()
    data = project_paths.data_root(root)
    instance_registry = instance_registry or data / "registry" / "instances.tsv"
    qualification_dir = qualification_dir or data / "registry" / "qualifications"
    instances = load_registry(instance_registry)
    results_dir = qualification_dir / RESULTS_SUBDIRECTORY
    paths = sorted(results_dir.glob("*.yaml")) if results_dir.is_dir() else []
    entries = []
    for path in paths:
        if path.is_symlink():
            raise QualificationError(f"Qualification result is not a regular non-symlink file: {path}")
        serialized = project_paths.logical_path(path, repo_root=root)
        entry, _ = read_result(root, serialized, instances)
        entries.append(entry)

    exact: set[str] = set()
    folded: dict[str, str] = {}
    for entry in entries:
        if entry.qualification_id in exact:
            raise QualificationError(
                f"duplicate Qualification ID: {entry.qualification_id}"
            )
        casefolded = entry.qualification_id.casefold()
        if casefolded in folded:
            raise QualificationError(
                "case-fold Qualification ID collision: "
                f"{folded[casefolded]} and {entry.qualification_id}"
            )
        exact.add(entry.qualification_id)
        folded[casefolded] = entry.qualification_id

    lines = ["\t".join(QUALIFICATION_HEADER)]
    for entry in sorted(entries, key=lambda item: item.qualification_id):
        fields = (
            "1",
            entry.qualification_id,
            entry.instance_id,
            entry.definition_sha256,
            ",".join(entry.eda_scope),
            *(entry.facets[name] for name in FACET_NAMES),
            entry.result_path,
            entry.result_sha256,
            entry.stale_reason or "-",
        )
        if any(any(character in value for character in ("\t", "\r", "\n")) for value in fields):
            raise QualificationError(
                f"Qualification index field is not TSV-safe: {entry.qualification_id}"
            )
        lines.append("\t".join(fields))
    return ("\n".join(lines) + "\n").encode("utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--instance-registry", type=Path, default=DEFAULT_INSTANCE_REGISTRY)
    parser.add_argument("--qualification-dir", type=Path, default=DEFAULT_QUALIFICATION_DIR)
    parser.add_argument("--quiet", action="store_true")
    arguments = parser.parse_args(argv)
    instance_registry = arguments.instance_registry
    qualification_dir = arguments.qualification_dir
    if not instance_registry.is_absolute():
        instance_registry = project_paths.resolve_user_path(
            instance_registry, repo_root=REPO_ROOT
        )
    if not qualification_dir.is_absolute():
        qualification_dir = project_paths.resolve_user_path(
            qualification_dir, repo_root=REPO_ROOT
        )
    try:
        data = build_index(
            REPO_ROOT,
            instance_registry=instance_registry,
            qualification_dir=qualification_dir,
        )
        output = qualification_dir / INDEX_NAME
        if arguments.check:
            if not output.is_file() or output.read_bytes() != data:
                raise QualificationError(
                    f"Qualification index is missing or stale: {output}"
                )
            action = "checked"
        else:
            _atomic_write(output, data)
            action = "wrote"
    except (QualificationError, RegistryReadError, PROTOCOL.ProtocolValidationError, project_paths.ProjectPathError, OSError) as exc:
        print(f"Qualification Registry error: {exc}", file=sys.stderr)
        return 2
    if not arguments.quiet:
        count = max(0, len(data.decode("utf-8").splitlines()) - 1)
        print(f"{action} {count} Qualification results: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
