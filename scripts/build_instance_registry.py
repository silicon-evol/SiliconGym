#!/usr/bin/env python3
"""Validate Instance definitions and build the byte-stable public Registry."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import sys
from pathlib import Path
from typing import Iterable

SCRIPTS_DIR = Path(__file__).resolve().parent
from veriloggym._runtime import project_paths
from veriloggym._runtime.file_io import atomic_write_bytes as _atomic_write
from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym.registry import REGISTRY_HEADER
from veriloggym._runtime.instance_definition import (
    RegistryEntry, RegistryError, _build_entry, _repo_relative, definition_manifest_diff,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = project_paths.data_root(REPO_ROOT)
DEFAULT_REGISTRY_DIR = DATA_ROOT / "registry"


def _validate_unique_entries(entries: Iterable[RegistryEntry]) -> None:
    by_exact: dict[str, RegistryEntry] = {}
    by_casefold: dict[str, RegistryEntry] = {}
    for entry in entries:
        if entry.instance_id in by_exact:
            raise RegistryError(f"duplicate Instance ID: {entry.instance_id}")
        folded = entry.instance_id.casefold()
        if folded in by_casefold:
            raise RegistryError(
                "case-fold Instance ID collision: "
                f"{by_casefold[folded].instance_id} and {entry.instance_id}"
            )
        by_exact[entry.instance_id] = entry
        by_casefold[folded] = entry


def build_registry(root: Path = REPO_ROOT) -> tuple[bytes, dict[str, bytes]]:
    root = root.resolve()
    physical_data_root = project_paths.data_root(root)
    instance_directories = sorted(
        path
        for path in physical_data_root.glob(
            "designs/*/subdesigns/*/tasks/*/instances/*"
        )
        if path.is_dir()
    )
    if not instance_directories:
        raise RegistryError("no Instance directories were found")
    missing = [path for path in instance_directories if not (path / "instance.yaml").is_file()]
    if missing:
        rendered = ", ".join(_repo_relative(root, path) for path in missing)
        raise RegistryError(f"Instance directories missing instance.yaml: {rendered}")

    entries = [_build_entry(root, path / "instance.yaml") for path in instance_directories]
    _validate_unique_entries(entries)

    ordered = sorted(entries, key=lambda entry: entry.instance_id)
    lines = ["\t".join(REGISTRY_HEADER)]
    for entry in ordered:
        lines.append(
            "\t".join(
                (
                    "1",
                    entry.instance_id,
                    entry.definition_sha256,
                    entry.directory,
                    "true" if entry.complete else "false",
                    ",".join(entry.types),
                    ",".join(entry.capabilities),
                    ",".join(entry.default_eda_scope),
                )
            )
        )
    registry_bytes = ("\n".join(lines) + "\n").encode("utf-8")
    definitions = {
        f"{entry.instance_id}.tsv": entry.definition_manifest for entry in ordered
    }
    return registry_bytes, definitions


def write_registry(output_dir: Path, registry: bytes, definitions: dict[str, bytes]) -> None:
    definitions_dir = output_dir / "definitions"
    definitions_dir.mkdir(parents=True, exist_ok=True)
    expected = set(definitions)
    for existing in definitions_dir.glob("*.tsv"):
        if existing.name not in expected:
            existing.unlink()
    for name, data in definitions.items():
        _atomic_write(definitions_dir / name, data)
    _atomic_write(output_dir / "instances.tsv", registry)


def check_registry(output_dir: Path, registry: bytes, definitions: dict[str, bytes]) -> None:
    registry_path = output_dir / "instances.tsv"
    definitions_dir = output_dir / "definitions"
    actual_names = {path.name for path in definitions_dir.glob("*.tsv")}
    if actual_names != set(definitions):
        raise RegistryError("Registry definition manifest set is stale")
    for name, expected in definitions.items():
        path = definitions_dir / name
        if path.read_bytes() != expected:
            explanation = definition_manifest_diff(path.read_bytes(), expected)
            raise RegistryError(
                f"Registry definition manifest is stale: {path}\n{explanation}"
            )
    if not registry_path.is_file() or registry_path.read_bytes() != registry:
        raise RegistryError(f"Registry index is missing or stale: {registry_path}")



def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="validate that checked-in Registry output exactly matches current definitions",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_REGISTRY_DIR,
        help="Registry output directory (default: %(default)s)",
    )
    parser.add_argument("--quiet", action="store_true", help="suppress success output")
    arguments = parser.parse_args(argv)
    output_dir = arguments.output_dir
    try:
        output_dir = project_paths.resolve_user_path(output_dir, repo_root=REPO_ROOT)
        registry, definitions = build_registry(REPO_ROOT)
        if arguments.check:
            check_registry(output_dir, registry, definitions)
            action = "checked"
        else:
            write_registry(output_dir, registry, definitions)
            action = "wrote"
    except (RegistryError, PROTOCOL.ProtocolValidationError,
            project_paths.ProjectPathError, OSError) as exc:
        print(f"instance Registry error: {exc}", file=sys.stderr)
        return 2
    if not arguments.quiet:
        complete_count = sum(
            1
            for line in registry.decode("utf-8").splitlines()[1:]
            if line.split("\t")[4] == "true"
        )
        print(
            f"{action} {len(definitions)} Instances ({complete_count} complete): "
            f"{output_dir / 'instances.tsv'}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
