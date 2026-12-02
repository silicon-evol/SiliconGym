"""Read the Instance Registry independently of Dataset policy and runtime state."""
from __future__ import annotations

import csv
import io
from functools import lru_cache
from dataclasses import dataclass
from pathlib import Path
import re

from veriloggym._runtime import project_paths
from .contracts import ProtocolValidationError, validate_instance_id

DEFAULT_REGISTRY_PATH = project_paths.data_root() / "registry" / "instances.tsv"
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

class RegistryReadError(ValueError):
    """A malformed or unavailable Instance Registry."""


REGISTRY_HEADER = (
    "registry_format_version",
    "instance_id",
    "definition_sha256",
    "directory",
    "complete",
    "types",
    "capabilities",
    "default_eda_scope",
)


@dataclass(frozen=True)
class RegistryInstance:
    instance_id: str
    definition_sha256: str
    directory: str
    complete: bool
    types: tuple[str, ...]
    capabilities: tuple[str, ...]
    default_eda_scope: tuple[str, ...]
    design: str
    subdesign: str

    @property
    def subdesign_key(self) -> tuple[str, str]:
        return (self.design, self.subdesign)


def _safe_csv_set(value: str, label: str) -> tuple[str, ...]:
    if value == "":
        return ()
    values = tuple(value.split(","))
    if "" in values:
        raise RegistryReadError(f"Registry {label} contains an empty item")
    if len(values) != len(set(values)):
        raise RegistryReadError(f"Registry {label} contains duplicate items")
    return values


def _parse_registry_directory(value: str) -> tuple[str, str]:
    if "\\" in value or value.startswith("/"):
        raise RegistryReadError(f"Registry directory is not a safe relative path: {value}")
    parts = value.split("/")
    if (
        len(parts) != 8
        or parts[0] != "designs"
        or parts[2] != "subdesigns"
        or parts[4] != "tasks"
        or parts[6] != "instances"
        or any(part in {"", ".", ".."} for part in parts)
    ):
        raise RegistryReadError(f"Registry directory is not a canonical Instance path: {value}")
    return parts[1], parts[3]


def load_registry(path: Path = DEFAULT_REGISTRY_PATH) -> dict[str, RegistryInstance]:
    if path.is_symlink() or not path.is_file():
        raise RegistryReadError(
            f"Instance Registry does not exist: {path}. Prepare a local data pack "
            "and its Registry first; the source release contains no Instance data."
        )
    # Key the parser cache by current contents, never by path or timestamps.
    # Entries are frozen; copy the mapping so callers cannot poison the cache.
    with path.open(encoding="utf-8", newline="") as stream:
        return dict(_parse_registry(stream.read()))


@lru_cache(maxsize=4)
def _parse_registry(text: str) -> dict[str, RegistryInstance]:
    instances: dict[str, RegistryInstance] = {}
    casefold_ids: dict[str, str] = {}
    reader = csv.reader(io.StringIO(text, newline=""), delimiter="\t")
    if tuple(next(reader, ())) != REGISTRY_HEADER:
        raise RegistryReadError(
            "Instance Registry header mismatch; expected: " + "\t".join(REGISTRY_HEADER)
        )
    for line_number, row in enumerate(reader, start=2):
        if not row:
            continue
        if len(row) != len(REGISTRY_HEADER):
            raise RegistryReadError(f"Instance Registry line {line_number} has missing or extra columns")
        version, instance_id, definition_sha256, directory, complete, types, capabilities, default_scope = row
        if version != "1":
            raise RegistryReadError(
                f"Instance Registry line {line_number} requires format version 1"
            )
        try:
            validate_instance_id(instance_id)
        except ProtocolValidationError as exc:
            raise RegistryReadError(
                f"Instance Registry line {line_number} has invalid ID: {exc}"
            ) from exc
        if instance_id in instances:
            raise RegistryReadError(f"Instance Registry contains duplicate ID: {instance_id}")
        folded = instance_id.casefold()
        if folded in casefold_ids:
            raise RegistryReadError(
                "Instance Registry contains a case-fold ID collision: "
                f"{casefold_ids[folded]} and {instance_id}"
            )
        if SHA256_RE.fullmatch(definition_sha256) is None:
            raise RegistryReadError(
                f"Instance Registry line {line_number} has invalid definition_sha256"
            )
        if complete not in {"true", "false"}:
            raise RegistryReadError(
                f"Instance Registry line {line_number} has invalid complete value"
            )
        design, subdesign = _parse_registry_directory(directory)
        entry = RegistryInstance(
            instance_id=instance_id,
            definition_sha256=definition_sha256,
            directory=directory,
            complete=complete == "true",
            types=_safe_csv_set(types, "types"),
            capabilities=_safe_csv_set(capabilities, "capabilities"),
            default_eda_scope=_safe_csv_set(default_scope, "default_eda_scope"),
            design=design,
            subdesign=subdesign,
        )
        instances[instance_id] = entry
        casefold_ids[folded] = instance_id
    if not instances:
        raise RegistryReadError("Instance Registry contains no entries")
    return instances
