"""Explicit, content-pinned Configuration inheritance without directory discovery.

Old complete documents keep their bytes and behavior. Inherited caller inputs
freeze the entire small source chain, so later edits to a parent cannot change
subsequent rounds of one Gym request. No model-side or executable YAML hooks.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import copy
import hashlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from veriloggym._runtime import project_paths
from veriloggym._runtime import validate_protocol_schema as protocol

MAX_LAYERS = 16
MAX_SOURCE_BYTES = 1024 * 1024
MAX_FROZEN_BYTES = 8 * MAX_SOURCE_BYTES
MERGED_FIELDS = frozenset({"parameters", "environment", "retention", "evaluation_policy"})


class ConfigurationError(ValueError):
    pass


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical(document: dict) -> bytes:
    # Keep the pre-inheritance Runtime serialization byte-identical for flat
    # caller configurations (including its line-wrap width).
    return yaml.safe_dump(document, sort_keys=False, allow_unicode=True,
                          default_flow_style=False, width=100).encode("utf-8")


def _parse(text: str) -> dict:
    try:
        document = protocol._parse_text(text)
    except yaml.YAMLError as exc:
        raise ConfigurationError(f"invalid Configuration YAML: {exc}") from exc
    if not isinstance(document, dict):
        raise ConfigurationError("Configuration must be a mapping")
    return document


def _pointer(parent: str, name: str) -> str:
    return parent + "/" + name.replace("~", "~0").replace("/", "~1")


def _leaves(value: Any, pointer: str):
    if isinstance(value, dict) and value:
        for key, child in value.items():
            yield from _leaves(child, _pointer(pointer, key))
    else:
        yield pointer


def _assign(target: dict, key: str, value: Any, pointer: str, index: int,
            origins: dict[str, int], *, recursive: bool):
    old = target.get(key)
    if recursive and isinstance(old, dict) and isinstance(value, dict):
        if value:
            origins.pop(pointer, None)
        for name, child in value.items():
            _assign(old, name, child, _pointer(pointer, name), index, origins, recursive=True)
        return
    target[key] = copy.deepcopy(value)
    for existing in tuple(origins):
        if existing == pointer or existing.startswith(pointer + "/"):
            del origins[existing]
    origins.update({leaf: index for leaf in _leaves(value, pointer)})


def configuration_owner(path: str) -> tuple[str, ...] | None:
    """Recognize hierarchy Configurations and explicitly shared data packs."""
    parts = tuple(path.split("/"))
    if len(parts) >= 4 and parts[0] == 'shared' and parts[2] == 'configurations':
        return parts[:2]
    if len(parts) < 4 or parts[0] != "designs":
        return None
    for length in (2, 4, 6, 8):
        if len(parts) <= length + 1 or parts[length] != "configurations":
            continue
        if length >= 4 and parts[2] != "subdesigns":
            continue
        if length >= 6 and parts[4] != "tasks":
            continue
        if length >= 8 and parts[6] != "instances":
            continue
        return parts[:length]
    return None


def _check_parent(child_path: str, parent_path: str):
    parent = configuration_owner(parent_path)
    child = configuration_owner(child_path)
    if parent is None:
        raise ConfigurationError("extends must reference a published hierarchy configurations/ file")
    if parent[0] != 'shared' and child is not None and child[:len(parent)] != parent:
        raise ConfigurationError("Configuration parent must be in the same or an ancestor hierarchy, not a descendant or sibling branch")


def _merge_sources(sources: list[dict]) -> tuple[dict, dict[str, int]]:
    if not 1 <= len(sources) <= MAX_LAYERS:
        raise ConfigurationError("Configuration inheritance exceeds its bounded layer count")
    merged: dict[str, Any] = {}
    origins: dict[str, int] = {}
    seen: set[str] = set()
    previous = None
    for index, layer in enumerate(sources):
        reference, text = layer["reference"], layer["text"]
        data = text.encode("utf-8")
        if len(data) > MAX_SOURCE_BYTES or digest(data) != reference["sha256"]:
            raise ConfigurationError("Configuration source snapshot hash/size mismatch")
        protocol._validate_relative_path(reference["path"], "Configuration source path")
        if reference["path"] in seen:
            raise ConfigurationError("Configuration inheritance cycle")
        seen.add(reference["path"])
        document = _parse(text)
        protocol.validate_document("configuration", document)
        if document["configuration_id"] != reference["id"]:
            raise ConfigurationError("Configuration source ID mismatch")
        if index == 0:
            if "extends" in document:
                raise ConfigurationError("Configuration base is missing from frozen inheritance")
        else:
            if document.get("extends") != previous:
                raise ConfigurationError("Configuration parent reference disagrees with frozen source chain")
            _check_parent(reference["path"], previous["path"])
            if document["operation"] != merged["operation"]:
                raise ConfigurationError("Configuration cannot inherit across Operations")
        for key, value in document.items():
            if key != "extends":
                _assign(merged, key, value, _pointer("", key), index, origins,
                        recursive=key in MERGED_FIELDS)
        # Every layer resolves to a valid complete configuration; null is a value,
        # not an instruction to delete a required field or an integrity contract.
        protocol.validate_document("configuration", merged)
        previous = reference
    return merged, dict(sorted(origins.items()))


def validate_inheritance(metadata: dict) -> dict:
    """Rebuild from exact saved source bytes; no live filesystem access."""
    configuration, origins = _merge_sources(metadata["sources"])
    if origins != metadata["field_sources"]:
        raise ConfigurationError("Configuration field provenance disagrees with source layers")
    return configuration


def validate_bundle(document: dict) -> dict:
    effective = validate_inheritance(document["inheritance"])
    if effective != document["configuration"]:
        raise ConfigurationError("Frozen Configuration differs from the merged source layers")
    return effective


@dataclass(frozen=True)
class Resolution:
    document: dict
    sources: list[dict]
    field_sources: dict[str, int]
    paths: tuple[Path, ...] = ()

    @property
    def inherited(self) -> bool:
        return len(self.sources) > 1

    @property
    def metadata(self) -> dict:
        return {"sources": copy.deepcopy(self.sources), "field_sources": dict(self.field_sources)}

    def frozen_bytes(self) -> bytes:
        if not self.inherited:
            data = canonical(self.document)
        else:
            data = canonical({"schema_version": 1, "configuration": self.document, "inheritance": self.metadata})
        if len(data) > MAX_FROZEN_BYTES:
            raise ConfigurationError("Frozen Configuration exceeds 8 MiB")
        return data


def resolve(path: Path, *, repo_root: Path, reference: dict | None = None,
            caller: bool = False) -> Resolution:
    """Resolve registered sources, or read/freeze one trusted caller input.

    Parent references always use logical project paths. Caller files may be
    elsewhere but are represented by a fixed local alias, never a host path.
    Only caller inputs accept internal bundles produced by the Runtime facade.
    """
    sources, paths, visiting = [], [], set()

    def visit(current: Path, expected: dict | None, *, root: bool):
        physical = current.resolve()
        if physical in visiting:
            raise ConfigurationError("Configuration inheritance cycle")
        if len(visiting) >= MAX_LAYERS:
            raise ConfigurationError("Configuration inheritance exceeds 16 layers")
        if current.is_symlink() or not current.is_file():
            raise ConfigurationError("Configuration source must be a regular non-symlink file")
        if not (caller and root):
            allowed = repo_root.resolve()
            if physical != allowed and allowed not in physical.parents:
                raise ConfigurationError("Configuration source escapes the project")
            cursor = current
            while cursor != allowed and allowed in cursor.parents:
                if cursor.is_symlink():
                    raise ConfigurationError("Configuration source has a symbolic directory")
                cursor = cursor.parent
        # Internal frozen bundles contain several bounded source documents.
        limit = MAX_FROZEN_BYTES if caller and root else MAX_SOURCE_BYTES
        if current.stat().st_size > limit:
            raise ConfigurationError("Configuration input exceeds its bounded size limit")
        data = current.read_bytes()
        if expected is not None and digest(data) != expected["sha256"]:
            raise ConfigurationError(f"Configuration hash mismatch: {expected['path']}")
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ConfigurationError("Configuration source must be UTF-8") from exc
        document = _parse(text)
        if caller and root and "configuration" in document and "inheritance" in document:
            protocol.validate_document("configuration-bundle", document)
            effective = document["configuration"]
            if expected is not None and expected["id"] != effective["configuration_id"]:
                raise ConfigurationError("Frozen Configuration reference ID mismatch")
            return Resolution(effective, document["inheritance"]["sources"], document["inheritance"]["field_sources"])
        protocol.validate_document("configuration", document)
        identity = expected or {
            "id": document["configuration_id"],
            "path": "caller-configuration.yaml" if caller and root else project_paths.logical_path(current, repo_root=repo_root),
            "sha256": digest(data),
        }
        if identity["id"] != document["configuration_id"]:
            raise ConfigurationError("Configuration reference ID disagrees with source")
        visiting.add(physical)
        if "extends" in document:
            parent = document["extends"]
            _check_parent(identity["path"], parent["path"])
            visit(project_paths.resolve_logical_path(parent["path"], repo_root=repo_root), parent, root=False)
        sources.append({"reference": dict(identity), "text": text})
        paths.append(current)
        visiting.remove(physical)
        return None

    try:
        frozen = visit(Path(path), reference, root=True)
        if frozen is not None:
            return frozen
        document, origins = _merge_sources(sources)
        return Resolution(document, sources, origins, tuple(paths))
    except (OSError, protocol.ProtocolValidationError, project_paths.ProjectPathError) as exc:
        raise ConfigurationError(str(exc)) from exc


@dataclass(frozen=True)
class FrozenConfiguration:
    """Validated, self-contained bytes shared by all rounds of one request.

    Documents returned to consumers are copies. Neither a source file edit nor
    a consumer mutating its view can change the bytes later saved in a Record.
    """

    data: bytes
    configuration_id: str = field(init=False)
    operation: str = field(init=False)
    _document: dict = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        if not isinstance(self.data, bytes) or len(self.data) > MAX_FROZEN_BYTES:
            raise ConfigurationError("Frozen Configuration must be bytes of at most 8 MiB")
        try:
            document = _parse(self.data.decode("utf-8"))
            if "configuration" in document and "inheritance" in document:
                protocol.validate_document("configuration-bundle", document)
                effective = document["configuration"]
            else:
                protocol.validate_document("configuration", document)
                if "extends" in document:
                    raise ConfigurationError("Frozen Configuration must include its parent source chain")
                effective = document
        except (UnicodeDecodeError, protocol.ProtocolValidationError) as exc:
            raise ConfigurationError(str(exc)) from exc
        object.__setattr__(self, "configuration_id", effective["configuration_id"])
        object.__setattr__(self, "operation", effective["operation"])
        object.__setattr__(self, "_document", copy.deepcopy(effective))

    @property
    def document(self) -> dict:
        return copy.deepcopy(self._document)

    @classmethod
    def from_path(cls, path: str | Path, *, repo_root: Path) -> FrozenConfiguration:
        if not isinstance(path, (str, Path)) or not str(path) or "\x00" in str(path):
            raise ConfigurationError("Custom Configuration path must be a nonempty str or Path")
        resolution = resolve(Path(path).expanduser(), repo_root=repo_root, caller=True)
        return cls(resolution.frozen_bytes())

    def reference(self, eda_run_id: str) -> dict[str, str]:
        return {"id": self.configuration_id,
                "path": f"executions/plans/{eda_run_id}/custom-configurations/{self.operation}.yaml",
                "sha256": digest(self.data)}
