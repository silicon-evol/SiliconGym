"""Load the seven-file Instance format into an execution view.

Only the new authoring schema is accepted. The joined candidate contract and
expanded Plan are computed values, never a second persisted definition. All
references remain explicit and content-pinned; importing this module performs
no filesystem writes and grants no Agent access.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import functools
import copy
import csv
import os
import re
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from veriloggym._runtime import design_snapshots
from veriloggym._runtime import configuration_resolver
from veriloggym._runtime import dependency_overrides
from veriloggym._runtime import project_paths
from veriloggym._runtime import validate_protocol_schema as protocol
from veriloggym._runtime.file_io import sha256_bytes, sha256_file
from veriloggym._runtime.definition_cache import ContentClosureCache
from veriloggym._runtime.definition_files import validate_candidate_bindings

_PLAN_CACHE = ContentClosureCache()
_INSTANCE_CACHE = ContentClosureCache(max_entries=4096)


def _cache_key(path: Path, root: Path):
    return (str(root.absolute()), str(project_paths.data_root(root).absolute()), str(path.absolute()))


class DefinitionError(ValueError):
    pass


def _checked_path(root: Path, path: Path, label: str) -> Path:
    if path.is_symlink() or not path.is_file():
        raise DefinitionError(f'{label} is not a regular file within project roots: {path}')
    try:
        project_paths.logical_path(path, repo_root=root)
    except project_paths.ProjectPathError as exc:
        raise DefinitionError(f'{label} is not a regular file within project roots: {path}') from exc
    return path


def reference_path(root: Path, reference: dict, label: str) -> Path:
    """Verify an opaque source or executable; document readers bind their bytes."""
    path = _checked_path(root, project_paths.resolve_logical_path(reference['path'], repo_root=root), label)
    if sha256_file(path) != reference['sha256']:
        raise DefinitionError(f'{label} hash mismatch: {reference["path"]}')
    return path


def _document(path: Path, kind: str, *, expected_sha256: str | None = None) -> dict:
    return protocol.read_document(path, kind, expected_sha256=expected_sha256)[0]


def _referenced(root: Path, reference: dict, kind: str, identity: str,
                paths: set[Path]) -> dict:
    path = _checked_path(root, project_paths.resolve_logical_path(reference['path'], repo_root=root), kind)
    document = _document(path, kind, expected_sha256=reference['sha256'])
    if document[identity] != reference['id']:
        raise DefinitionError(f'{kind} ID mismatch: {reference["path"]}')
    paths.add(path)
    return document


def load_plan(path: Path, *, root: Path, expected_sha256: str | None = None) -> dict:
    """Expand a Plan, binding an optional reference to the parsed source bytes."""
    plan = _plan_view(path, root=root, expected_sha256=expected_sha256)
    # Cache.resolve returns an owned result (including on cold builds).
    del plan['_configurations']
    return plan


def _plan_view(path: Path, *, root: Path, expected_sha256: str | None = None) -> dict:
    """Owned compiled inputs for a single internal definition operation."""
    path = _checked_path(root, path, 'EvaluationPlan')
    plan, digest = _PLAN_CACHE.resolve(_cache_key(path, root),
        lambda: _load_plan(path, root=root, expected_sha256=expected_sha256),
        lambda value: value[0]['_definition_paths'])
    # A warm entry carries the digest of the bytes used to build this view.
    if expected_sha256 is not None and digest != expected_sha256:
        raise DefinitionError(f'EvaluationPlan hash mismatch: {path}')
    return plan


def _scoped_resolution(function):
    """One build/check memoizes directory resolution; bytes are still verified."""
    @functools.wraps(function)
    def scoped(*args, **kwargs):
        with project_paths.resolution_scope():
            return function(*args, **kwargs)
    return scoped


@_scoped_resolution
def _load_plan(path: Path, *, root: Path, expected_sha256: str | None = None) -> tuple[dict, str]:
    plan, digest = protocol.read_document(path, 'evaluation-plan', expected_sha256=expected_sha256)
    paths: set[Path] = {path}
    policy = _referenced(root, plan['evaluation'], 'evaluation-policy', 'policy_id', paths)
    references = {ref['id']: ref for ref in plan['configurations']}
    configurations = {}
    for identity, reference in references.items():
        source = project_paths.resolve_logical_path(reference['path'], repo_root=root)
        resolution = configuration_resolver.resolve(source, repo_root=root, reference=reference)
        configurations[identity] = resolution.document
        paths.update(resolution.paths)
        paths.add(source)
    nodes = []
    for node in plan['nodes']:
        reference = references[node['configuration']]
        configuration = configurations[reference['id']]
        if node['operation'] != configuration['operation']:
            raise DefinitionError(f'Plan Operation/Configuration mismatch: {node["node_id"]}')
        nodes.append({**node, 'configuration': reference, 'depends_on': [],
                      'consumes': configuration['requires_artifacts'],
                      'produces': configuration['produces_artifacts']})
    selected = {node['operation']: configurations[node['configuration']['id']] for node in nodes}
    if nodes:
        dependency_overrides.apply_configurations(nodes, selected)
    for scope in plan['supported_scopes']:
        selected_nodes = [dict(node) for node in nodes if node['operation'] in scope]
        dependency_overrides.apply_configurations(selected_nodes, selected)
    # Private immutable filenames avoid rebuilding Path trees in owned copies.
    return ({**plan, 'nodes': nodes, 'scope_aggregator': policy['scope_aggregator'],
             'evaluation_policy': policy, '_definition_paths': tuple(sorted(map(str, paths))),
             '_configurations': configurations}, digest)


def load_instance(path: Path, *, root: Path) -> dict[str, Any]:
    instance = _instance_view(path, root=root)
    del instance['_plan']
    return instance


def _instance_view(path: Path, *, root: Path) -> dict[str, Any]:
    return _INSTANCE_CACHE.resolve(_cache_key(path, root),
        lambda: _load_instance(path, root=root), lambda value: value['_definition_paths'])


@_scoped_resolution
def _load_instance(path: Path, *, root: Path) -> dict[str, Any]:
    manifest = _document(path, 'instance')
    paths: set[Path] = {path}
    interface = _referenced(root, manifest['agent_interface'], 'agent-interface', 'interface_id', paths)
    bindings = _referenced(root, manifest['source_bindings'], 'source-bindings', 'bindings_id', paths)
    provenance = _checked_path(root, project_paths.resolve_logical_path(
        manifest['provenance']['path'], repo_root=root), 'provenance')
    _document(provenance, 'provenance', expected_sha256=manifest['provenance']['sha256'])
    paths.add(provenance)
    plan_path = project_paths.resolve_logical_path(manifest['evaluation_plan']['path'], repo_root=root)
    plan = _plan_view(plan_path, root=root, expected_sha256=manifest['evaluation_plan']['sha256'])
    if plan['plan_id'] != manifest['evaluation_plan']['id']:
        raise DefinitionError('EvaluationPlan ID mismatch')
    paths.update(map(Path, plan['_definition_paths']))
    destinations = {item['candidate_id']: item['destination_path'] for item in bindings['candidates']}
    candidates = interface['candidate']['files']
    if set(destinations) != {item['id'] for item in candidates}:
        raise DefinitionError('Agent candidate IDs and source binding IDs must match exactly')
    files = [{'candidate_path': item['path'], 'destination_path': destinations[item['id']],
              'role': item['role'], 'required': item['required']} for item in candidates]
    try:
        validate_candidate_bindings(files)
    except ValueError as exc:
        raise DefinitionError(str(exc)) from exc
    agent_paths = {item['path'] for item in interface['files']}
    oracle_paths = {item['path'] for item in bindings['hidden_oracle']}
    if agent_paths & oracle_paths:
        raise DefinitionError('Agent files and hidden oracle overlap')
    for reference in [*bindings['hidden_oracle'], *bindings['dependencies']]:
        paths.add(reference_path(root, reference, 'definition input'))
    for reference in interface['files']:
        source = reference_path(root, reference, 'Agent file')
        if not source.is_relative_to(path.parent / 'agent-files'):
            raise DefinitionError('Agent task files must belong to this Instance agent-files/')
        paths.add(source)
    for reference in bindings['dependency_manifests']:
        dependencies = _referenced(root, reference, 'definition-dependency-manifest', 'manifest_id', paths)
        for dependency in dependencies['dependencies']:
            paths.add(reference_path(root, dependency, 'definition dependency'))
    for reference in (plan['scope_aggregator'],):
        paths.add(reference_path(root, reference, 'evaluation implementation'))
    # Consumers use this joined view; no legacy-format input or reader fallback.
    return {**manifest, 'agent_interface_document': interface, 'source_bindings_document': bindings,
            'candidate_contract': {'kind': interface['candidate']['kind'], 'files': files},
            'agent_files': interface['files'], 'hidden_oracle': bindings['hidden_oracle'],
            'design_snapshot': bindings['design_snapshot'], 'configurations': plan['configurations'],
            'capabilities': [{'operation': n['operation'], 'configuration': n['configuration']} for n in plan['nodes']],
            'default_evaluation_plan': manifest['evaluation_plan'] if plan['nodes'] else None,
            'default_eda_scope': plan['default_scope'], 'score_range': plan['evaluation_policy']['score_range'],
            'evaluation_policy': plan['evaluation_policy'], '_definition_paths': tuple(sorted(map(str, paths))), '_plan': plan}


class RegistryError(ValueError):
    """A stable, user-facing Registry validation failure."""


@dataclass(frozen=True)
class RegistryEntry:
    instance_id: str
    definition_sha256: str
    directory: str
    complete: bool
    types: tuple[str, ...]
    capabilities: tuple[str, ...]
    default_eda_scope: tuple[str, ...]
    definition_manifest: bytes
    # Compiled binding facts, not additional columns or persisted authorities.
    # Runtime needs these from the SAME validated definition closure.
    design_snapshot: dict[str, Any]
    score_range: dict[str, float]
    # Operation-local compiled inputs, never serialized into public artifacts.
    _instance: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
    _root: Path | None = field(default=None, repr=False, compare=False)

    @property
    def instance(self) -> dict[str, Any]:
        # A caller may edit its view without poisoning a cached/next operation.
        return copy.deepcopy({key: value for key, value in self._instance.items() if key != '_plan'})


def _repo_relative(root: Path, path: Path) -> str:
    try:
        relative = project_paths.logical_path(path, repo_root=root)
    except project_paths.ProjectPathError as exc:
        raise RegistryError(str(exc)) from exc
    if any(character in relative for character in ("\t", "\n", "\r", "\x00")):
        raise RegistryError(f"path cannot be serialized in Registry TSV: {relative!r}")
    return relative


def _validate_segment(label: str, value: str) -> None:
    if not value or "--" in value:
        raise RegistryError(f"{label} contains reserved '--': {value!r}")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value):
        raise RegistryError(f"{label} is not a portable hierarchy segment: {value!r}")


def _derive_identity(
    root: Path, manifest_path: Path
) -> tuple[str, Path, Path, Path, Path]:
    physical_data_root = project_paths.data_root(root)
    relative = manifest_path.relative_to(physical_data_root)
    parts = relative.parts
    if (
        len(parts) != 9
        or parts[0] != "designs"
        or parts[2] != "subdesigns"
        or parts[4] != "tasks"
        or parts[6] != "instances"
        or parts[8] != "instance.yaml"
    ):
        raise RegistryError(f"noncanonical Instance manifest path: {relative.as_posix()}")
    for label, value in (
        ("design name", parts[1]),
        ("subdesign name", parts[3]),
        ("task name", parts[5]),
        ("instance name", parts[7]),
    ):
        _validate_segment(label, value)
    instance_id = (
        f"{parts[1]}--subdesigns--{parts[3]}--tasks--{parts[5]}"
        f"--instances--{parts[7]}"
    )
    instance_dir = physical_data_root.joinpath(*parts[:8])
    task_dir = physical_data_root.joinpath(*parts[:6])
    subdesign_dir = physical_data_root.joinpath(*parts[:4])
    design_dir = physical_data_root.joinpath(*parts[:2])
    return instance_id, instance_dir, task_dir, subdesign_dir, design_dir


def _safe_reference_path(root: Path, reference: dict[str, Any], label: str) -> Path:
    serialized = reference["path"]
    try:
        candidate = project_paths.resolve_logical_path(serialized, repo_root=root)
    except project_paths.ProjectPathError as exc:
        raise RegistryError(f"invalid {label} path: {serialized}") from exc
    if candidate.is_symlink() or not candidate.is_file():
        raise RegistryError(f"{label} is not a regular non-symlink file: {serialized}")
    resolved = project_paths._resolve(candidate)
    allowed_roots = (project_paths._resolve(root), project_paths.data_root(root))
    if not any(
        resolved == allowed or allowed in resolved.parents for allowed in allowed_roots
    ):
        raise RegistryError(f"{label} escapes project roots: {serialized}")
    actual = sha256_file(candidate)
    if actual != reference["sha256"]:
        raise RegistryError(
            f"{label} hash mismatch for {serialized}: expected {reference['sha256']}, "
            f"found {actual}"
        )
    return candidate





def _validate_snapshot(
    root: Path, design_dir: Path, manifest: dict[str, Any]
) -> set[Path]:
    if manifest["design_snapshot"]["design_id"] != design_dir.name:
        raise RegistryError(
            f"design_snapshot.design_id does not match {design_dir.name}: "
            f"{manifest['design_snapshot']['design_id']}"
        )
    try:
        snapshot_dir = design_snapshots.snapshot_directory(
            design_dir, manifest["design_snapshot"]
        )
    except design_snapshots.SnapshotPathError as exc:
        raise RegistryError(str(exc)) from exc
    asset_manifest = snapshot_dir / "ASSETS_MANIFEST.tsv"
    source_commit_path = snapshot_dir / "SOURCE_COMMIT"
    if not asset_manifest.is_file() or asset_manifest.is_symlink():
        raise RegistryError(f"Design Snapshot manifest is missing: {asset_manifest}")
    if not source_commit_path.is_file() or source_commit_path.is_symlink():
        raise RegistryError(f"Design Snapshot source commit is missing: {source_commit_path}")
    actual_manifest_sha256 = sha256_file(asset_manifest)
    if actual_manifest_sha256 != manifest["design_snapshot"]["manifest_sha256"]:
        raise RegistryError(
            f"Design Snapshot manifest hash mismatch: {asset_manifest}"
        )
    actual_commit = source_commit_path.read_text(encoding="utf-8").strip()
    if actual_commit != manifest["design_snapshot"]["source_commit"]:
        raise RegistryError(f"Design Snapshot source commit mismatch: {source_commit_path}")
    selected_inputs = manifest['source_bindings_document']['inputs']
    if selected_inputs:
        with asset_manifest.open(encoding='utf-8', newline='') as stream:
            assets = {row['relative_path']: row for row in csv.DictReader(stream, delimiter='\t')}
        for source in selected_inputs:
            pinned = assets.get(source['path'])
            if pinned is None or pinned['file_type'] != 'file' or pinned['sha256'] != source['sha256']:
                raise RegistryError(f"fixed source input disagrees with Design Snapshot: {source['path']}")
    return {asset_manifest, source_commit_path}


def _convention_dependencies(instance_dir: Path, task_dir: Path, subdesign_dir: Path) -> set[Path]:
    convention_dependencies = {
        task_dir / "validate.sh",
        instance_dir / "runner-profile.tsv",
        instance_dir / "synthesis-profile.tsv",
    }
    for asset_root in (
        subdesign_dir / "assets",
        task_dir / "assets",
        instance_dir / "assets",
    ):
        if not asset_root.is_dir():
            continue
        for directory, directory_names, file_names in os.walk(
            asset_root, topdown=True, followlinks=False
        ):
            directory_names[:] = sorted(directory_names)
            convention_dependencies.update(Path(directory) / name for name in file_names)
    return {
        path for path in convention_dependencies if path.exists() or path.is_symlink()
    }


def _validate_definition_graph(
    root: Path,
    instance_dir: Path,
    task_dir: Path,
    subdesign_dir: Path,
    design_dir: Path,
    manifest: dict[str, Any],
) -> tuple[bool, set[Path]]:
    explicit_files = set(map(Path, manifest["_definition_paths"]))
    convention_dependencies = _convention_dependencies(instance_dir, task_dir, subdesign_dir)
    missing_dependencies = sorted(
        convention_dependencies - explicit_files,
        key=lambda path: _repo_relative(root, path),
    )
    if missing_dependencies:
        rendered = ", ".join(
            _repo_relative(root, path) for path in missing_dependencies
        )
        raise RegistryError(
            "definition-owned runtime inputs are absent from explicit dependency "
            f"manifests: {rendered}"
        )

    configuration_refs = {entry["id"]: entry for entry in manifest["configurations"]}
    configurations: dict[str, dict[str, Any]] = {}
    for configuration_id, reference in configuration_refs.items():
        path = _safe_reference_path(root, reference, "Configuration reference")
        # load_instance already parsed this exact pinned Configuration chain.
        document = manifest["_plan"]["_configurations"][configuration_id]
        if document["configuration_id"] != configuration_id:
            raise RegistryError(
                f"Configuration ID mismatch at {reference['path']}: "
                f"{document['configuration_id']} != {configuration_id}"
            )
        configurations[configuration_id] = document
        explicit_files.add(path)
        nested_names = ["runner", "evaluator"]
        if "evidence_collector" in document:
            nested_names.append("evidence_collector")
        for nested_name in nested_names:
            explicit_files.add(
                _safe_reference_path(
                    root, document[nested_name], f"Configuration {nested_name} reference"
                )
            )

    capability_by_operation: dict[str, dict[str, Any]] = {}
    for capability in manifest["capabilities"]:
        operation = capability["operation"]
        reference = capability["configuration"]
        if reference != configuration_refs.get(reference["id"]):
            raise RegistryError(
                f"Capability {operation} does not use an exact manifest Configuration reference"
            )
        if configurations[reference["id"]]["operation"] != operation:
            raise RegistryError(
                f"Capability {operation} references a Configuration for "
                f"{configurations[reference['id']]['operation']}"
            )
        capability_by_operation[operation] = reference

    plan_reference = manifest["default_evaluation_plan"]
    scope = manifest["default_eda_scope"]
    if plan_reference is None:
        if scope is not None or manifest["capabilities"]:
            raise RegistryError(
                "an Instance with qualified capabilities must provide a default EvaluationPlan"
            )
        explicit_files.update(_validate_snapshot(root, design_dir, manifest))
        return False, explicit_files

    plan_path = _safe_reference_path(root, plan_reference, "EvaluationPlan reference")
    plan = manifest["_plan"]
    explicit_files.add(plan_path)
    if plan["plan_id"] != plan_reference["id"]:
        raise RegistryError(f"EvaluationPlan ID mismatch at {plan_reference['path']}")
    if set(plan["default_scope"]) != set(scope):
        raise RegistryError("Instance default_eda_scope differs from EvaluationPlan default_scope")

    plan_operations: set[str] = set()
    for node in plan["nodes"]:
        operation = node["operation"]
        plan_operations.add(operation)
        reference = node["configuration"]
        if reference != configuration_refs.get(reference["id"]):
            raise RegistryError(
                f"EvaluationPlan node {node['node_id']} does not use an exact Instance "
                "Configuration reference"
            )
        if configurations[reference["id"]]["operation"] != operation:
            raise RegistryError(
                f"EvaluationPlan node {node['node_id']} Operation/Configuration mismatch"
            )
    if plan_operations != set(capability_by_operation):
        raise RegistryError(
            "default EvaluationPlan Operations must exactly match qualified capabilities"
        )
    for supported_scope in plan["supported_scopes"]:
        selected_nodes = [copy.deepcopy(node) for node in plan["nodes"] if node["operation"] in supported_scope]
        selected_configurations = {node["operation"]: configurations[node["configuration"]["id"]]
                                   for node in selected_nodes}
        try:
            dependency_overrides.apply_configurations(selected_nodes, selected_configurations)
        except dependency_overrides.DependencyError as exc:
            raise RegistryError(f"default Configuration dependencies are invalid for scope {supported_scope}: {exc}") from exc
    explicit_files.add(
        _safe_reference_path(root, plan["scope_aggregator"], "scope aggregator reference")
    )
    explicit_files.update(_validate_snapshot(root, design_dir, manifest))
    return True, explicit_files


def _canonical_definition_manifest(root: Path, paths: Iterable[Path]) -> bytes:
    rows: list[tuple[str, str, str, str, str, str]] = []
    relatives = {path: _repo_relative(root, path) for path in set(paths)}
    for path in sorted(relatives, key=relatives.__getitem__):
        relative = relatives[path]
        metadata = path.lstat()
        if stat.S_ISLNK(metadata.st_mode):
            target = os.readlink(path)
            if any(character in target for character in ("\t", "\n", "\r", "\x00")):
                raise RegistryError(f"symlink target cannot be serialized: {relative}")
            rows.append(("symlink", "120000", relative, "-", "-", target))
        elif stat.S_ISREG(metadata.st_mode):
            mode = "100755" if metadata.st_mode & 0o111 else "100644"
            rows.append(
                (
                    "file",
                    mode,
                    relative,
                    sha256_file(path),
                    str(metadata.st_size),
                    "-",
                )
            )
        else:
            raise RegistryError(f"unsupported definition entry type: {relative}")
    lines = [
        "definition_manifest_version\tentry_type\tmode\tpath\tsha256\tsize_bytes\tlink_target"
    ]
    lines.extend("1\t" + "\t".join(row) for row in rows)
    return ("\n".join(lines) + "\n").encode("utf-8")


def _definition_rows(data: bytes) -> dict[str, dict[str, str]]:
    try:
        text = data.decode("utf-8")
        reader = csv.DictReader(text.splitlines(), delimiter="\t")
        expected = [
            "definition_manifest_version",
            "entry_type",
            "mode",
            "path",
            "sha256",
            "size_bytes",
            "link_target",
        ]
        if reader.fieldnames != expected:
            raise RegistryError("definition manifest has an invalid header")
        rows = {row["path"]: row for row in reader}
    except UnicodeDecodeError as exc:
        raise RegistryError("definition manifest is not UTF-8") from exc
    if len(rows) != len(text.splitlines()) - 1:
        raise RegistryError("definition manifest repeats a path")
    return rows


def definition_manifest_diff(before: bytes, after: bytes) -> str:
    """Return a compact, deterministic explanation of a definition change."""

    before_rows = _definition_rows(before)
    after_rows = _definition_rows(after)
    lines: list[str] = []
    for path in sorted(set(before_rows) | set(after_rows)):
        if path not in before_rows:
            lines.append(f"added\t{path}")
        elif path not in after_rows:
            lines.append(f"removed\t{path}")
        elif before_rows[path] != after_rows[path]:
            changed_fields = [
                field
                for field in (
                    "entry_type",
                    "mode",
                    "sha256",
                    "size_bytes",
                    "link_target",
                )
                if before_rows[path][field] != after_rows[path][field]
            ]
            lines.append(f"changed({','.join(changed_fields)})\t{path}")
    return "\n".join(lines) if lines else "no definition changes"


_ENTRY_CACHE = ContentClosureCache()


def _build_entry(root: Path, manifest_path: Path) -> RegistryEntry:
    instance_dir = manifest_path.parent
    task_dir, subdesign_dir = instance_dir.parents[1], instance_dir.parents[3]
    key = (str(root.absolute()), str(project_paths.data_root(root).absolute()), str(manifest_path.absolute()))
    return _ENTRY_CACHE.resolve(key, lambda: _build_entry_uncached(root, manifest_path),
        lambda entry: [project_paths.resolve_logical_path(row['path'], repo_root=root)
                       for row in _definition_rows(entry.definition_manifest).values()],
        lambda: _convention_dependencies(instance_dir, task_dir, subdesign_dir))


@_scoped_resolution
def _build_entry_uncached(root: Path, manifest_path: Path) -> RegistryEntry:
    instance_id, instance_dir, task_dir, subdesign_dir, design_dir = _derive_identity(
        root, manifest_path
    )
    try:
        manifest = _instance_view(manifest_path, root=root)
    except (DefinitionError, protocol.ProtocolValidationError,
            configuration_resolver.ConfigurationError, dependency_overrides.DependencyError) as exc:
        raise RegistryError(str(exc)) from exc
    if manifest["instance_id"] != instance_id:
        raise RegistryError(
            f"Instance ID/path mismatch at {_repo_relative(root, manifest_path)}: "
            f"{manifest['instance_id']} != {instance_id}"
        )
    complete, explicit_files = _validate_definition_graph(
        root, instance_dir, task_dir, subdesign_dir, design_dir, manifest
    )

    definition_manifest = _canonical_definition_manifest(root, explicit_files)
    return RegistryEntry(
        instance_id=instance_id,
        definition_sha256=sha256_bytes(definition_manifest),
        directory=_repo_relative(root, instance_dir),
        complete=complete,
        types=tuple(sorted(manifest["types"])),
        capabilities=tuple(sorted(item["operation"] for item in manifest["capabilities"])),
        default_eda_scope=tuple(manifest["default_eda_scope"] or ()),
        definition_manifest=definition_manifest,
        design_snapshot=manifest["design_snapshot"],
        score_range=manifest["score_range"],
        _instance=manifest,
        _root=root.absolute(),
    )


def check_instance_entry(root: Path, registry_dir: Path, instance_id: str) -> RegistryEntry:
    """Runtime admission: full index shape, but only the selected source closure.

    Global source/definition-set auditing remains build_registry + check_registry.
    Rebuilding unrelated definitions on every Workspace is quadratic in corpus
    size and is not a dependency of the selected Instance.
    """
    from veriloggym.registry import load_registry
    registry_path = registry_dir / 'instances.tsv'
    if registry_path.is_symlink() or not registry_path.is_file():
        raise RegistryError('Registry index is missing or symbolic')
    try:
        registered = load_registry(registry_path).get(instance_id)
    except ValueError as exc:
        raise RegistryError(str(exc)) from exc
    if registered is None:
        raise RegistryError(f'Instance is absent from Registry: {instance_id}')
    manifest = project_paths.resolve_logical_path(registered.directory + '/instance.yaml', repo_root=root)
    current = _build_entry(root, manifest)
    stored = registry_dir / 'definitions' / (instance_id + '.tsv')
    if stored.is_symlink() or not stored.is_file():
        raise RegistryError(f'selected Registry definition manifest is missing or symbolic: {instance_id}')
    before = stored.read_bytes()
    if before != current.definition_manifest:
        raise RegistryError(f'selected Registry definition is stale: {instance_id}\n'
                            + definition_manifest_diff(before, current.definition_manifest))
    for name in ('instance_id', 'definition_sha256', 'directory', 'complete', 'types', 'capabilities', 'default_eda_scope'):
        if getattr(registered, name) != getattr(current, name):
            raise RegistryError(f'selected Registry {name} is stale: {instance_id}')
    return current
