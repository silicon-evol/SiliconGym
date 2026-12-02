"""Dataset membership and Qualification admission, independent of execution.

Index metadata narrows selection. Only matching certificates and their source
references are read during admission; audit_qualifications explicitly checks
all certificates. Dataset construction and CLI output belong to build_dataset.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

from veriloggym._runtime import project_paths, instance_definition
from veriloggym._runtime.project_paths import REPO_ROOT
from veriloggym._runtime.file_io import sha256_file as _sha256_file
from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from . import registry as instance_registry_reader
from .registry import DEFAULT_REGISTRY_PATH, RegistryInstance
from . import qualifications
from .qualifications import QualificationAssertion
from .contracts import normalize_eda_scope

DATA_ROOT = project_paths.data_root(REPO_ROOT)

DEFAULT_QUALIFICATION_INDEX_PATH = (
    DATA_ROOT / "registry" / "qualifications" / "index.tsv"
)


SPLIT_ORDER = ("train", "test", "validation")


ADMISSION_FACETS = {
    "qualification": ("executable",),
    "training": ("executable", "oracle_isolation", "agent_visibility"),
}


class DatasetError(ValueError):
    """A stable, user-facing Dataset construction or validation failure."""


@dataclass
class InstanceAdmission:
    """One member check and its live proofs, reusable only within that query."""
    entry: RegistryInstance | None
    qualifications: list[tuple[QualificationAssertion, dict]] | None = None
    error: str | None = None
    qualification_error: ValueError | OSError | None = None
    definition_error: ValueError | OSError | None = None


def load_registry(path: Path = DEFAULT_REGISTRY_PATH) -> dict[str, RegistryInstance]:
    """Preserve Dataset errors while sharing the Registry parsing authority."""
    try:
        return instance_registry_reader.load_registry(path)
    except instance_registry_reader.RegistryReadError as exc:
        raise DatasetError(str(exc)) from exc


def _resolve_definition_file(root: Path, serialized: str, label: str) -> Path:
    if (
        not serialized
        or "\\" in serialized
        or serialized.startswith("/")
        or any(part in {"", ".", ".."} for part in serialized.split("/"))
    ):
        raise DatasetError(f"{label} is not a safe repository-relative path: {serialized}")
    try:
        candidate = project_paths.resolve_logical_path(serialized, repo_root=root)
    except project_paths.ProjectPathError as exc:
        raise DatasetError(f"{label} has an unsafe path: {serialized}") from exc
    if candidate.is_symlink() or not candidate.is_file():
        raise DatasetError(f"{label} is not a regular non-symlink file: {serialized}")
    try:
        project_paths.logical_path(candidate, repo_root=root)
    except project_paths.ProjectPathError as exc:
        raise DatasetError(f"{label} escapes the project roots: {serialized}") from exc
    return candidate


def _qualification_error(entry, eda_scope, usage, verified) -> str | None:
    required = ADMISSION_FACETS.get(usage)
    if required is None:
        raise DatasetError(f"unknown Dataset usage: {usage}")
    same_instance_scope = [result for result, _ in verified]
    exact = [
        result
        for result in same_instance_scope
        if result.definition_sha256 == entry.definition_sha256
    ]
    for result in exact:
        if all(result.facets[name] == "passed" for name in required):
            return None

    candidates = exact or same_instance_scope
    if not candidates:
        return (
            "no Qualification result exists for the current Instance definition "
            f"and EDA Scope {','.join(eda_scope)}"
        )
    details: list[str] = []
    for result in candidates:
        statuses = ", ".join(
            f"{name}={result.facets[name]}" for name in required
        )
        suffix = (
            f"; stale_reason={result.stale_reason}"
            if result.stale_reason is not None
            else ""
        )
        details.append(f"{result.qualification_id}[{statuses}{suffix}]")
    return "required Qualification facets did not pass: " + "; ".join(details)


class DatasetRegistry:
    """Definition and Qualification indices used for Dataset admission."""

    def __init__(
        self,
        root: Path = REPO_ROOT,
        registry_path: Path | None = None,
        qualification_index_path: Path | None = None,
    ) -> None:
        self.root = root.resolve()
        self.registry_path = (
            registry_path.resolve()
            if registry_path is not None
            else project_paths.data_root(self.root) / "registry" / "instances.tsv"
        )
        self.instances = load_registry(self.registry_path)
        self.qualification_index_path = (
            qualification_index_path.resolve()
            if qualification_index_path is not None
            else project_paths.data_root(self.root)
            / "registry"
            / "qualifications"
            / "index.tsv"
        )
        try:
            self._qualification_index = qualifications.read_index(self.qualification_index_path)
        except qualifications.QualificationError as exc:
            raise DatasetError(str(exc)) from exc
        self._supported_scope_cache: dict[str, frozenset[tuple[str, ...]]] = {}

    def qualification_results(self, instance_id, eda_scope):
        """Read and fully verify every certificate for this Instance/Scope.

        Index facets are claims, not admission proof. Rechecking on use also
        detects files or suite/audit evidence changed since Registry creation.
        """
        try:
            return [qualifications.read_result(self.root, result.result_path, self.instances, expected=result)
                    for result in self._qualification_index.get((instance_id, tuple(eda_scope)), ())]
        except qualifications.QualificationError as exc:
            raise DatasetError(str(exc)) from exc

    def audit_qualifications(self):
        """Explicit whole-index verification; never writes or repairs evidence."""
        count = sum(len(self.qualification_results(instance_id, scope))
                    for instance_id, scope in self._qualification_index)
        return {"checked_qualifications": count, "checked_instance_scopes": len(self._qualification_index)}

    def _manifest(self, entry: RegistryInstance) -> dict[str, Any]:
        manifest_path = project_paths.resolve_logical_path(
            f"{entry.directory}/instance.yaml", repo_root=self.root
        )
        manifest_path = _resolve_definition_file(
            self.root,
            project_paths.logical_path(manifest_path, repo_root=self.root),
            f"Instance manifest for {entry.instance_id}",
        )
        manifest = instance_definition._instance_view(manifest_path, root=self.root)
        if manifest["instance_id"] != entry.instance_id:
            raise DatasetError(
                f"Registry/manifest Instance ID mismatch for {entry.instance_id}"
            )
        if tuple(sorted(manifest["types"])) != tuple(sorted(entry.types)):
            raise DatasetError(f"Registry types are stale for {entry.instance_id}")
        manifest_capabilities = tuple(
            sorted(capability["operation"] for capability in manifest["capabilities"])
        )
        if manifest_capabilities != tuple(sorted(entry.capabilities)):
            raise DatasetError(f"Registry capabilities are stale for {entry.instance_id}")
        if tuple(manifest["default_eda_scope"] or ()) != entry.default_eda_scope:
            raise DatasetError(f"Registry default EDA Scope is stale for {entry.instance_id}")
        return manifest

    def supported_scopes(self, entry: RegistryInstance) -> frozenset[tuple[str, ...]]:
        cached = self._supported_scope_cache.get(entry.instance_id)
        if cached is not None:
            return cached
        manifest = self._manifest(entry)
        plan_reference = manifest["default_evaluation_plan"]
        if not entry.complete or plan_reference is None:
            scopes: frozenset[tuple[str, ...]] = frozenset()
            self._supported_scope_cache[entry.instance_id] = scopes
            return scopes
        # _manifest just verified this exact reference and parsed its Plan.
        plan = manifest['_plan']
        scopes = frozenset(tuple(scope) for scope in plan["supported_scopes"])
        self._supported_scope_cache[entry.instance_id] = scopes
        return scopes

    def supports_scope(
        self, entry: RegistryInstance, eda_scope: tuple[str, ...]
    ) -> bool:
        if not entry.complete:
            return False
        if not set(eda_scope).issubset(entry.capabilities):
            return False
        return eda_scope in self.supported_scopes(entry)

    def qualification_admission_error(self, entry, eda_scope, usage) -> str | None:
        return _qualification_error(entry, eda_scope, usage,
                                    self.qualification_results(entry.instance_id, eda_scope))

    def check_instance(self, instance_id, eda_scope, usage, *,
                       definition_sha256=None, types=None, designs=None) -> InstanceAdmission:
        """Return membership/admission errors together with the verified proofs."""
        entry = self.instances.get(instance_id)
        check = InstanceAdmission(entry)
        if entry is None:
            check.error = f"Dataset references unknown Instance ID: {instance_id}"
        elif definition_sha256 is not None and definition_sha256 != entry.definition_sha256:
            check.error = (
                f"Dataset definition_sha256 is stale for {instance_id}: expected "
                f"{entry.definition_sha256}, found {definition_sha256}"
            )
        elif not entry.complete:
            check.error = f"Dataset references incomplete Instance: {instance_id}"
        elif types is not None and not set(types).intersection(entry.types):
            check.error = f"Dataset Instance {instance_id} matches none of the requested Types"
        elif designs is not None and entry.design not in designs:
            check.error = f"Dataset Instance {instance_id} is outside the Design allowlist"
        if check.error is not None:
            return check
        try:
            if not self.supports_scope(entry, eda_scope):
                check.error = (
                    f"Dataset Instance {instance_id} does not define a default "
                    f"Configuration chain for EDA Scope {','.join(eda_scope)}"
                )
        except (ValueError, OSError) as exc:
            check.definition_error = exc
            check.error = str(exc)
        if check.error is not None:
            return check
        try:
            check.qualifications = self.qualification_results(instance_id, eda_scope)
        except (ValueError, OSError) as exc:
            check.qualification_error = exc
            check.error = str(exc)
            return check
        error = _qualification_error(entry, eda_scope, usage, check.qualifications)
        if error is not None:
            check.error = f"Dataset usage={usage} rejects {instance_id}: {error}"
        return check

    def require_instance(self, instance_id, eda_scope, usage, *,
                         definition_sha256=None, types=None, designs=None):
        check = self.check_instance(instance_id, eda_scope, usage,
            definition_sha256=definition_sha256, types=types, designs=designs)
        if check.error is not None:
            raise DatasetError(check.error)
        return check.entry

    def inspect(self, *, instance_id=None, dataset=None, designs=None, types=None,
                eda_scope=None, usage=None, status=None, details=False):
        """Read-only projection, not a new certificate or a host environment probe.

        Catalog queries use the requested scope or each Instance's default.
        Dataset queries retain its membership/policy and collect all member
        errors. Malformed document shapes and invalid indices fail closed.
        """
        if status not in (None, 'admitted', 'rejected'):
            raise DatasetError('status must be admitted or rejected')
        if dataset is not None and any(value is not None for value in
                (instance_id, designs, types, eda_scope, usage)):
            raise DatasetError('--dataset uses its own membership, usage and EDA Scope; do not override them')
        try:
            scope = None if eda_scope is None else normalize_eda_scope(eda_scope)
        except PROTOCOL.ProtocolValidationError as exc:
            raise DatasetError(str(exc)) from exc
        checks = list(_dataset_checks(dataset, self)) if dataset is not None else []
        policy = dataset['usage'] if dataset is not None else (usage or 'training')
        if policy not in ADMISSION_FACETS:
            raise DatasetError(f'unknown Dataset usage: {policy}')
        report = {'usage': policy, 'configuration_selection': 'registered-defaults',
                  'environment_checked': False, 'errors': [], 'instances': []}
        if dataset is not None:
            report.update(dataset_id=dataset['dataset_id'],
                          dataset_valid=not any(check.error for _, _, _, check in checks))
        else:
            _validate_selection_values(self, types=types or (), designs=designs)
            if instance_id is not None and instance_id not in self.instances:
                raise DatasetError(f'unknown Instance ID: {instance_id}')
            checks = [(None, None, {'id': entry.instance_id}, self.check_instance(
                          entry.instance_id, scope if scope is not None else entry.default_eda_scope, policy))
                      for entry in sorted(self.instances.values(), key=lambda entry: entry.instance_id)
                      if (instance_id is None or entry.instance_id == instance_id)
                      and (designs is None or entry.design in designs)
                      and (types is None or set(types).intersection(entry.types))]
        for split, index, member, check in checks:
            error = check.error
            if member is None:
                report['errors'].append(error)
                continue
            entry = check.entry
            selected_scope = tuple(dataset['eda_scope']) if dataset is not None else (
                scope if scope is not None else (entry.default_eda_scope if entry else ()))
            supported = []
            try:
                if entry is not None and entry.complete:
                    supported = [list(value) for value in sorted(self.supported_scopes(entry))]
            except (ValueError, OSError) as exc:
                error = error or str(exc)
            if dataset is not None and error:
                report['dataset_valid'] = False
            row = {'id': member['id'], 'eda_scope': list(selected_scope),
                   'status': 'rejected' if error else 'admitted', 'reason': error,
                   'complete': entry.complete if entry else None, 'supported_scopes': supported}
            if split is not None:
                row.update(split=split, index=index)
            if status is not None and row['status'] != status:
                continue
            if details and entry is not None:
                row.update(definition_sha256=entry.definition_sha256, types=list(entry.types),
                           default_eda_scope=list(entry.default_eda_scope), qualifications=[])
                if 'definition_sha256' in member:
                    row['dataset_definition_sha256'] = member['definition_sha256']
                if supported:
                    row['default_configurations'] = [capability for capability in
                        self._manifest(entry)['capabilities'] if capability['operation'] in selected_scope]
                if check.qualification_error is not None:
                    raise check.qualification_error
                verified = check.qualifications
                if verified is None:
                    # Membership failed before proof verification; details may
                    # still show its certificates without admitting the member.
                    verified = self.qualification_results(entry.instance_id, selected_scope)
                for result, document in verified:
                    row['qualifications'].append({
                        'id': result.qualification_id, 'path': result.result_path, 'sha256': result.result_sha256,
                        'current_definition': result.definition_sha256 == entry.definition_sha256,
                        'facets': dict(result.facets), 'stale_reason': result.stale_reason,
                        'key': document['key'], 'evidence': document['evidence']})
            report['instances'].append(row)
        return report

    def reference_qualification(self, entry: RegistryInstance, binding: Mapping[str, Any]) -> dict | None:
        """Find ONE current reference certificate matching the executed setup.

        This is a projection of the existing validated Registry, not training
        admission or a new certification. Only matching certificates and their
        suite/audit references are verified, including changes since loading.
        The resolved-plan hash itself includes run ID/time and is not reusable.
        Source plan, selected configurations, and environments are compared.
        """
        for result, document in self.qualification_results(entry.instance_id, binding['eda_scope']):
            if (result.instance_id != entry.instance_id or result.definition_sha256 != entry.definition_sha256
                    or result.eda_scope != tuple(binding['eda_scope']) or result.stale_reason is not None
                    or any(result.facets.get(f) != 'passed' for f in ('executable', 'reference_candidate'))):
                continue
            qualified = document['key']
            if 'dispatch' in qualified:
                if qualified['dispatch'] != binding.get('dispatch'):
                    continue
            elif binding.get('dispatch') is not None and not binding.get('default_dispatch', False):
                # Old certificates cannot authorize an additional watchdog or
                # different host adapter. Do not amend historical certificates.
                continue
            if (any(qualified['evaluation_plan'][k] != binding['evaluation_plan'][k]
                    for k in ('id', 'source_sha256'))
                    or qualified['configurations'] != binding['configurations']
                    or qualified['environments'] != binding['environments']):
                continue
            reference_ids = set(document['facets']['reference_candidate']['evidence_ids'])
            if not any(e['evidence_id'] in reference_ids and e['kind'] == 'eda-run'
                       and e['failure_kind'] is None and e['score'] >= 1 for e in document['evidence']):
                continue
            return {'id': result.qualification_id, 'path': result.result_path, 'sha256': result.result_sha256}
        return None


def _validate_identifiers(values: Iterable[str], label: str) -> tuple[str, ...]:
    result = tuple(values)
    if not result:
        raise DatasetError(f"{label} cannot be empty")
    if len(result) != len(set(result)):
        raise DatasetError(f"{label} contains duplicate values")
    for value in result:
        try:
            PROTOCOL._validate_identifier_value(value, label)
        except PROTOCOL.ProtocolValidationError as exc:
            raise DatasetError(str(exc)) from exc
    return tuple(sorted(result))


def _validate_selection_values(
    registry: DatasetRegistry,
    *,
    types: Iterable[str],
    designs: Iterable[str] | None,
) -> None:
    known_types = {
        instance_type
        for entry in registry.instances.values()
        for instance_type in entry.types
    }
    unknown_types = sorted(set(types) - known_types)
    if unknown_types:
        raise DatasetError(
            "Dataset requests unknown Instance Types: " + ", ".join(unknown_types)
        )
    if designs is not None:
        known_designs = {entry.design for entry in registry.instances.values()}
        unknown_designs = sorted(set(designs) - known_designs)
        if unknown_designs:
            raise DatasetError(
                "Dataset requests unknown Designs: " + ", ".join(unknown_designs)
            )


def instance_source(registry: DatasetRegistry, entry: RegistryInstance) -> dict[str, Any]:
    """Read the source from the checked seven-file Instance definition."""
    path = _resolve_definition_file(registry.root, f"{entry.directory}/instance.yaml", "Instance")
    instance = instance_definition.load_instance(path, root=registry.root)
    reference = instance['provenance']
    source_path = _resolve_definition_file(registry.root, reference['path'], 'Instance provenance')
    if _sha256_file(source_path) != reference['sha256']:
        raise DatasetError(f"Instance provenance hash changed: {entry.instance_id}")
    source = PROTOCOL._load_document(source_path)
    PROTOCOL.validate_document('provenance', source)
    return source['source']


def _validate_upstream_member(document, registry, entry, split, index):
    upstream = document['upstream_split']
    source_split = upstream['splits'][split]
    expected = upstream['source'] | source_split['source'] | {
        upstream['identity_field']: source_split['row_ids'][index],
        upstream['row_index_field']: index,
    }
    actual = instance_source(registry, entry)
    if any(type(actual.get(key)) is not type(value) or actual.get(key) != value
           for key, value in expected.items()):
        raise DatasetError(f'upstream membership/provenance mismatch: {split}[{index}] {entry.instance_id}')


def _claim_subdesign_split(group_owners, entry: RegistryInstance, split: str) -> None:
    previous = group_owners.get(entry.subdesign_key)
    if previous is not None and previous != split:
        raise DatasetError(
            f"Subdesign split overlap: {'/'.join(entry.subdesign_key)} occurs in "
            f"{previous} and {split}"
        )
    group_owners[entry.subdesign_key] = split


def _dataset_checks(
    document: Any,
    registry: DatasetRegistry,
    *,
    expected_mode: str | None = None,
):
    """Yield header/member errors; validate stops early, inspect consumes all.

    An invalid JSON shape cannot be traversed safely. Semantic errors (counts,
    overlap, stale members, admission) can be reported without hiding siblings.
    """
    try:
        PROTOCOL.validate_document("resolved-dataset", document)
    except PROTOCOL.ProtocolValidationError as exc:
        # Only recheck the shape on failure, not on every normal admission.
        try:
            PROTOCOL._validate_json_schema("resolved-dataset", document)
        except PROTOCOL.ProtocolValidationError as shape_error:
            raise DatasetError(str(shape_error)) from shape_error
        yield None, None, None, InstanceAdmission(None, error=str(exc))
    usage = document["usage"]
    requested_types = set(document["types"])
    requested_designs = set(document["designs"]) if "designs" in document else None
    try:
        if expected_mode is not None and document["mode"] != expected_mode:
            raise DatasetError(f"expected mode={expected_mode}, found mode={document['mode']}")
        if usage == "qualification" and "qualification" not in document['dataset_id'].split('-'):
            raise DatasetError("usage=qualification requires 'qualification' as a dataset_id token")
        _validate_selection_values(registry, types=requested_types, designs=requested_designs)
    except (ValueError, OSError) as exc:
        yield None, None, None, InstanceAdmission(None, error=str(exc))
    eda_scope = tuple(document["eda_scope"])
    group_owners: dict[tuple[str, str], str] = {}
    for split_name, entries in document["splits"].items():
        for source_index, dataset_entry in enumerate(entries):
            check = registry.check_instance(
                dataset_entry['id'], eda_scope, usage,
                definition_sha256=dataset_entry['definition_sha256'],
                types=requested_types, designs=requested_designs)
            if check.error is None:
                entry = check.entry
                try:
                    if document['split_policy'] == 'upstream-defined':
                        _validate_upstream_member(document, registry, entry, split_name, source_index)
                    else:
                        _claim_subdesign_split(group_owners, entry, split_name)
                except (ValueError, OSError) as exc:
                    check.error = str(exc)
            yield split_name, source_index, dataset_entry, check


def validate_resolved_dataset(document: Any, registry: DatasetRegistry, *,
                              expected_mode: str | None = None) -> dict[str, Any]:
    for _, _, _, check in _dataset_checks(document, registry, expected_mode=expected_mode):
        if check.error is not None:
            raise DatasetError(check.error)
    return document
