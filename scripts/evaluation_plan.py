"""Read-only EvaluationPlan compilation, independent of runtime lifecycle.

Selections carry registered IDs and frozen caller bytes. Runtime owns IDs,
locks, snapshot publication and journals; this module only proves the graph.
"""
from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any

from veriloggym._runtime import configuration_resolver, dependency_overrides, instance_definition, project_paths
from veriloggym._runtime import validate_protocol_schema as protocol
from veriloggym._runtime.configuration_resolver import FrozenConfiguration
from veriloggym._runtime.file_io import sha256_file
from veriloggym.contracts import (
    OPERATION_ORDER, RuntimeProtocolError, ProtocolValidationError,
    require_safe_id, normalize_eda_scope,
)


@dataclass(frozen=True)
class ConfigurationSelection:
    registered: Mapping[str, str] = field(default_factory=dict)
    custom: Mapping[str, FrozenConfiguration] = field(default_factory=dict)

    def __post_init__(self):
        registered, custom = dict(self.registered), dict(self.custom)
        if (set(registered) | set(custom)) - set(OPERATION_ORDER):
            raise RuntimeProtocolError("Configuration selection names an unknown Operation")
        if set(registered) & set(custom):
            raise RuntimeProtocolError("Operation selects both registered and custom Configurations")
        for configuration_id in registered.values():
            if not isinstance(configuration_id, str):
                raise RuntimeProtocolError("registered Configuration ID must be a string")
            require_safe_id("Configuration ID", configuration_id)
        for operation, entry in custom.items():
            if not isinstance(entry, FrozenConfiguration) or entry.operation != operation:
                raise RuntimeProtocolError(f"Custom Configuration Operation disagrees for {operation}")
        ids = [entry.configuration_id for entry in custom.values()]
        if len(ids) != len(set(ids)):
            raise RuntimeProtocolError("custom Configuration IDs must be unique within an Instance")
        object.__setattr__(self, "registered", MappingProxyType(registered))
        object.__setattr__(self, "custom", MappingProxyType(custom))

    def __bool__(self):
        return bool(self.registered or self.custom)

    @classmethod
    def from_cli(cls, registered: Sequence[str], custom: Sequence[str], *, repo_root: Path):
        """Translate repeatable OPERATION=value flags at CLI entry points only."""
        def parse(values, label):
            result = {}
            for value in values:
                operation, separator, selected = value.partition("=")
                if not separator or not selected or operation not in OPERATION_ORDER:
                    raise RuntimeProtocolError(f"{label} must use OPERATION=value with a known Operation")
                if operation in result:
                    raise RuntimeProtocolError(f"{label} repeats Operation: {operation}")
                result[operation] = selected
            return result
        try:
            return cls(parse(registered, "Configuration override"), {
                operation: FrozenConfiguration.from_path(path, repo_root=repo_root)
                for operation, path in parse(custom, "Custom Configuration").items()
            })
        except configuration_resolver.ConfigurationError as exc:
            raise RuntimeProtocolError(str(exc)) from exc


def canonical_scope(operations: Sequence[str] | None, plan: dict) -> list[str]:
    try:
        requested = list(normalize_eda_scope(plan["default_scope"] if operations is None else operations))
    except ProtocolValidationError as exc:
        raise RuntimeProtocolError(str(exc)) from exc
    if set(requested) not in [set(scope) for scope in plan["supported_scopes"]]:
        raise RuntimeProtocolError(f"EDA Scope is not supported by Plan {plan['plan_id']}: {','.join(requested)}")
    return requested


def required_scope(plan: dict, stages: Sequence[str]) -> list[str]:
    """Expand requested stages through an already compiled, effective graph."""
    if (isinstance(stages, (str, bytes)) or not isinstance(stages, Sequence) or not stages
            or any(not isinstance(stage, str) or stage not in plan['eda_scope'] for stage in stages)
            or len(set(stages)) != len(stages)):
        raise RuntimeProtocolError('requested stages must be distinct stages within the admitted Scope')
    nodes = {node['node_id']: node for node in plan['nodes']}
    selected = {node['node_id'] for node in nodes.values() if node['operation'] in stages}
    pending = list(selected)
    while pending:
        for dependency in nodes[pending.pop()]['depends_on']:
            if dependency not in selected:
                selected.add(dependency)
                pending.append(dependency)
    return [stage for stage in plan['eda_scope'] if any(
        nodes[node_id]['operation'] == stage for node_id in selected)]


def verify_reference(reference: dict, label: str, *, repo_root: Path) -> Path:
    path = project_paths.resolve_logical_path(reference["path"], repo_root=repo_root)
    if not path.is_file():
        raise RuntimeProtocolError(f"{label} does not exist: {reference['path']}")
    if sha256_file(path) != reference["sha256"]:
        raise RuntimeProtocolError(f"{label} hash mismatch: {reference['path']}")
    return path


def compile_plan(instance: dict, eda_run_id: str, operations: Sequence[str] | None, *,
                 repo_root: Path, configurations: ConfigurationSelection | None = None,
                 dependency_override: dict | None = None) -> dict:
    """Validate selected bindings and return a complete, unpersisted plan."""
    require_safe_id("EDA Run ID", eda_run_id)
    try:
        reference = instance["default_evaluation_plan"]
        if reference is None:
            raise RuntimeProtocolError("Instance has no qualified default EvaluationPlan")
        plan_path = project_paths.resolve_logical_path(reference["path"], repo_root=repo_root)
        plan = instance_definition.load_plan(plan_path, root=repo_root, expected_sha256=reference["sha256"])
        if plan["plan_id"] != reference["id"]:
            raise RuntimeProtocolError("default EvaluationPlan ID does not match Instance")
        return _compile(instance, eda_run_id, plan, plan_path, reference["sha256"],
                        canonical_scope(operations, plan), repo_root=repo_root,
                        configurations=configurations, dependency_override=dependency_override)
    except (OSError, protocol.ProtocolValidationError, instance_definition.DefinitionError,
            configuration_resolver.ConfigurationError, project_paths.ProjectPathError) as exc:
        raise RuntimeProtocolError(str(exc)) from exc


def _compile_entry(entry: instance_definition.RegistryEntry, eda_run_id: str,
                   operations: Sequence[str] | None, *, repo_root: Path,
                   configurations: ConfigurationSelection | None = None,
                   dependency_override: dict | None = None) -> dict:
    """Compile within the operation that just checked this definition closure.

    Not a cross-request cache or admission bypass: Runtime obtains the Entry
    again under the Record lock. Qualification and dynamic provider/deployment
    binding remain separate. Public compile_plan always reads its own inputs.
    """
    require_safe_id("EDA Run ID", eda_run_id)
    if entry._root != repo_root.absolute():
        raise RuntimeProtocolError("checked definition belongs to another project root")
    instance = copy.deepcopy(entry._instance)
    reference = instance['default_evaluation_plan']
    if reference is None:
        raise RuntimeProtocolError("Instance has no qualified default EvaluationPlan")
    plan = instance['_plan']
    plan_path = project_paths.resolve_logical_path(reference['path'], repo_root=repo_root)
    return _compile(instance, eda_run_id, plan, plan_path, reference['sha256'],
                    canonical_scope(operations, plan), repo_root=repo_root,
                    configurations=configurations, dependency_override=dependency_override,
                    compiled_configurations=plan['_configurations'])


def _compile(instance, eda_run_id, plan, plan_path, plan_hash, scope, *, repo_root,
             configurations, dependency_override, compiled_configurations=None):
    selection = configurations or ConfigurationSelection()
    overrides, custom = selection.registered, selection.custom
    unused_overrides = sorted((set(overrides) | set(custom)) - set(scope))
    if unused_overrides:
        raise RuntimeProtocolError(
            "Configuration override targets an Operation outside EDA Scope: "
            + ", ".join(unused_overrides)
        )
    capabilities = {
        capability["operation"]: capability["configuration"]
        for capability in instance["capabilities"]
    }
    registered_references = {
        reference["id"]: reference for reference in instance["configurations"]
    }
    custom_collisions = sorted(
        entry.configuration_id
        for entry in custom.values()
        if entry.configuration_id in registered_references
    )
    if custom_collisions:
        raise RuntimeProtocolError(
            "Custom Configuration ID collides with an Instance-registered ID: "
            + ", ".join(custom_collisions)
        )
    node_by_operation = {node["operation"]: node for node in plan["nodes"]}
    selected_nodes: list[dict[str, Any]] = []
    selected_configurations: dict[
        str, tuple[dict[str, str], dict[str, Any]]
    ] = {}
    for operation in scope:
        node = node_by_operation.get(operation)
        if node is None:
            raise RuntimeProtocolError(
                f"EvaluationPlan has no node for requested Operation: {operation}"
            )
        capability = capabilities.get(operation)
        if capability is None:
            raise RuntimeProtocolError(
                f"Instance has no qualified default Configuration for {operation}"
            )
        if capability != node["configuration"]:
            raise RuntimeProtocolError(
                "EvaluationPlan Configuration is not the qualified Instance default "
                f"for {operation}"
            )
        if registered_references.get(capability["id"]) != capability:
            raise RuntimeProtocolError(
                f"Instance Configuration registry disagrees for {operation}"
            )
        selected_reference = capability
        configuration_origin = "instance-default"
        configuration: dict[str, Any] | None = None
        if operation in overrides:
            selected_reference = registered_references.get(overrides[operation])
            if selected_reference is None:
                raise RuntimeProtocolError(
                    f"Instance has no registered Configuration for {operation}: "
                    f"{overrides[operation]}"
                )
            configuration_origin = "instance-registered"
        elif operation in custom:
            custom_entry = custom[operation]
            selected_reference = custom_entry.reference(eda_run_id)
            configuration = custom_entry.document
            configuration_origin = "user-supplied"
        if configuration is None:
            # Only the exact default belongs to this compiled source view.
            # Registered/custom overrides retain their own binding/validation.
            if compiled_configurations is not None and configuration_origin == 'instance-default':
                configuration = compiled_configurations[selected_reference['id']]
            else:
                configuration_path = project_paths.resolve_logical_path(selected_reference["path"], repo_root=repo_root)
                configuration = configuration_resolver.resolve(configuration_path, repo_root=repo_root, reference=selected_reference).document
        if configuration["configuration_id"] != selected_reference["id"]:
            raise RuntimeProtocolError(
                f"Configuration ID disagrees with reference for {operation}"
            )
        if configuration["operation"] != operation:
            raise RuntimeProtocolError(
                f"Configuration Operation disagrees for {operation}"
            )
        if selected_reference == capability and set(configuration["produces_artifacts"]) != set(node["produces"]):
            raise RuntimeProtocolError(
                f"Configuration Artifact outputs disagree with Plan for {operation}"
            )
        if set(configuration["requires_artifacts"]) != set(node["consumes"]):
            raise RuntimeProtocolError(
                f"Configuration Artifact inputs disagree with Plan for {operation}"
            )
        verify_reference(configuration["runner"], f"{operation} runner", repo_root=repo_root)
        if "evidence_collector" in configuration:
            verify_reference(
                configuration["evidence_collector"],
                f"{operation} Evidence Collector", repo_root=repo_root,
            )
        verify_reference(configuration["evaluator"], f"{operation} evaluator", repo_root=repo_root)
        selected_configurations[operation] = (selected_reference, configuration)
        selected_nodes.append(
            {
                "node_id": node["node_id"],
                "operation": operation,
                "configuration": dict(selected_reference),
                "configuration_origin": configuration_origin,
                "depends_on": list(node["depends_on"]),
                "produces": list(configuration["produces_artifacts"]),
                "consumes": list(configuration["requires_artifacts"]),
            }
        )
    # Endpoint-specific alternatives may publish different outputs (e.g. a
    # placed database instead of a routed DEF). The selected producer must
    # still satisfy each selected consumer. Control dependencies may change,
    # but Artifact inputs cannot be silently removed by an override.
    dependency_metadata = None
    configuration_dependencies = None
    if dependency_override is not None:
        try:
            selected_dependencies = dependency_overrides.read(dependency_override)
            edges = dependency_overrides.apply(selected_nodes, selected_dependencies)
        except dependency_overrides.DependencyError as exc:
            raise RuntimeProtocolError(str(exc)) from exc
        dependency_metadata = {
            "origin": "user-supplied",
            "source": dependency_overrides.reference(selected_dependencies, eda_run_id),
            "document": selected_dependencies, "effective_edges": edges,
        }
    else:
        try:
            configuration_dependencies = dependency_overrides.apply_configurations(
                selected_nodes,
                {operation: selected[1] for operation, selected in selected_configurations.items()},
            )
        except dependency_overrides.DependencyError as exc:
            raise RuntimeProtocolError(str(exc)) from exc
    nodes_by_id = {node["node_id"]: node for node in selected_nodes}
    for node in selected_nodes:
        available_outputs: set[str] = set()
        for dependency_id in node["depends_on"]:
            dependency = nodes_by_id.get(dependency_id)
            if dependency is None:
                raise RuntimeProtocolError(f"Missing selected dependency: {dependency_id}")
            available_outputs.update(dependency["produces"])
        missing = set(node["consumes"]) - available_outputs
        if missing:
            raise RuntimeProtocolError(
                f"Selected Configuration outputs do not supply {node['operation']} "
                f"Artifact inputs: {', '.join(sorted(missing))}"
            )
    try:
        for consumer, producer, artifact_type in dependency_overrides.artifact_sources(selected_nodes):
            dependency_overrides.require_accepted_input(
                selected_configurations[consumer["operation"]][1], producer["configuration"], artifact_type)
    except dependency_overrides.DependencyError as exc:
        raise RuntimeProtocolError(str(exc)) from exc
    verify_reference(plan["scope_aggregator"], "Scope aggregator", repo_root=repo_root)
    effective_overrides = dict(overrides)
    effective_overrides.update(
        {
            operation: entry.configuration_id
            for operation, entry in custom.items()
        }
    )
    document = {
        "schema_version": 1,
        "eda_run_id": eda_run_id,
        "source_plan": {
            "id": plan["plan_id"],
            "path": project_paths.logical_path(plan_path, repo_root=repo_root),
            "sha256": plan_hash,
        },
        "eda_scope": scope,
        "configuration_overrides": effective_overrides,
        "nodes": selected_nodes,
        "scope_aggregator": dict(plan["scope_aggregator"]),
        "resolved_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
    }
    if dependency_metadata is not None:
        document["dependency_override"] = dependency_metadata
    if configuration_dependencies is not None:
        document["configuration_dependencies"] = configuration_dependencies
    protocol.validate_document("resolved-evaluation-plan", document)
    return document
