"""Configuration/caller control edges; artifact dependencies are never optional."""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import copy
import hashlib
from collections.abc import Mapping
from pathlib import Path

import yaml
from veriloggym._runtime import validate_protocol_schema as protocol
from veriloggym.contracts import require_acyclic, ProtocolValidationError


class DependencyError(ValueError):
    pass


def encode(document):
    return yaml.safe_dump(document, sort_keys=True, allow_unicode=True, width=100).encode()


def _predecessors(document):
    operations = document["eda_scope"]
    predecessors = {operation: [] for operation in operations}
    pairs = set()
    for edge in document["edges"]:
        pair = (edge["upstream"], edge["downstream"])
        if pair[0] == pair[1] or pair in pairs:
            raise DependencyError("duplicate or self dependency edge")
        if any(operation not in operations for operation in pair):
            raise DependencyError("dependency edge is outside EDA Scope")
        pairs.add(pair)
    for upstream, downstream in pairs:
        predecessors[downstream].append(upstream)
    return predecessors


def validate(document):
    _acyclic(_predecessors(document))


def read(value):
    try:
        if isinstance(value, Mapping):
            document = copy.deepcopy(dict(value))
        else:
            source = Path(value)
            if source.is_symlink() or not source.is_file() or source.stat().st_size > 65536:
                raise DependencyError("dependency override must be a regular file of at most 64 KiB")
            document = protocol._load_document(source)
        protocol.validate_document("dependency-override", document)
        return document
    except (OSError, protocol.ProtocolValidationError) as exc:
        raise DependencyError(str(exc)) from exc


def reference(document, eda_run_id):
    return {"id": "user-dependencies", "path": f"executions/plans/{eda_run_id}/dependency-override.yaml",
            "sha256": hashlib.sha256(encode(document)).hexdigest()}


def _acyclic(predecessors):
    try:
        require_acyclic(predecessors, "dependency graph contains a cycle")
    except ProtocolValidationError as exc:
        raise DependencyError(str(exc)) from exc


def artifact_sources(nodes):
    """Resolve each required type to one producer in the selected graph."""
    result = []
    for consumer in nodes:
        for artifact_type in consumer["consumes"]:
            producers = [node for node in nodes if node != consumer and artifact_type in node["produces"]]
            if len(producers) != 1:
                raise DependencyError(f"missing or ambiguous producer for required artifact: {artifact_type}")
            result.append((consumer, producers[0], artifact_type))
    return result


def require_accepted_input(configuration, producer, artifact_type):
    """Acceptance pins source Configuration bytes, not resolved-file bytes."""
    accepted = configuration.get("accepted_artifact_inputs", [])
    if not any(entry == {"configuration_id": producer["id"],
                         "configuration_sha256": producer["sha256"],
                         "artifact_type": artifact_type} for entry in accepted):
        raise DependencyError(
            f"Configuration does not accept selected producer Configuration/Artifact: {artifact_type}"
        )


def effective_edges(nodes, document):
    """Replace control edges, but reconstruct compulsory typed data edges."""
    operations = [node["operation"] for node in nodes]
    if set(operations) != set(document["eda_scope"]):
        raise DependencyError("dependency override EDA Scope differs from selected Dataset/Plan scope")
    predecessors = _predecessors(document)
    edges = {(entry["upstream"], entry["downstream"]): dict(entry) for entry in document["edges"]}
    for consumer, producer, _ in artifact_sources(nodes):
        if consumer["operation"] == "implementation" and producer["operation"] != "synthesis":
            raise DependencyError("Implementation artifact must be produced by Synthesis")
        pair = (producer["operation"], consumer["operation"])
        if pair not in edges:
            predecessors[consumer["operation"]].append(producer["operation"])
        edges[pair] = {"upstream": pair[0], "downstream": pair[1], "condition": "artifact"}
    if "implementation" in operations and edges.get(("synthesis", "implementation"), {}).get("condition") != "artifact":
        raise DependencyError("Implementation requires a mandatory Synthesis artifact edge")
    ordered = sorted(edges.values(), key=lambda edge: (operations.index(edge["downstream"]), operations.index(edge["upstream"])))
    _acyclic(predecessors)
    return ordered


def apply(nodes, document):
    edges = effective_edges(nodes, document)
    ids = {node["operation"]: node["node_id"] for node in nodes}
    for node in nodes:
        node["depends_on"] = [ids[edge["upstream"]] for edge in edges if edge["downstream"] == node["operation"]]
    return edges


def _configuration_document(nodes, declarations):
    operations = [node["operation"] for node in nodes]
    if not declarations or set(declarations) - set(operations):
        raise DependencyError("Configuration dependencies name an Operation outside EDA Scope")
    edges = []
    for operation, incoming in declarations.items():
        edges.extend({**entry, "downstream": operation} for entry in incoming)
    return {"schema_version": 1, "eda_scope": operations, "edges": edges}


def apply_configurations(nodes, configurations):
    """Only Configuration incoming edges plus mandatory typed artifact edges."""
    declarations = {node['operation']: copy.deepcopy(configurations[node['operation']].get('dependencies', []))
                    for node in nodes}
    document = _configuration_document(nodes, declarations)
    return {'declarations': declarations,
            'effective_edges': apply(nodes, document)}


def resolved_edges(plan):
    """One scheduler/query view for both sources of typed control conditions."""
    return plan.get("dependency_override", plan.get("configuration_dependencies", {})).get("effective_edges", [])


def verify_configuration(plan, operation, configuration):
    """The execution's frozen Configuration must agree with its frozen graph."""
    if "configuration_dependencies" not in plan:
        return
    declarations = plan["configuration_dependencies"]["declarations"]
    if declarations.get(operation) != configuration.get("dependencies", []):
        raise DependencyError(f"frozen dependency graph disagrees with Configuration for {operation}")


def validate_resolved(document):
    if "dependency_override" in document:
        metadata = document["dependency_override"]
        expected = reference(metadata["document"], document["eda_run_id"])
        if metadata["source"] != expected or metadata["origin"] != "user-supplied":
            raise DependencyError("dependency override source identity mismatch")
        control = metadata["document"]
    else:
        metadata = document["configuration_dependencies"]
        control = _configuration_document(document["nodes"], metadata["declarations"])
    edges = effective_edges(document["nodes"], control)
    if metadata["effective_edges"] != edges:
        raise DependencyError("effective dependencies disagree with requested control and required artifact edges")
    ids = {node["operation"]: node["node_id"] for node in document["nodes"]}
    for node in document["nodes"]:
        expected_dependencies = [ids[edge["upstream"]] for edge in edges if edge["downstream"] == node["operation"]]
        if node["depends_on"] != expected_dependencies:
            raise DependencyError("resolved node dependencies disagree with frozen dependency graph")
