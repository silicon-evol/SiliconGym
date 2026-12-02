"""Dataset-side EDA choices, independent of sampling and Instance definitions.

Resolve caller files once when the Dataset is loaded. Sampled batches carry only
their own frozen selections, so serialization and later React rounds never
depend on a caller's current working directory or edits to the original files.
"""
from __future__ import annotations

import copy
import hashlib
from pathlib import Path
from typing import Any

import yaml

from collections.abc import Mapping

from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym._runtime.project_paths import REPO_ROOT
from veriloggym._runtime import configuration_resolver, evaluation_plan
from .types import GymError


def load(path: str | Path, dataset_path: Path, dataset: dict[str, Any]) -> dict[str, Any]:
    source = Path(path).expanduser()
    if not source.is_absolute():
        source = dataset_path.parent / source
    try:
        if source.is_symlink() or not source.is_file():
            raise GymError(f"EDA config is not a regular file: {source}")
        content = source.read_bytes()
        # Use the strict protocol loader (including duplicate-key rejection).
        document = yaml.load(content, Loader=PROTOCOL.ProtocolSafeLoader)
        PROTOCOL.validate_document("dataset-eda-config", document)
        dataset_ids = {entry["id"] for entries in dataset["splits"].values() for entry in entries}
        unknown = set(document["instances"]) - dataset_ids
        if unknown:
            raise GymError("EDA config names an Instance outside this Dataset: " + ", ".join(sorted(unknown)))
        frozen, resolved_inputs, input_paths = {}, {}, {}
        for instance_id, operations in document["instances"].items():
            if set(operations) - set(dataset["eda_scope"]):
                raise GymError(f"EDA config selects stages outside Dataset EDA Scope: {instance_id}")
            frozen[instance_id] = {}
            for operation, selection in operations.items():
                if "registered" in selection:
                    frozen[instance_id][operation] = copy.deepcopy(selection)
                    continue
                config_path = Path(selection["file"]).expanduser()
                if not config_path.is_absolute():
                    config_path = source.parent / config_path
                if config_path.is_symlink() or not config_path.is_file():
                    raise configuration_resolver.ConfigurationError(
                        "Configuration source must be a regular non-symlink file")
                # One load freezes one view per complete resolver input. Only
                # immutable bytes are shared; members keep independent dicts.
                key = (config_path.resolve(), REPO_ROOT.resolve(), None, True)
                if key not in resolved_inputs:
                    resolved = configuration_resolver.resolve(config_path, repo_root=REPO_ROOT, caller=True)
                    resolved_inputs[key] = (resolved.document['operation'], resolved.frozen_bytes(), resolved.metadata)
                selected_operation, data, _ = resolved_inputs[key]
                input_paths[config_path] = key
                if selected_operation != operation:
                    raise GymError(f"EDA config file Operation disagrees for {instance_id}:{operation}")
                frozen[instance_id][operation] = {
                    "content": data.decode("utf-8"), "sha256": hashlib.sha256(data).hexdigest(),
                }
        # Reuse the resolver's own source/inheritance checks at the operation
        # boundary, rather than trusting paths or inventing another verifier.
        for config_path, key in input_paths.items():
            current = configuration_resolver.resolve(config_path, repo_root=REPO_ROOT, caller=True)
            _, data, metadata = resolved_inputs[key]
            if current.frozen_bytes() != data or current.metadata != metadata:
                raise GymError(f"Dataset EDA Configuration changed while loading: {config_path}")
        return {"source_sha256": hashlib.sha256(content).hexdigest(), "instances": frozen}
    except GymError:
        raise
    except (OSError, ValueError, yaml.YAMLError, PROTOCOL.ProtocolValidationError,
            configuration_resolver.ConfigurationError) as exc:
        raise GymError(f"invalid Dataset EDA config: {exc}") from exc


def for_items(snapshot: dict[str, Any] | None, items: list[dict[str, Any]]) -> dict[str, Any] | None:
    if snapshot is None:
        return None
    ids = {item["instance_id"] for item in items}
    return {"source_sha256": snapshot["source_sha256"], "instances": {
        key: copy.deepcopy(value) for key, value in snapshot["instances"].items() if key in ids
    }}


def select(batch: dict, registered: Mapping | None = None, custom: Mapping | None = None,
           *, repo_root: Path = REPO_ROOT) -> dict[str, evaluation_plan.ConfigurationSelection]:
    """Merge batch snapshots and explicit arguments once per unique Instance.

    Explicit choices win per Operation, including switching between registered
    and custom selections. Caller paths are consumed here and never dispatched.
    """
    registered = {} if registered is None else registered
    custom = {} if custom is None else custom
    for label, values in (("registered_configurations", registered), ("custom_configurations", custom)):
        if not isinstance(values, Mapping) or any(not isinstance(key, str) for key in values):
            raise GymError(f"{label} must be an Instance mapping with string IDs")
    instance_ids = {item["instance_id"] for item in batch["items"]}
    unknown = (set(registered) | set(custom)) - instance_ids
    if unknown:
        raise GymError("Configuration selection names an Instance outside this batch: " + ", ".join(sorted(unknown)))
    result = {}
    for instance_id in sorted(instance_ids):
        per_registered, per_custom = registered.get(instance_id, {}), custom.get(instance_id, {})
        if not isinstance(per_registered, Mapping) or not isinstance(per_custom, Mapping):
            raise GymError(f"Configuration selections for {instance_id} must be Operation mappings")
        try:
            frozen = {operation: configuration_resolver.FrozenConfiguration.from_path(path, repo_root=repo_root)
                      for operation, path in per_custom.items()}
            registered_ids = dict(per_registered)
            for operation, selection in batch.get("eda_config", {}).get("instances", {}).get(instance_id, {}).items():
                if operation in registered_ids or operation in frozen:
                    continue
                if "registered" in selection:
                    registered_ids[operation] = selection["registered"]
                else:
                    data = selection["content"].encode("utf-8")
                    if configuration_resolver.digest(data) != selection["sha256"]:
                        raise GymError("Dataset Configuration snapshot hash mismatch")
                    frozen[operation] = configuration_resolver.FrozenConfiguration(data)
            selected = evaluation_plan.ConfigurationSelection(registered_ids, frozen)
            if (set(selected.registered) | set(selected.custom)) - set(batch["eda_scope"]):
                raise GymError("Configuration selection is outside EDA Scope")
            result[instance_id] = selected
        except (configuration_resolver.ConfigurationError, evaluation_plan.RuntimeProtocolError) as exc:
            raise GymError(f"invalid EDA configuration for {instance_id}: {exc}") from exc
    return result
