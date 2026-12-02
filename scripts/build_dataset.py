#!/usr/bin/env python3
"""Build, validate and inspect SiliconGym Datasets and their Registry."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import hashlib
import sys
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import yaml

from veriloggym._runtime import project_paths
from veriloggym._runtime.file_io import atomic_write_bytes as _atomic_write
from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym.contracts import normalize_eda_scope
from veriloggym.registry import DEFAULT_REGISTRY_PATH, RegistryInstance
from veriloggym.dataset_registry import (
    DatasetRegistry, DatasetError, ADMISSION_FACETS, DEFAULT_QUALIFICATION_INDEX_PATH,
    SPLIT_ORDER, _validate_identifiers, _validate_selection_values, _claim_subdesign_split,
    validate_resolved_dataset,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = project_paths.data_root(REPO_ROOT)


def _seed_rank(seed: int, namespace: str, value: str) -> bytes:
    payload = f"veriloggym-dataset-v1\0{seed}\0{namespace}\0{value}".encode("utf-8")
    return hashlib.sha256(payload).digest()


def _assign_subdesign_groups(
    groups: Mapping[tuple[str, str], Sequence[RegistryInstance]],
    split_counts: Mapping[str, int],
    seed: int,
) -> dict[tuple[str, str], str]:
    split_names = tuple(name for name in SPLIT_ORDER if name in split_counts)
    ordered_groups = tuple(
        sorted(
            groups,
            key=lambda key: (
                _seed_rank(seed, "group-order", "\0".join(key)),
                key,
            ),
        )
    )
    sizes = tuple(len(groups[key]) for key in ordered_groups)
    suffix_capacity = [0] * (len(sizes) + 1)
    for index in range(len(sizes) - 1, -1, -1):
        suffix_capacity[index] = suffix_capacity[index + 1] + sizes[index]
    requested = tuple(split_counts[name] for name in split_names)

    @lru_cache(maxsize=None)
    def search(index: int, capacities: tuple[int, ...]):
        deficits = tuple(
            max(0, requested[position] - capacities[position])
            for position in range(len(split_names))
        )
        if not any(deficits):
            return ()
        if index >= len(ordered_groups):
            return None
        remaining_groups = len(ordered_groups) - index
        if remaining_groups < sum(deficit > 0 for deficit in deficits):
            return None
        if sum(deficits) > suffix_capacity[index]:
            return None
        if any(deficit > suffix_capacity[index] for deficit in deficits):
            return None

        group_key = ordered_groups[index]
        group_label = "\0".join(group_key)
        candidate_splits = [
            position for position, deficit in enumerate(deficits) if deficit > 0
        ]
        candidate_splits.sort(
            key=lambda position: (
                _seed_rank(
                    seed,
                    "group-assignment",
                    f"{group_label}\0{split_names[position]}",
                ),
                split_names[position],
            )
        )
        for position in candidate_splits:
            updated = list(capacities)
            updated[position] = min(
                requested[position], updated[position] + sizes[index]
            )
            suffix = search(index + 1, tuple(updated))
            if suffix is not None:
                return ((group_key, split_names[position]),) + suffix
        suffix = search(index + 1, capacities)
        if suffix is not None:
            return ((group_key, None),) + suffix
        return None

    result = search(0, tuple(0 for _ in split_names))
    if result is None:
        rendered_counts = ", ".join(
            f"{name}={split_counts[name]}" for name in split_names
        )
        raise DatasetError(
            "eligible Instances cannot satisfy Subdesign-disjoint split counts "
            f"({rendered_counts}); available {len(groups)} Subdesign groups and "
            f"{sum(len(entries) for entries in groups.values())} Instances"
        )
    assignments = {key: split for key, split in result if split is not None}
    # The protocol assigns the complete eligible Subdesign groups before it
    # samples exact split counts.  The feasibility search may stop as soon as
    # every split has enough capacity, so place every remaining group using a
    # stable seed-derived rank before sampling.
    for group_key in ordered_groups:
        if group_key in assignments:
            continue
        group_label = "\0".join(group_key)
        assignments[group_key] = min(
            split_names,
            key=lambda split_name: (
                _seed_rank(
                    seed,
                    "remaining-group-assignment",
                    f"{group_label}\0{split_name}",
                ),
                split_name,
            ),
        )
    return assignments


def _eligible_instances(
    registry: DatasetRegistry,
    *,
    types: tuple[str, ...],
    designs: tuple[str, ...] | None,
    eda_scope: tuple[str, ...],
    usage: str,
) -> tuple[list[RegistryInstance], list[str]]:
    candidates, rejected = [], []
    for entry in sorted(registry.instances.values(), key=lambda entry: entry.instance_id):
        check = registry.check_instance(entry.instance_id, eda_scope, usage,
                                        types=types, designs=designs)
        # A policy rejection may be skipped. A broken definition or proof is
        # an invalid data pack and must still abort automatic construction.
        if check.definition_error is not None:
            raise check.definition_error
        if check.qualification_error is not None:
            raise check.qualification_error
        if check.error is None:
            candidates.append(entry)
        elif check.qualifications is not None:
            rejected.append(check.error)
    return candidates, rejected


def build_automatic_dataset(
    registry: DatasetRegistry,
    *,
    dataset_id: str,
    usage: str,
    types: Iterable[str],
    eda_scope: Iterable[str],
    split_counts: Mapping[str, int],
    seed: int,
    designs: Iterable[str] | None = None,
    train_only: bool = False,
) -> dict[str, Any]:
    try:
        PROTOCOL._validate_identifier_value(dataset_id, "dataset_id")
    except PROTOCOL.ProtocolValidationError as exc:
        raise DatasetError(str(exc)) from exc
    if usage not in ADMISSION_FACETS:
        raise DatasetError(
            "usage must be one of: " + ", ".join(sorted(ADMISSION_FACETS))
        )
    if usage == "qualification" and "qualification" not in dataset_id.split("-"):
        raise DatasetError(
            "usage=qualification requires 'qualification' as a dataset_id token"
        )
    canonical_types = _validate_identifiers(types, "types")
    canonical_designs = (
        _validate_identifiers(designs, "designs") if designs is not None else None
    )
    _validate_selection_values(
        registry, types=canonical_types, designs=canonical_designs
    )
    try:
        canonical_scope = normalize_eda_scope(eda_scope)
    except PROTOCOL.ProtocolValidationError as exc:
        raise DatasetError(str(exc)) from exc
    if not isinstance(seed, int) or isinstance(seed, bool) or not 0 <= seed <= 2**63 - 1:
        raise DatasetError("seed must be an integer between 0 and 2^63-1")
    unknown_splits = sorted(set(split_counts) - set(SPLIT_ORDER))
    if unknown_splits:
        raise DatasetError("unknown Dataset splits: " + ", ".join(unknown_splits))
    if train_only and set(split_counts) != {"train"}:
        raise DatasetError("train-only Dataset requires exactly the train split")
    if not train_only and ("train" not in split_counts or "test" not in split_counts):
        raise DatasetError("automatic Dataset requires train and test counts")
    canonical_counts: dict[str, int] = {}
    for split_name in SPLIT_ORDER:
        if split_name not in split_counts:
            continue
        count = split_counts[split_name]
        if not isinstance(count, int) or isinstance(count, bool) or count < 1:
            raise DatasetError(f"{split_name} count must be a positive integer")
        canonical_counts[split_name] = count

    eligible, rejected = _eligible_instances(
        registry,
        types=canonical_types,
        designs=canonical_designs,
        eda_scope=canonical_scope,
        usage=usage,
    )
    if not eligible:
        design_text = (
            " across all Designs"
            if canonical_designs is None
            else " in Designs " + ",".join(canonical_designs)
        )
        detail = ""
        if rejected:
            detail = "; Qualification rejections: " + " | ".join(rejected)
        raise DatasetError(
            "no admitted Instances match Types "
            f"{','.join(canonical_types)}, EDA Scope {','.join(canonical_scope)}, "
            f"and usage={usage}{design_text}{detail}"
        )
    groups: dict[tuple[str, str], list[RegistryInstance]] = {}
    for entry in eligible:
        groups.setdefault(entry.subdesign_key, []).append(entry)
    assignments = _assign_subdesign_groups(groups, canonical_counts, seed)

    selected: dict[str, list[RegistryInstance]] = {
        name: [] for name in canonical_counts
    }
    for group_key, split_name in assignments.items():
        selected[split_name].extend(groups[group_key])
    for split_name, count in canonical_counts.items():
        ranked = sorted(
            selected[split_name],
            key=lambda entry: (
                _seed_rank(seed, f"sample-{split_name}", entry.instance_id),
                entry.instance_id,
            ),
        )
        selected[split_name] = sorted(
            ranked[:count], key=lambda entry: entry.instance_id
        )

    document: dict[str, Any] = {
        "schema_version": 1,
        "dataset_id": dataset_id,
        "usage": usage,
        "mode": "automatic",
        "types": list(canonical_types),
    }
    if canonical_designs is not None:
        document["designs"] = list(canonical_designs)
    document.update(
        {
            "eda_scope": list(canonical_scope),
            "seed": seed,
            "split_policy": "subdesign-disjoint",
            "split_counts": canonical_counts,
            "splits": {
                split_name: [
                    {
                        "id": entry.instance_id,
                        "definition_sha256": entry.definition_sha256,
                    }
                    for entry in selected[split_name]
                ]
                for split_name in canonical_counts
            },
        }
    )
    if train_only:
        document["split_mode"] = "train-only"
    # Members have already passed the live admission check above. Validate
    # the assembled document and split assignment without reading proofs again.
    try:
        PROTOCOL.validate_document("resolved-dataset", document)
    except PROTOCOL.ProtocolValidationError as exc:
        raise DatasetError(str(exc)) from exc
    group_owners = {}
    for split_name, entries in selected.items():
        for entry in entries:
            _claim_subdesign_split(group_owners, entry, split_name)
    return document


def canonical_dataset_bytes(document: Mapping[str, Any]) -> bytes:
    ordered: dict[str, Any] = {
        "schema_version": document["schema_version"],
        "dataset_id": document["dataset_id"],
        "usage": document["usage"],
        "mode": document["mode"],
        "types": sorted(document["types"]),
    }
    if "designs" in document:
        ordered["designs"] = sorted(document["designs"])
    if "split_mode" in document:
        ordered["split_mode"] = document["split_mode"]
    if 'upstream_split' in document:
        ordered['upstream_split'] = document['upstream_split']
    ordered.update(
        {
            "eda_scope": list(document["eda_scope"]),
            "seed": document["seed"],
            "split_policy": document["split_policy"],
            "split_counts": {
                name: document["split_counts"][name]
                for name in SPLIT_ORDER
                if name in document["split_counts"]
            },
            "splits": {
                name: [
                    {
                        "id": entry["id"],
                        "definition_sha256": entry["definition_sha256"],
                    }
                    for entry in document["splits"][name]
                ]
                for name in SPLIT_ORDER
                if name in document["splits"]
            },
        }
    )
    return yaml.safe_dump(
        ordered,
        sort_keys=False,
        allow_unicode=True,
        default_flow_style=False,
        width=100000,
    ).encode("utf-8")


def _resolve_cli_path(path: Path) -> Path:
    return project_paths.resolve_user_path(path, repo_root=REPO_ROOT)


def _default_output(dataset_id: str) -> Path:
    return DATA_ROOT / "datasets" / dataset_id / "dataset.yaml"


def _parse_operation_arguments(values: Sequence[str]) -> tuple[str, ...]:
    operations: list[str] = []
    for value in values:
        parts = value.split(",")
        if any(not part for part in parts):
            raise DatasetError(f"EDA Scope contains an empty Operation: {value!r}")
        operations.extend(parts)
    try:
        return normalize_eda_scope(operations)
    except PROTOCOL.ProtocolValidationError as exc:
        raise DatasetError(str(exc)) from exc


def _load_dataset(path: Path) -> Any:
    try:
        return PROTOCOL._load_document(path)
    except PROTOCOL.ProtocolValidationError as exc:
        raise DatasetError(str(exc)) from exc


def _add_common_output_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--output",
        type=Path,
        help="output path (default: data/datasets/<dataset-id>/dataset.yaml)",
    )
    parser.add_argument("--quiet", action="store_true", help="suppress success output")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--registry",
        type=Path,
        default=DEFAULT_REGISTRY_PATH,
        help="Instance Registry index (default: %(default)s)",
    )
    parser.add_argument(
        "--qualification-index",
        type=Path,
        default=DEFAULT_QUALIFICATION_INDEX_PATH,
        help="Qualification admission index (default: %(default)s)",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    automatic = subparsers.add_parser(
        "automatic", help="select and write a deterministic resolved Dataset"
    )
    automatic.add_argument("dataset_id")
    automatic.add_argument(
        "--usage",
        choices=tuple(sorted(ADMISSION_FACETS)),
        default="training",
        help="admission policy (default: %(default)s); qualification is explicitly not training-ready",
    )
    automatic.add_argument(
        "--type", dest="types", action="append", required=True,
        help="eligible Instance Type; repeat for OR union",
    )
    automatic.add_argument(
        "--design", dest="designs", action="extend", nargs="+", metavar="DESIGN",
        help="optional eligible Design allowlist; accept multiple names and repeat as needed",
    )
    automatic.add_argument(
        "--eda-scope", action="append", required=True,
        help="Operation; repeat or use a comma-separated canonical Scope",
    )
    automatic.add_argument("--train-count", type=int, required=True)
    automatic.add_argument("--test-count", type=int)
    automatic.add_argument("--train-only", action="store_true",
                           help="explicit training-only integration Dataset; no held-out evaluation claim")
    automatic.add_argument("--validation-count", type=int)
    automatic.add_argument("--seed", type=int, required=True)
    _add_common_output_options(automatic)

    for mode in ("manual", "semi-automatic"):
        mode_parser = subparsers.add_parser(
            mode,
            help=f"validate and canonically write a {mode} resolved Dataset",
        )
        mode_parser.add_argument("path", type=Path, help="user-authored resolved YAML")
        _add_common_output_options(mode_parser)

    validate = subparsers.add_parser("validate", help="read-only Dataset validation")
    validate.add_argument("path", type=Path)
    validate.add_argument("--quiet", action="store_true", help="suppress success output")
    inspect = subparsers.add_parser("inspect", help="read-only Registry/Dataset inspection as YAML")
    target = inspect.add_mutually_exclusive_group()
    target.add_argument('--instance', dest='instance_id', help='one registered Instance ID')
    target.add_argument('--dataset', type=Path, help='check every member using the Dataset policy')
    inspect.add_argument('--design', dest='designs', action='extend', nargs='+')
    inspect.add_argument('--type', dest='types', action='append')
    inspect.add_argument('--eda-scope', action='append', help='scope to check; otherwise each Instance default')
    inspect.add_argument('--usage', choices=tuple(ADMISSION_FACETS), help='catalog admission policy (default: training)')
    inspect.add_argument('--status', choices=('admitted', 'rejected'), help='filter displayed members, not Dataset validity')
    inspect.add_argument('--details', action='store_true', help='expand default configurations and qualification evidence')
    subparsers.add_parser('audit-qualifications', help='read-only verification of every indexed Qualification and its references')
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    registry_path = _resolve_cli_path(arguments.registry)
    qualification_index_path = _resolve_cli_path(arguments.qualification_index)
    try:
        registry = DatasetRegistry(
            REPO_ROOT, registry_path, qualification_index_path
        )
        if arguments.command == 'audit-qualifications':
            print(yaml.safe_dump(registry.audit_qualifications(), sort_keys=False), end='')
            return 0
        if arguments.command == 'inspect':
            report = registry.inspect(
                instance_id=arguments.instance_id,
                dataset=None if arguments.dataset is None else _load_dataset(_resolve_cli_path(arguments.dataset)),
                designs=arguments.designs, types=arguments.types,
                eda_scope=None if arguments.eda_scope is None else _parse_operation_arguments(arguments.eda_scope),
                usage=arguments.usage, status=arguments.status, details=arguments.details)
            print(yaml.safe_dump(report, sort_keys=False, allow_unicode=True), end='')
            return 0
        elif arguments.command == "automatic":
            counts: dict[str, int] = {
                "train": arguments.train_count,
            }
            if arguments.test_count is not None:
                counts["test"] = arguments.test_count
            if arguments.validation_count is not None:
                counts["validation"] = arguments.validation_count
            document = build_automatic_dataset(
                registry,
                dataset_id=arguments.dataset_id,
                usage=arguments.usage,
                types=arguments.types,
                designs=arguments.designs,
                eda_scope=_parse_operation_arguments(arguments.eda_scope),
                split_counts=counts,
                seed=arguments.seed,
                train_only=arguments.train_only,
            )
            output = (
                _resolve_cli_path(arguments.output)
                if arguments.output is not None
                else _default_output(document["dataset_id"])
            )
            _atomic_write(output, canonical_dataset_bytes(document))
            action = "wrote automatic"
        elif arguments.command in {"manual", "semi-automatic"}:
            source = _resolve_cli_path(arguments.path)
            document = _load_dataset(source)
            validate_resolved_dataset(
                document, registry, expected_mode=arguments.command
            )
            output = (
                _resolve_cli_path(arguments.output)
                if arguments.output is not None
                else _default_output(document["dataset_id"])
            )
            _atomic_write(output, canonical_dataset_bytes(document))
            action = f"wrote {arguments.command}"
        else:
            output = _resolve_cli_path(arguments.path)
            document = _load_dataset(output)
            validate_resolved_dataset(document, registry)
            action = "validated"
    except (ValueError, OSError) as exc:
        print(f"Dataset error: {exc}", file=sys.stderr)
        return 2
    if not arguments.quiet:
        print(
            f"{action} Dataset {document['dataset_id']} "
            f"({sum(document['split_counts'].values())} Instances): {output}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
