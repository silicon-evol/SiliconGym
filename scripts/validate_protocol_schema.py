#!/usr/bin/env python3
"""Validate SiliconGym core documents, optional views, and EDA evidence."""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import copy
import csv
import json
import hashlib
import math
import re
import sys
import threading
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urldefrag, urljoin

from veriloggym.contracts import (
    STAGE_TABLE_HEADER, OBSERVATION_TABLE_HEADER,
    require_acyclic,
    IDENTIFIER_RE, OPERATION_ORDER, ProtocolValidationError,
    validate_instance_id as _validate_instance_id,
    validate_relative_path as _validate_relative_path,
    validate_identifier_value as _validate_identifier_value,
)
from veriloggym._runtime import file_io
from veriloggym._runtime.file_io import unique_json_object as _construct_unique_json_object

try:
    import yaml  # type: ignore[import-untyped]
except ImportError as exc:  # pragma: no cover - exercised only on incomplete hosts
    print(
        "protocol validation requires PyYAML, jsonschema, and referencing: "
        f"{exc}",
        file=sys.stderr,
    )
    raise SystemExit(2) from exc


REPO_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = REPO_ROOT / "protocol" / "schemas"
CATALOG_DIR = REPO_ROOT / "protocol" / "catalogs"
CORE_SCHEMA_FILES = {
    "agent-interface": "agent-interface.schema.json",
    "source-bindings": "source-bindings.schema.json",
    "provenance": "provenance.schema.json",
    "evaluation-policy": "evaluation-policy.schema.json",
    "dependency-override": "resolved-evaluation-plan.schema.json#/$defs/dependencyOverride",
    "artifact-manifest": "artifact-manifest.schema.json",
    "batch-feedback": "batch-feedback.schema.json",
    "gym-request": "gym-request.schema.json",
    "request-fault": "request-fault.schema.json",
    "request-result": "request-result.schema.json",
    "runtime-timing": "common.schema.json#/$defs/runtimeTiming",
    "dataset-batch": "dataset-batch.schema.json",
    "dataset-eda-config": "dataset-batch.schema.json#/$defs/edaConfiguration",
    "definition-dependency-manifest": "definition-dependency-manifest.schema.json",
    "instance": "instance.schema.json",
    "configuration": "configuration.schema.json",
    "configuration-inheritance": "common.schema.json#/$defs/configurationInheritance",
    "configuration-bundle": "configuration.schema.json#/$defs/frozenBundle",
    "diagnostic-item": "diagnostic-item.schema.json",
    "evidence-identity": "evidence-identity.schema.json",
    "metric-catalog": "metric-catalog.schema.json",
    "unit-catalog": "unit-catalog.schema.json",
    "retention-catalog": "retention-catalog.schema.json",
    "evaluation-plan": "evaluation-plan.schema.json",
    "resolved-evaluation-plan": "resolved-evaluation-plan.schema.json",
    "workspace": "workspace.schema.json",
    "record": "record.schema.json",
    "model-run": "model-run.schema.json",
    "trajectory-handle": "common.schema.json#/$defs/trajectoryHandle",
    "candidate-validation": "candidate-validation.schema.json",
    "execution": "execution.schema.json",
    "resolved-configuration": "resolved-configuration.schema.json",
    "retention-policy": "retention-policy.schema.json",
    "resolved-dataset": "resolved-dataset.schema.json",
    "eda-run-event": "eda-run-event.schema.json",
    "operation-feedback": "operation-feedback.schema.json",
    "scope-feedback": "scope-feedback.schema.json",
    "operation-result": "operation-result.schema.json",
    "scope-result": "scope-result.schema.json",
    "environment-deployment": "environment-deployment.schema.json",
    "environment-resolution": "environment-resolution.schema.json",
    "environment-preflight": "environment-preflight.schema.json",
}

# Optional groups are loaded only when one of their document kinds is used.
# Stable kind names and canonical $id URIs are independent of disk layout.
EXTENSION_SCHEMA_FILES = {
    "feedback": {
        "public-feedback": "extensions/feedback/feedback.schema.json#/$defs/publication",
        "feedback-history": "extensions/feedback/feedback.schema.json#/$defs/history",
        "feedback-composition": "extensions/feedback/feedback.schema.json#/$defs/composition",
        "feedback-bundle": "extensions/feedback/feedback.schema.json#/$defs/bundle",
    },
    "hf": {
        "public-instance": "extensions/hf/public-instance.schema.json",
        "hf-export": "extensions/hf/hf-export.schema.json",
    },
}
# Governance is required by qualification/training admission, but not by every
# runtime document. Its validators load when those checks are performed.
GOVERNANCE_SCHEMA_FILES = {
    "qualification-result": "governance/qualification.schema.json#/$defs/certificate",
    "agent-view-audit": "governance/qualification.schema.json#/$defs/agentViewAudit",
}
SCHEMA_FILES = {
    **CORE_SCHEMA_FILES,
    **{kind: path for group in EXTENSION_SCHEMA_FILES.values() for kind, path in group.items()},
    **GOVERNANCE_SCHEMA_FILES,
}

CUSTOM_FILE_KINDS = (
    "diagnostic-list",
    "eda-run-log",
    "evidence-bundle",
    "observation-table",
    "stage-table",
)

EXECUTION_BIND_EVENTS = frozenset({'execution-created', 'execution-reused'})
EXECUTION_TERMINAL_EVENTS = frozenset({'execution-terminal', 'execution-reused'})

EDA_RUN_HEADER = (
    "schema_version",
    "event_seq",
    "eda_run_id",
    "event",
    "timestamp",
    "status",
    "requested_scope",
    "evaluation_plan_id",
    "evaluation_plan_sha256",
    "resolved_plan_path",
    "resolved_plan_sha256",
    "expected_operations",
    "execution_id",
    "operation",
    "failure_kind",
    "retention_policy_path",
    "retention_policy_sha256",
    "scope_feedback_path",
    "scope_feedback_sha256",
)
SECRET_KEY_RE = re.compile(
    r"(?:^|[_-])(?:password|passwd|token|credential|api[_-]?key|access[_-]?key|"
    r"private[_-]?key|"
    r"license[_-]?(?:key|secret)|secret)(?:$|[_-])",
    re.IGNORECASE,
)
SECRET_VALUE_RE = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----|(?:password|token|secret)=\S+",
    re.IGNORECASE,
)
SECRET_CONTAINER_KEYS = {"secret_refs"}
METRIC_ID_RE = re.compile(r"^[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*$")
UNIT_RE = re.compile(r"^[A-Za-z0-9%][A-Za-z0-9%._/^*+-]*$")
EXTENSION_METRIC_RE = re.compile(r"^(?:tool|task|user|legacy)\.[a-z0-9].*$")
EXTENSION_UNIT_RE = re.compile(r"^(?:tool|task|user|legacy)\.[A-Za-z0-9].*$")
EXTENSION_RETENTION_RE = re.compile(
    r"^keep-(?:tool|task|user)-[a-z0-9]+(?:-[a-z0-9]+)*$"
)


ProtocolSafeLoader = file_io.safe_yaml_loader()


_INITIALIZE_LOCK = threading.RLock()
_SCHEMA_READY = False
_CATALOG_READY = False
_CHECKED_SCHEMAS: set[str] = set()
_SCHEMA_NAMES_BY_ID: dict[str, str] = {}
# Some deployment hosts provide jsonschema but not its newer ``referencing``
# dependency.  Keep the strict schema checks usable there with the legacy
# resolver shipped by jsonschema; this flag is host-runtime state and is not a
# protocol or training-identity setting.
_LEGACY_SCHEMA_RESOLVER = False


def _ensure_schema_types() -> None:
    # Table producers only need field names. Importing the module must not load
    # jsonschema or compile the entire protocol for each short-lived producer.
    if 'Draft202012Validator' in globals():
        return
    with _INITIALIZE_LOCK:
        if 'Draft202012Validator' not in globals():
            from jsonschema import Draft202012Validator, FormatChecker
            global _LEGACY_SCHEMA_RESOLVER
            try:
                from referencing import Registry, Resource
            except ImportError:
                # Ubuntu's system jsonschema can still validate Draft 2020-12
                # documents through RefResolver.  We keep the same local
                # schema closure and format checks below; only resource
                # registration uses the compatibility path.
                Registry = Resource = None
                _LEGACY_SCHEMA_RESOLVER = True
            missing = {'date-time', 'uri'} - FormatChecker.checkers.keys()
            if missing and _LEGACY_SCHEMA_RESOLVER:
                # jsonschema's system package on the deployment host omits
                # the optional RFC format packages.  Keep the two protocol
                # formats that the frozen schemas require instead of silently
                # disabling format validation.
                from urllib.parse import urlsplit

                if 'date-time' in missing:
                    @FormatChecker.cls_checks('date-time')
                    def _legacy_date_time(value):
                        if not isinstance(value, str) or 'T' not in value:
                            return False
                        try:
                            parsed = datetime.fromisoformat(value[:-1] + '+00:00'
                                                            if value.endswith('Z') else value)
                        except ValueError:
                            return False
                        return parsed.tzinfo is not None

                if 'uri' in missing:
                    @FormatChecker.cls_checks('uri')
                    def _legacy_uri(value):
                        if not isinstance(value, str) or not value:
                            return False
                        if any(ord(char) < 0x20 or char in ' <>"{}|\\^`' for char in value):
                            return False
                        return bool(urlsplit(value).scheme)
                missing = {'date-time', 'uri'} - FormatChecker.checkers.keys()
            if missing:
                raise ProtocolValidationError('Missing required format checks: ' + ', '.join(sorted(missing))
                    + '; install SiliconGym with `python3 -m pip install -e .`')
            globals().update(Draft202012Validator=Draft202012Validator,
                             FormatChecker=FormatChecker, Registry=Registry, Resource=Resource)


def _schema_resource_ids(value: Any, base: str = "") -> Iterable[str]:
    """Include embedded resources so folded schemas keep their original IDs."""
    if isinstance(value, dict):
        if "$id" in value:
            if not isinstance(value["$id"], str):
                raise ProtocolValidationError("schema $id must be a string")
            base = urljoin(base, value["$id"])
            yield base
        for child in value.values():
            yield from _schema_resource_ids(child, base)
    elif isinstance(value, list):
        for child in value:
            yield from _schema_resource_ids(child, base)


def _schema_names_by_id(schemas: dict[str, dict[str, Any]]) -> dict[str, str]:
    names: dict[str, str] = {}
    for name, schema in schemas.items():
        for identifier in _schema_resource_ids(schema):
            if identifier in names:
                raise ProtocolValidationError(f"duplicate schema $id: {identifier}")
            names[identifier] = name
    return names


def _load_schema_set(directory: Path | None = None) -> tuple[dict[str, dict[str, Any]], Any, dict[str, str]]:
    _ensure_schema_types()
    schemas: dict[str, dict[str, Any]] = {}
    registry = {} if _LEGACY_SCHEMA_RESOLVER else Registry()
    # Deliberately non-recursive: broken or absent optional groups cannot stop
    # core validation. They are loaded and checked when explicitly requested.
    directory = SCHEMA_DIR if directory is None else directory
    for schema_path in sorted(directory.glob("*.schema.json")):
        with schema_path.open(encoding="utf-8") as stream:
            schema = json.load(stream)
        schema_id = schema.get("$id")
        if not isinstance(schema_id, str):
            raise ProtocolValidationError(f"schema has no $id: {schema_path}")
        schemas[schema_path.relative_to(SCHEMA_DIR).as_posix()] = schema
        if _LEGACY_SCHEMA_RESOLVER:
            registry[schema_id] = schema
        else:
            registry = registry.with_resource(schema_id, Resource.from_contents(schema))
    names = _schema_names_by_id(schemas)
    return schemas, registry if _LEGACY_SCHEMA_RESOLVER else registry.crawl(), names


def _ensure_schema_set(schema_name: str | None = None) -> None:
    global _SCHEMA_READY, SCHEMAS, SCHEMA_REGISTRY, _SCHEMA_NAMES_BY_ID
    if _SCHEMA_READY and (schema_name is None or schema_name in SCHEMAS):
        return
    with _INITIALIZE_LOCK:
        if not _SCHEMA_READY:
            SCHEMAS, SCHEMA_REGISTRY, _SCHEMA_NAMES_BY_ID = _load_schema_set()
            _SCHEMA_READY = True
        if schema_name is not None and schema_name not in SCHEMAS:
            directory = Path(schema_name).parent
            if directory == Path("."):
                raise ProtocolValidationError(f"missing schema file: {schema_name}")
            extra, extra_registry, extra_names = _load_schema_set(SCHEMA_DIR / directory)
            if schema_name not in extra:
                raise ProtocolValidationError(f"missing schema file: {schema_name}")
            for identifier in extra_names:
                if identifier in _SCHEMA_NAMES_BY_ID:
                    raise ProtocolValidationError(f"duplicate schema $id: {identifier}")
            schemas = {**SCHEMAS, **extra}
            names = {**_SCHEMA_NAMES_BY_ID, **extra_names}
            registry = ({**SCHEMA_REGISTRY, **extra_registry}
                        if _LEGACY_SCHEMA_RESOLVER
                        else SCHEMA_REGISTRY.combine(extra_registry))
            # Publish one complete group, after duplicate-ID checks succeed.
            SCHEMAS, SCHEMA_REGISTRY, _SCHEMA_NAMES_BY_ID = schemas, registry, names


def _schema_references(value: Any, base: str) -> Iterable[str]:
    if isinstance(value, dict):
        base = urljoin(base, value.get('$id', ''))
        for key, child in value.items():
            if key in {'$ref', '$dynamicRef'}:
                yield urldefrag(urljoin(base, child))[0]
            else:
                yield from _schema_references(child, base)
    elif isinstance(value, list):
        for child in value:
            yield from _schema_references(child, base)


@lru_cache(maxsize=1)
def _schema_checker_identity() -> dict[str, Any]:
    """Bind preflight reuse to the checker and its installed validator versions."""
    from importlib.metadata import version

    _ensure_schema_types()
    return {
        "kind": "protocol-schema-self-check",
        "checker_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "python": sys.version,
        "packages": {name: _package_version(name) for name in
                     ("jsonschema", "referencing", "jsonschema-specifications", "attrs", "rpds-py",
                      "rfc3339-validator", "rfc3986-validator")},
        "meta_schema": Draft202012Validator.META_SCHEMA,
    }


def _package_version(name: str) -> str | None:
    """Return an installed package version without making optional deps fatal."""
    from importlib.metadata import PackageNotFoundError, version
    try:
        return version(name)
    except PackageNotFoundError:
        return None


def _check_schema_definitions(schemas: dict[str, dict[str, Any]]) -> None:
    """Reuse only host-private success for these exact frozen rule contents.

    Candidate/document validation is never cached here. Missing dependencies,
    unwritable/unsafe caches and corrupt receipts fall back to full self-checks.
    As with the tool preflight store, the host owner is trusted; neither this
    directory nor the host environment may be exposed to candidate containers.
    """
    def check():
        for schema in schemas.values():
            Draft202012Validator.check_schema(schema)
        return sorted(schemas)

    def validate(checked):
        if checked != sorted(schemas):
            raise ValueError('Schema preflight receipt differs from checked definitions')

    # Keep table producers and import-only clients independent of cache/locking
    # dependencies. Unsupported hosts take the ordinary, equally strict path.
    try:
        import os
        import tempfile
        from veriloggym._runtime import tool_preflight_cache as cache
        binding = {**_schema_checker_identity(), "schemas": schemas}
    except ImportError:
        check()
        return
    try:
        # Scheduler sets VG_WORK_DIR after Configuration environment overrides.
        # Its parent is host-private, unlike each Execution's isolated TMPDIR.
        work_dir = os.environ.get('VG_WORK_DIR')
        if work_dir:
            if not Path(work_dir).is_absolute():
                raise cache.CacheError('Schema preflight requires an absolute workspace path')
            root = Path(work_dir).parent / '.schema-preflight-cache'
        else:
            root = Path(tempfile.gettempdir()) / f'silicongym-schema-preflight-{os.getuid()}'
        cache.resolve(root, binding, check, validate, result_key='checked_schemas',
                      still_current=lambda: True)  # Process-owned frozen definitions.
    except (OSError, cache.CacheError):
        check()


def _check_schema_closure(schema_name: str) -> None:
    """Check the selected schema AND transitive local references once/process.

    Unrelated protocol definitions are checked by the all-schema authoring test,
    not at every EDA log producer's startup. No document validation is omitted.
    Like the previous eager loader, schemas are process-owned frozen definitions.
    """
    _ensure_schema_set(schema_name)
    with _INITIALIZE_LOCK:
        pending, checked = [schema_name], set()
        while pending:
            name = pending.pop()
            if name in _CHECKED_SCHEMAS or name in checked:
                continue
            schema = SCHEMAS[name]
            checked.add(name)
            for identifier in _schema_references(schema, schema['$id']):
                if identifier not in _SCHEMA_NAMES_BY_ID:
                    raise ProtocolValidationError(f'unknown local schema reference: {identifier}')
                pending.append(_SCHEMA_NAMES_BY_ID[identifier])
        if checked:
            _check_schema_definitions({name: SCHEMAS[name] for name in sorted(checked)})
        _CHECKED_SCHEMAS.update(checked)


@lru_cache(maxsize=None)
def _schema_validator(kind: str):
    schema_name, fragment = urldefrag(SCHEMA_FILES[kind])
    _check_schema_closure(schema_name)
    schema = SCHEMAS[schema_name]
    if _LEGACY_SCHEMA_RESOLVER:
        from jsonschema import RefResolver
        resolver = RefResolver.from_schema(schema, store=SCHEMA_REGISTRY)
        if fragment:
            with resolver.resolving("#" + fragment) as selected:
                schema = selected
        return Draft202012Validator(schema, resolver=resolver,
                                    format_checker=FormatChecker())
    if fragment:
        schema = SCHEMA_REGISTRY.resolver(base_uri=schema["$id"]).lookup("#" + fragment).contents
    return Draft202012Validator(schema, registry=SCHEMA_REGISTRY,
                                format_checker=FormatChecker())


def __getattr__(name: str):
    # Retain public module attributes for existing Runtime/collector consumers.
    # Internal users explicitly initialize before accessing these globals.
    if name in {'Draft202012Validator', 'FormatChecker', 'Registry', 'Resource'}:
        _ensure_schema_types()
    elif name in {'SCHEMAS', 'SCHEMA_REGISTRY'}:
        _ensure_schema_set()
    elif name in {'DEFAULT_UNIT_CATALOG', 'DEFAULT_METRIC_CATALOG', 'DEFAULT_RETENTION_CATALOG',
                  'DEFAULT_UNIT_BY_ID', 'DEFAULT_METRIC_BY_ID', 'DEFAULT_RETENTION_BY_KEY',
                  'DEFAULT_RETENTION_ALIAS_BY_KEY'}:
        _ensure_catalogs()
    else:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    return globals()[name]


def _format_path(parts: Iterable[Any]) -> str:
    result = "$"
    for part in parts:
        if isinstance(part, int):
            result += f"[{part}]"
        else:
            result += f".{part}"
    return result


def _validate_json_schema(kind: str, document: Any) -> None:
    validator = _schema_validator(kind)
    errors = sorted(
        validator.iter_errors(document), key=lambda error: list(error.absolute_path)
    )
    if errors:
        rendered = []
        for error in errors[:12]:
            rendered.append(f"{_format_path(error.absolute_path)}: {error.message}")
        if len(errors) > 12:
            rendered.append(f"... and {len(errors) - 12} more schema errors")
        raise ProtocolValidationError("\n".join(rendered))


@lru_cache(maxsize=256)
def _parsed_content(text: str, json_format: bool, kind: str | None) -> Any:
    """Cache parsing/type checks by exact input and kind, never file metadata."""
    document = file_io.parse_document(text, json_format)
    if kind is not None:
        _validate_json_compatible(document)
        _validate_document_uncached(kind, document)
    return document


def _parse_text(text: str, json_format: bool = False, kind: str | None = None) -> Any:
    # Large one-off feedback documents must not evict/retain unbounded data.
    parse = _parsed_content if len(text) <= 128 * 1024 else _parsed_content.__wrapped__
    # Consumers edit their documents. Never expose a shared mutable cache value.
    return copy.deepcopy(parse(text, json_format, kind))


def read_document(path: Path, kind: str | None = None, *,
                  expected_sha256: str | None = None,
                  max_bytes: int | None = 8 * 1024 * 1024) -> tuple[Any, str]:
    """Parse, optionally validate and hash one bounded read of current bytes."""
    content, digest = file_io.read_document_bytes(path, expected_sha256=expected_sha256, max_bytes=max_bytes)
    try:
        document = _parse_text(content.decode("utf-8"), path.suffix.lower() == ".json", kind)
    except (json.JSONDecodeError, yaml.YAMLError, UnicodeDecodeError) as exc:
        raise ProtocolValidationError(f"could not parse {path}: {exc}") from exc
    return document, digest


def _load_document(path: Path) -> Any:
    return read_document(path)[0]


def _validate_json_compatible(value: Any, location: str = "$") -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ProtocolValidationError(f"{location} contains a non-finite number")
        return
    if isinstance(value, dict):
        for key, child in value.items():
            if not isinstance(key, str):
                raise ProtocolValidationError(f"{location} contains a non-string key")
            _validate_json_compatible(child, f"{location}.{key}")
        return
    if isinstance(value, list):
        for index, child in enumerate(value):
            _validate_json_compatible(child, f"{location}[{index}]")
        return
    raise ProtocolValidationError(
        f"{location} contains non-JSON value type {type(value).__name__}"
    )


def _walk_path_fields(value: Any, location: str = "$") -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            child_location = f"{location}.{key}"
            if key == 'guest_path' and isinstance(child, str):
                if child != '/source' and not child.startswith('/source/'):
                    raise ProtocolValidationError('Agent guest_path must be under /source')
                _validate_relative_path(child.removeprefix('/'), child_location)
            elif child is not None and (key == "path" or key.endswith("_path")):
                _validate_relative_path(child, child_location)
            _walk_path_fields(child, child_location)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            _walk_path_fields(child, f"{location}[{index}]")


def _scan_for_secrets(value: Any, location: str = "$") -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            child_location = f"{location}.{key}"
            if key in SECRET_CONTAINER_KEYS:
                continue
            if SECRET_KEY_RE.search(str(key)):
                raise ProtocolValidationError(
                    f"{child_location} looks like a secret-bearing field; use secret_refs"
                )
            _scan_for_secrets(child, child_location)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            _scan_for_secrets(child, f"{location}[{index}]")
    elif isinstance(value, str) and SECRET_VALUE_RE.search(value):
        raise ProtocolValidationError(
            f"{location} appears to contain a secret value; persist only a secret reference"
        )


def _scope_key(scope: Iterable[str]) -> tuple[str, ...]:
    members = set(scope)
    return tuple(operation for operation in OPERATION_ORDER if operation in members)


def _validate_instance(document: dict[str, Any]) -> None:
    _validate_instance_id(document['instance_id'])


def _validate_agent_interface(document):
    from veriloggym._runtime.definition_files import validate_candidate_ranges
    for rows, field in ((document['files'], 'path'), (document['files'], 'id'),
                        (document['candidate']['files'], 'id'), (document['candidate']['files'], 'path'),
                        (document['sources'], 'guest_path')):
        values = [row[field] for row in rows]
        if len(values) != len(set(values)):
            raise ProtocolValidationError(f'Agent interface contains duplicate {field}')
    try:
        validate_candidate_ranges([row['path'] for row in document['candidate']['files']], 'candidate paths')
    except ValueError as exc:
        raise ProtocolValidationError(str(exc)) from exc
    guests = sorted(row['guest_path'] for row in document['sources'])
    if any(right.startswith(left + '/') for left in guests for right in guests if right != left):
        raise ProtocolValidationError('Agent source ranges must not overlap in the guest filesystem')


def _validate_source_bindings(document):
    from veriloggym._runtime.definition_files import validate_candidate_ranges
    for rows, field in ((document['candidates'], 'candidate_id'), (document['candidates'], 'destination_path'),
                        (document['inputs'], 'id'), (document['inputs'], 'path')):
        values = [row[field] for row in rows]
        if len(values) != len(set(values)):
            raise ProtocolValidationError(f'Source bindings contain duplicate {field}')
    try:
        validate_candidate_ranges([row['destination_path'] for row in document['candidates']], 'candidate destinations')
    except ValueError as exc:
        raise ProtocolValidationError(str(exc)) from exc


def _validate_configuration(document: dict[str, Any]) -> None:
    _scan_for_secrets(document)
    dependencies = document.get("dependencies", [])
    upstreams = [entry["upstream"] for entry in dependencies]
    if document["operation"] in upstreams or len(upstreams) != len(set(upstreams)):
        raise ProtocolValidationError("Configuration dependencies contain duplicate or self edges")
    if "retention" in document:
        _validate_retention_mapping(document["retention"], allow_legacy_aliases=True)
    secret_names = [entry["name"] for entry in document.get("secret_refs", [])]
    if len(secret_names) != len(set(secret_names)):
        raise ProtocolValidationError("secret_refs contains duplicate names")
    accepted = document.get("accepted_artifact_inputs", [])
    accepted_keys = [
        (entry["configuration_id"], entry["configuration_sha256"], entry["artifact_type"])
        for entry in accepted
    ]
    if len(accepted_keys) != len(set(accepted_keys)):
        raise ProtocolValidationError("accepted_artifact_inputs contains duplicate entries")
    observation_targets = document.get("observation_targets", [])
    target_ids = [entry["observation_id"] for entry in observation_targets]
    if len(target_ids) != len(set(target_ids)):
        raise ProtocolValidationError(
            "observation_targets contains duplicate observation_id values"
        )


def _validate_definition_dependency_manifest(document: dict[str, Any]) -> None:
    dependency_ids = [entry["id"] for entry in document["dependencies"]]
    dependency_paths = [entry["path"] for entry in document["dependencies"]]
    if len(dependency_ids) != len(set(dependency_ids)):
        raise ProtocolValidationError(
            "definition dependency manifest contains duplicate dependency IDs"
        )
    if len(dependency_paths) != len(set(dependency_paths)):
        raise ProtocolValidationError(
            "definition dependency manifest contains duplicate dependency paths"
        )


def _validate_evaluation_plan(document: dict[str, Any]) -> None:
    nodes = document['nodes']
    ids = [node['node_id'] for node in nodes]
    operations = [node['operation'] for node in nodes]
    configurations = [item['id'] for item in document['configurations']]
    if len(ids) != len(set(ids)) or len(operations) != len(set(operations)):
        raise ProtocolValidationError('EvaluationPlan nodes and Operations must be unique')
    if len(configurations) != len(set(configurations)):
        raise ProtocolValidationError('EvaluationPlan configurations must be unique')
    if any(node['configuration'] not in configurations for node in nodes):
        raise ProtocolValidationError('EvaluationPlan references an unknown Configuration ID')
    scopes = [_scope_key(scope) for scope in document['supported_scopes']]
    if len(scopes) != len(set(scopes)):
        raise ProtocolValidationError('supported_scopes contains duplicate Operation sets')
    if not nodes:
        if document['default_scope'] is not None or scopes:
            raise ProtocolValidationError('Incomplete Plan cannot declare an EDA Scope')
        return
    if document['default_scope'] is None or _scope_key(document['default_scope']) not in scopes:
        raise ProtocolValidationError('default_scope is not listed in supported_scopes')
    if set().union(*map(set, scopes)) != set(operations):
        raise ProtocolValidationError('EvaluationPlan scopes must cover exactly its Operations')


def _validate_resolved_evaluation_plan(document: dict[str, Any]) -> None:
    nodes = document["nodes"]
    node_by_id = {node["node_id"]: node for node in nodes}
    if len(node_by_id) != len(nodes):
        raise ProtocolValidationError("resolved EvaluationPlan node_id values must be unique")
    operation_by_node = {node["node_id"]: node["operation"] for node in nodes}
    operations = [node["operation"] for node in nodes]
    if len(operations) != len(set(operations)):
        raise ProtocolValidationError(
            "resolved EvaluationPlan permits at most one node for each Operation"
        )
    if _scope_key(operations) != tuple(operations):
        raise ProtocolValidationError(
            "resolved EvaluationPlan nodes must use canonical Operation order"
        )
    if operations != document["eda_scope"]:
        raise ProtocolValidationError(
            "resolved EvaluationPlan nodes must exactly match eda_scope"
        )
    overrides = document["configuration_overrides"]
    unused_overrides = sorted(set(overrides) - set(operations))
    if unused_overrides:
        raise ProtocolValidationError(
            "resolved EvaluationPlan has Configuration overrides outside eda_scope: "
            + ", ".join(unused_overrides)
        )
    for node in nodes:
        operation = node["operation"]
        selected = overrides.get(operation)
        if selected is not None and node["configuration"]["id"] != selected:
            raise ProtocolValidationError(
                "resolved EvaluationPlan Configuration override disagrees with node: "
                f"{operation}"
            )
        origin = node.get("configuration_origin")
        if origin == "instance-default" and selected is not None:
            raise ProtocolValidationError(
                "instance-default Configuration must not be recorded as an override: "
                f"{operation}"
            )
        if origin in {"instance-registered", "user-supplied"} and selected is None:
            raise ProtocolValidationError(
                f"{origin} Configuration requires an explicit override: {operation}"
            )
        if origin == "user-supplied":
            expected_path = (
                f"executions/plans/{document['eda_run_id']}/custom-configurations/"
                f"{operation}.yaml"
            )
            if node["configuration"]["path"] != expected_path:
                raise ProtocolValidationError(
                    "user-supplied Configuration is not a canonical Record snapshot: "
                    f"{operation}"
                )

    for node in nodes:
        unknown = sorted(set(node["depends_on"]) - set(node_by_id))
        if unknown:
            raise ProtocolValidationError(
                f"resolved node {node['node_id']} depends on unknown nodes: "
                + ", ".join(unknown)
            )
        if node["node_id"] in node["depends_on"]:
            raise ProtocolValidationError(
                f"resolved node {node['node_id']} depends on itself"
            )

    if "dependency_override" in document or "configuration_dependencies" in document:
        from veriloggym._runtime import dependency_overrides
        try:
            dependency_overrides.validate_resolved(document)
        except dependency_overrides.DependencyError as exc:
            raise ProtocolValidationError(str(exc)) from exc
    else:
        require_acyclic({node_id: node["depends_on"] for node_id, node in node_by_id.items()},
                        "resolved EvaluationPlan contains a cycle")

    implementation_nodes = [
        node_id
        for node_id, operation in operation_by_node.items()
        if operation == "implementation"
    ]
    synthesis_nodes = [
        node_id for node_id, operation in operation_by_node.items() if operation == "synthesis"
    ]
    if implementation_nodes:
        if not synthesis_nodes:
            raise ProtocolValidationError(
                "resolved implementation node requires a synthesis node"
            )
        dependencies: set[str] = set()

        def collect(node_id: str) -> None:
            for dependency in node_by_id[node_id]["depends_on"]:
                if dependency not in dependencies:
                    dependencies.add(dependency)
                    collect(dependency)

        collect(implementation_nodes[0])
        if synthesis_nodes[0] not in dependencies:
            raise ProtocolValidationError(
                "resolved implementation node must depend on synthesis"
            )


def _validate_operation_result(document: dict[str, Any]) -> None:
    artifact_ids = [artifact["artifact_id"] for artifact in document["artifacts"]]
    if len(artifact_ids) != len(set(artifact_ids)):
        raise ProtocolValidationError("Operation result contains duplicate artifact_id")
    artifact_paths = [artifact["path"] for artifact in document["artifacts"]]
    if len(artifact_paths) != len(set(artifact_paths)):
        raise ProtocolValidationError("Operation result contains duplicate Artifact paths")
    evidence_ids = [evidence["id"] for evidence in document["evidence"]]
    if len(evidence_ids) != len(set(evidence_ids)):
        raise ProtocolValidationError("Operation result contains duplicate Evidence IDs")
    evidence_paths = [evidence["path"] for evidence in document["evidence"]]
    if len(evidence_paths) != len(set(evidence_paths)):
        raise ProtocolValidationError("Operation result contains duplicate Evidence paths")


def _validate_artifact_manifest(document: dict[str, Any]) -> None:
    _ensure_catalogs()
    _scan_for_secrets(document)
    artifact_ids: set[str] = set()
    artifact_paths: set[str] = set()
    finalized_at = _parse_time(document["finalized_at"])
    for artifact in document["artifacts"]:
        artifact_id = artifact["artifact_id"]
        if artifact_id in artifact_ids:
            raise ProtocolValidationError(
                "Artifact manifest contains duplicate artifact_id"
            )
        if artifact["path"] in artifact_paths:
            raise ProtocolValidationError("Artifact manifest contains duplicate paths")
        if artifact["producer_execution_id"] != document["execution_id"]:
            raise ProtocolValidationError(
                f"Artifact {artifact_id} names a different producer_execution_id"
            )
        deletion = artifact["deletion"]
        retention_key = artifact["retention_key"]
        if retention_key is not None:
            if retention_key in DEFAULT_RETENTION_ALIAS_BY_KEY:
                raise ProtocolValidationError(
                    f"Artifact {artifact_id} uses legacy retention alias "
                    f"{retention_key}; final manifests require canonical keys"
                )
            retention_entry = DEFAULT_RETENTION_BY_KEY.get(retention_key)
            if retention_entry is None:
                if EXTENSION_RETENTION_RE.fullmatch(retention_key) is None:
                    raise ProtocolValidationError(
                        f"Artifact {artifact_id} uses unregistered retention key "
                        f"{retention_key}"
                    )
            elif artifact["artifact_class"] not in retention_entry["artifact_classes"]:
                raise ProtocolValidationError(
                    f"Artifact {artifact_id} class {artifact['artifact_class']} is "
                    f"incompatible with retention key {retention_key}"
                )
        if deletion is not None:
            deleted_at = _parse_time(deletion["deleted_at"])
            if (
                finalized_at is not None
                and deleted_at is not None
                and deleted_at > finalized_at
            ):
                raise ProtocolValidationError(
                    f"Artifact {artifact_id} deletion occurs after manifest finalization"
                )
        artifact_ids.add(artifact_id)
        artifact_paths.add(artifact["path"])


def _validate_diagnostic_item(document: dict[str, Any]) -> None:
    _scan_for_secrets(document)
    refs = [
        (entry["kind"], entry["id"], entry["locator"])
        for entry in document["source_refs"]
    ]
    if len(refs) != len(set(refs)):
        raise ProtocolValidationError("diagnostic item contains duplicate source_refs")


def _validate_evidence_identity(document: dict[str, Any]) -> None:
    _scan_for_secrets(document)
    _validate_dimension_mapping(document["fixed_dimensions"], "$.fixed_dimensions")


def _validate_metric_catalog_shape(document: dict[str, Any]) -> None:
    metric_ids: set[str] = set()
    for metric in document["metrics"]:
        metric_id = metric["metric_id"]
        if metric_id in metric_ids:
            raise ProtocolValidationError(
                f"metric catalog contains duplicate metric_id: {metric_id}"
            )
        metric_ids.add(metric_id)
        canonical_unit = metric["canonical_unit"]
        if canonical_unit is not None and canonical_unit not in metric["allowed_units"]:
            raise ProtocolValidationError(
                f"metric {metric_id} canonical_unit is absent from allowed_units"
            )
        supports_enum = "enum" in metric["value_types"]
        if supports_enum != (metric["enum_values"] is not None):
            raise ProtocolValidationError(
                f"metric {metric_id} must define enum_values exactly when enum is allowed"
            )
        if supports_enum and metric["allowed_units"] != [None]:
            raise ProtocolValidationError(
                f"enum metric {metric_id} must use allowed_units: [null]"
            )


def _validate_unit_catalog_shape(document: dict[str, Any]) -> None:
    unit_ids: set[str] = set()
    for unit in document["units"]:
        unit_id = unit["unit_id"]
        if unit_id in unit_ids:
            raise ProtocolValidationError(
                f"unit catalog contains duplicate unit_id: {unit_id}"
            )
        unit_ids.add(unit_id)
        conversion_group = unit["conversion_group"]
        scale = unit["scale_to_group_base"]
        if (conversion_group is None) != (scale is None):
            raise ProtocolValidationError(
                f"unit {unit_id} must define conversion_group and scale together"
            )
        if unit["contextual"] and conversion_group is not None:
            raise ProtocolValidationError(
                f"contextual unit {unit_id} cannot claim context-free conversion"
            )
        if scale is not None:
            try:
                parsed = Decimal(scale)
            except InvalidOperation as exc:
                raise ProtocolValidationError(
                    f"unit {unit_id} has an invalid conversion scale"
                ) from exc
            if not parsed.is_finite() or parsed <= 0:
                raise ProtocolValidationError(
                    f"unit {unit_id} conversion scale must be finite and positive"
                )


def _validate_retention_catalog_shape(document: dict[str, Any]) -> None:
    keys: set[str] = set()
    for entry in document["entries"]:
        key = entry["key"]
        if key in keys:
            raise ProtocolValidationError(
                f"retention catalog contains duplicate key: {key}"
            )
        keys.add(key)
    aliases: set[str] = set()
    for entry in document["legacy_aliases"]:
        alias = entry["alias"]
        if alias in keys:
            raise ProtocolValidationError(
                f"retention alias collides with a canonical key: {alias}"
            )
        if alias in aliases:
            raise ProtocolValidationError(
                f"retention catalog contains duplicate alias: {alias}"
            )
        aliases.add(alias)
        unknown = sorted(set(entry["expands_to"]) - keys)
        if unknown:
            raise ProtocolValidationError(
                f"retention alias {alias} expands to unknown keys: {', '.join(unknown)}"
            )


def _cross_validate_metric_and_unit_catalogs(
    metric_catalog: dict[str, Any], unit_catalog: dict[str, Any]
) -> None:
    unit_by_id = {entry["unit_id"]: entry for entry in unit_catalog["units"]}
    for metric in metric_catalog["metrics"]:
        metric_id = metric["metric_id"]
        for unit_id in metric["allowed_units"]:
            if unit_id is None:
                continue
            unit = unit_by_id.get(unit_id)
            if unit is None:
                raise ProtocolValidationError(
                    f"metric {metric_id} references unknown unit {unit_id}"
                )
            if unit["quantity_id"] != metric["quantity_id"]:
                raise ProtocolValidationError(
                    f"metric {metric_id} and unit {unit_id} have different quantities"
                )


def _validate_catalog_extension(value: str, pattern: re.Pattern[str], label: str) -> None:
    if pattern.fullmatch(value) is None:
        raise ProtocolValidationError(
            f"unregistered {label} {value}; use a tool., task., user., or legacy. namespace"
        )


def _validate_retention_mapping(
    policy: dict[str, bool], *, allow_legacy_aliases: bool
) -> None:
    # Resolution also detects contradictory alias/canonical assignments.
    resolve_retention_policy(
        policy,
        include_defaults=False,
        allow_legacy_aliases=allow_legacy_aliases,
    )


def resolve_retention_policy(
    policy: dict[str, bool],
    *,
    include_defaults: bool = True,
    allow_legacy_aliases: bool = True,
) -> dict[str, bool]:
    """Normalize legacy aliases and optionally add catalog Boolean defaults.

    A null catalog default is intentionally omitted: the producing Configuration
    must choose it before using the corresponding key.
    """

    _ensure_catalogs()
    canonical = DEFAULT_RETENTION_BY_KEY
    aliases = DEFAULT_RETENTION_ALIAS_BY_KEY
    resolved: dict[str, bool] = {}
    sources: dict[str, tuple[str, bool]] = {}
    if include_defaults:
        for key, entry in canonical.items():
            if entry["default"] is not None:
                resolved[key] = entry["default"]
                sources[key] = ("catalog default", entry["default"])

    def assign(target: str, value: bool, source: str) -> None:
        previous = sources.get(target)
        if previous is not None and previous[1] != value and previous[0] != "catalog default":
            raise ProtocolValidationError(
                f"retention assignments conflict for {target}: "
                f"{previous[0]}={str(previous[1]).lower()} and "
                f"{source}={str(value).lower()}"
            )
        resolved[target] = value
        sources[target] = (source, value)

    for key, value in policy.items():
        if not isinstance(value, bool):
            raise ProtocolValidationError(f"retention value for {key} is not Boolean")
        if key in canonical:
            assign(key, value, key)
        elif key in aliases:
            if not allow_legacy_aliases:
                raise ProtocolValidationError(
                    f"legacy retention alias is not allowed here: {key}"
                )
            for target in aliases[key]["expands_to"]:
                assign(target, value, key)
        elif EXTENSION_RETENTION_RE.fullmatch(key) is not None:
            assign(key, value, key)
        else:
            raise ProtocolValidationError(
                f"unregistered retention key {key}; custom keys must use "
                "keep-tool-*, keep-task-*, or keep-user-*"
            )
    return dict(sorted(resolved.items()))


def _parse_time(value: str | None) -> datetime | None:
    if value is None:
        return None
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    return datetime.fromisoformat(normalized)


def _validate_time_order(document: dict[str, Any]) -> None:
    created = _parse_time(document.get("created_at"))
    started = _parse_time(document.get("started_at"))
    finished = _parse_time(document.get("finished_at"))
    sealed = _parse_time(document.get("sealed_at"))
    if created is not None and started is not None and started < created:
        raise ProtocolValidationError("started_at precedes created_at")
    if started is not None and finished is not None and finished < started:
        raise ProtocolValidationError("finished_at precedes started_at")
    if created is not None and finished is not None and finished < created:
        raise ProtocolValidationError("finished_at precedes created_at")
    if created is not None and sealed is not None and sealed < created:
        raise ProtocolValidationError("sealed_at precedes created_at")


def _validate_record(document: dict[str, Any]) -> None:
    _validate_instance_id(document["instance_id"])
    if document["parent_record_id"] == document["record_id"]:
        raise ProtocolValidationError("a Record cannot name itself as parent_record_id")
    _validate_time_order(document)


def _validate_candidate_validation(document: dict[str, Any]) -> None:
    _validate_instance_id(document["instance_id"])
    check_ids = [entry["check"] for entry in document["checks"]]
    if len(check_ids) != len(set(check_ids)):
        raise ProtocolValidationError("candidate validation contains duplicate check IDs")
    if document["status"] == "passed":
        if any(entry["status"] != "passed" for entry in document["checks"]):
            raise ProtocolValidationError(
                "passed candidate validation may contain only passed checks"
            )
    elif not any(entry["status"] in {"failed", "error"} for entry in document["checks"]):
        raise ProtocolValidationError(
            "failed candidate validation requires a failed or error check"
        )


def _validate_execution(document: dict[str, Any]) -> None:
    _validate_time_order(document)
    artifact_ids: set[str] = set()
    for artifact in document["produces_artifacts"]:
        if artifact["producer_execution_id"] != document["execution_id"]:
            raise ProtocolValidationError(
                f"artifact {artifact['artifact_id']} names a different producer_execution_id"
            )
        if artifact["artifact_id"] in artifact_ids:
            raise ProtocolValidationError("produces_artifacts contains duplicate artifact_id")
        artifact_ids.add(artifact["artifact_id"])


def _validate_operation_feedback(document: dict[str, Any]) -> None:
    _validate_instance_id(document["instance_id"])
    evidence_paths = [entry["path"] for entry in document["evidence"]]
    if len(evidence_paths) != len(set(evidence_paths)):
        raise ProtocolValidationError("operation feedback contains duplicate evidence paths")


def _validate_scope_feedback(document: dict[str, Any]) -> None:
    if ("candidate_diff" in document) != ("feedback_options" in document):
        raise ProtocolValidationError("Scope Feedback diff requires presentation options and availability")
    if "candidate_diff" in document:
        diff = document["candidate_diff"]
        enabled = document["feedback_options"]["include_candidate_diff"]
        if enabled == (diff["status"] == "excluded"):
            raise ProtocolValidationError("Scope Feedback diff option disagrees with availability")
        if (diff["source_sha256"] is not None) != (diff["status"] == "available"):
            raise ProtocolValidationError("Scope Feedback diff hash disagrees with availability")
        if enabled and "[candidate-diff]\n" not in document["text"]:
            raise ProtocolValidationError("Scope Feedback must copy requested diff text or unavailability reason")
    _validate_instance_id(document["instance_id"])
    operations = [entry["operation"] for entry in document["operation_feedback"]]
    if len(operations) != len(set(operations)):
        raise ProtocolValidationError("Scope Feedback contains duplicate Operation entries")
    if "startup_failure" in document:
        if not set(operations) <= set(document["eda_scope"]):
            raise ProtocolValidationError("Startup failure contains an unrequested Operation")
        if any(row['score'] != 0 for row in document['operation_feedback']):
            raise ProtocolValidationError('Startup failure cannot claim an Operation success')
    elif set(operations) != set(document["eda_scope"]):
        raise ProtocolValidationError(
            "Scope Feedback Operation entries do not exactly match eda_scope"
        )


def _validate_qualification_result(document: dict[str, Any]) -> None:
    _validate_instance_id(document["instance"]["id"])
    scope = tuple(document["key"]["eda_scope"])
    if _scope_key(scope) != scope:
        raise ProtocolValidationError(
            "Qualification eda_scope must use canonical Operation order"
        )

    for collection_name in ("configurations", "environments"):
        operations = tuple(
            entry["operation"] for entry in document["key"][collection_name]
        )
        if operations != scope:
            raise ProtocolValidationError(
                f"Qualification {collection_name} must cover eda_scope exactly "
                "in canonical order"
            )

    evidence = document["evidence"]
    evidence_ids = [entry["evidence_id"] for entry in evidence]
    if len(evidence_ids) != len(set(evidence_ids)):
        raise ProtocolValidationError(
            "Qualification result contains duplicate evidence IDs"
        )
    evidence_by_id = {entry["evidence_id"]: entry for entry in evidence}
    for facet_name, facet in document["facets"].items():
        for evidence_id in facet["evidence_ids"]:
            if evidence_id not in evidence_by_id:
                raise ProtocolValidationError(
                    f"Qualification facet {facet_name} references unknown evidence "
                    f"{evidence_id}"
                )
        if facet["status"] in {"passed", "failed"} and not facet["evidence_ids"]:
            raise ProtocolValidationError(
                f"Qualification facet {facet_name} status={facet['status']} "
                "requires evidence"
            )

    negative = document["facets"]["negative_paths"]
    cases = negative["cases"]
    case_ids = [entry["case_id"] for entry in cases]
    if len(case_ids) != len(set(case_ids)):
        raise ProtocolValidationError(
            "Qualification negative_paths contains duplicate case IDs"
        )
    for case in cases:
        evidence_id = case["evidence_id"]
        evidence_entry = evidence_by_id.get(evidence_id)
        if evidence_entry is None:
            raise ProtocolValidationError(
                f"Qualification negative case {case['case_id']} references unknown "
                f"evidence {evidence_id}"
            )
        if evidence_entry["kind"] != "eda-run":
            raise ProtocolValidationError(
                f"Qualification negative case {case['case_id']} must reference "
                "EDA Run evidence"
            )
    if negative["status"] == "passed":
        if not cases or any(case["status"] != "passed" for case in cases):
            raise ProtocolValidationError(
                "passed Qualification negative_paths requires one or more passed cases"
            )
    if negative["status"] == "unqualified" and cases:
        raise ProtocolValidationError(
            "unqualified Qualification negative_paths cannot contain cases"
        )


def _validate_agent_view_audit(document: dict[str, Any]) -> None:
    _validate_instance_id(document["instance"]["id"])
    guest_mounts = [entry["guest_mount"] for entry in document["mounts"]]
    if len(guest_mounts) != len(set(guest_mounts)):
        raise ProtocolValidationError("Agent-view audit contains duplicate guest mounts")
    checks = {entry["check_id"]: entry["status"] for entry in document["checks"]}
    if len(checks) != len(document["checks"]):
        raise ProtocolValidationError("Agent-view audit contains duplicate check IDs")
    required = {
        "candidate-answer-disclosure",
        "declared-hidden-oracle-overlap",
        "agent-files-semantic-review",
        "runtime-filesystem-isolation",
    }
    if not required.issubset(checks):
        raise ProtocolValidationError(
            "Agent-view audit is missing required checks: "
            + ", ".join(sorted(required - set(checks)))
        )
    runtime_probes = document.get("runtime_probes", [])
    probe_ids = [entry["probe_id"] for entry in runtime_probes]
    if len(probe_ids) != len(set(probe_ids)):
        raise ProtocolValidationError("Agent-view audit contains duplicate runtime probe IDs")
    runtime_check = checks["runtime-filesystem-isolation"]
    if runtime_probes:
        expected_runtime_status = (
            "passed"
            if all(entry["status"] == "passed" for entry in runtime_probes)
            else "failed"
        )
        if runtime_check != expected_runtime_status:
            raise ProtocolValidationError(
                "runtime-filesystem-isolation check disagrees with runtime probes"
            )
    visibility = document["facets"]["agent_visibility"]
    projection = document.get("public_input_verification")
    projection_passed = bool(
        projection
        and projection["check_id"] not in required
        and checks.get(projection["check_id"]) == "passed"
        and checks["agent-files-semantic-review"] != "failed"
        and checks["declared-hidden-oracle-overlap"] == "passed"
        and runtime_check == "passed"
        and runtime_probes
        and all(entry["status"] == "passed" for entry in runtime_probes)
    )
    if visibility == "passed" and (
        checks["candidate-answer-disclosure"] != "passed"
        or (checks["agent-files-semantic-review"] != "passed" and not projection_passed)
    ):
        raise ProtocolValidationError(
            "passed agent_visibility requires disclosure and semantic review, "
            "or an explicit pinned-public-projection check with actual isolation probes"
        )
    if visibility == "failed" and checks["candidate-answer-disclosure"] != "failed":
        raise ProtocolValidationError(
            "failed agent_visibility requires a failed disclosure check"
        )
    isolation = document["facets"]["oracle_isolation"]
    if isolation == "passed" and (
        checks["declared-hidden-oracle-overlap"] != "passed"
        or checks["runtime-filesystem-isolation"] != "passed"
    ):
        raise ProtocolValidationError(
            "passed oracle_isolation requires static and runtime isolation checks"
        )
    if isolation == "failed" and (
        checks["declared-hidden-oracle-overlap"] != "failed"
        and checks["runtime-filesystem-isolation"] != "failed"
    ):
        raise ProtocolValidationError(
            "failed oracle_isolation requires a failed static or runtime isolation check"
        )


def _validate_resolved_dataset(document: dict[str, Any]) -> None:
    if _scope_key(document["eda_scope"]) != tuple(document["eda_scope"]):
        raise ProtocolValidationError(
            "resolved Dataset eda_scope must use canonical Operation order"
        )
    if (
        document["usage"] == "qualification"
        and "qualification" not in document["dataset_id"].split("-")
    ):
        raise ProtocolValidationError(
            "usage=qualification requires 'qualification' as a dataset_id token"
        )

    split_counts = document["split_counts"]
    splits = document["splits"]
    if set(split_counts) != set(splits):
        raise ProtocolValidationError(
            "resolved Dataset split_counts and splits must have identical keys"
        )

    if document['split_policy'] == 'upstream-defined':
        upstream = document['upstream_split']
        if set(upstream['splits']) != set(splits):
            raise ProtocolValidationError('upstream split roles must match the complete Dataset')
        fields = [upstream[key] for key in ('identity_field', 'row_index_field', 'file_sha256_field')]
        if len(set(fields)) != 3:
            raise ProtocolValidationError('upstream provenance field names must be distinct')
        for role, source_split in upstream['splits'].items():
            facts = source_split['source']
            if set(facts) & set(upstream['source']):
                raise ProtocolValidationError('upstream common/split source facts must not overlap')
            if set(fields[:2]) & (set(facts) | set(upstream['source'])):
                raise ProtocolValidationError('upstream row identity/index cannot be a constant source fact')
            sha = facts.get(upstream['file_sha256_field'])
            if not isinstance(sha, str) or re.fullmatch(r'[0-9a-f]{64}', sha) is None:
                raise ProtocolValidationError('upstream split requires a pinned source file SHA-256')
            if len(source_split['row_ids']) != split_counts[role]:
                raise ProtocolValidationError('upstream complete membership count differs from Dataset')

    seen: dict[str, str] = {}
    for split_name, entries in splits.items():
        expected = split_counts[split_name]
        if len(entries) != expected:
            raise ProtocolValidationError(
                f"resolved Dataset {split_name} contains {len(entries)} entries; "
                f"split_counts declares {expected}"
            )
        for entry in entries:
            instance_id = entry["id"]
            _validate_instance_id(instance_id)
            previous = seen.get(instance_id)
            if previous is not None:
                raise ProtocolValidationError(
                    "resolved Dataset Instance overlap: "
                    f"{instance_id} occurs in {previous} and {split_name}"
                )
            seen[instance_id] = split_name


def _validate_dataset_batch(document: dict[str, Any]) -> None:
    if (document.get('selection_mode') == 'ordered') != (document['sampling_seed'] is None):
        raise ProtocolValidationError('ordered selection requires null sampling_seed; sampled batches require a seed')
    if _scope_key(document["eda_scope"]) != tuple(document["eda_scope"]):
        raise ProtocolValidationError(
            "Dataset batch eda_scope must use canonical Operation order"
        )
    items = document["items"]
    if len(items) > document["requested_batch_size"]:
        raise ProtocolValidationError(
            "Dataset batch contains more items than requested_batch_size"
        )
    indices = [item["item_index"] for item in items]
    if indices != list(range(len(items))):
        raise ProtocolValidationError(
            "Dataset batch item_index values must be contiguous and ordered from zero"
        )
    instance_ids = [item["instance_id"] for item in items]
    if len(instance_ids) != len(set(instance_ids)):
        raise ProtocolValidationError("Dataset batch contains duplicate Instance IDs")
    for instance_id in instance_ids:
        _validate_instance_id(instance_id)

    selections = document.get("eda_config", {}).get("instances", {})
    if set(selections) - set(instance_ids):
        raise ProtocolValidationError("Dataset EDA config names an Instance outside this batch")
    for instance_id, operations in selections.items():
        if set(operations) - set(document["eda_scope"]):
            raise ProtocolValidationError(f"Dataset EDA config is outside EDA Scope: {instance_id}")
        for selection in operations.values():
            if "content" in selection:
                import hashlib
                if hashlib.sha256(selection["content"].encode("utf-8")).hexdigest() != selection["sha256"]:
                    raise ProtocolValidationError("Dataset EDA config snapshot hash mismatch")


def _validate_batch_feedback(document: dict[str, Any]) -> None:
    if _scope_key(document["eda_scope"]) != tuple(document["eda_scope"]):
        raise ProtocolValidationError(
            "batch Feedback eda_scope must use canonical Operation order"
        )
    items = document["items"]
    indices = [item["item_index"] for item in items]
    if indices != list(range(len(items))):
        raise ProtocolValidationError(
            "batch Feedback item_index values must be contiguous and ordered from zero"
        )
    instance_ids = [item["instance_id"] for item in items]
    if len(instance_ids) != len(set(instance_ids)):
        raise ProtocolValidationError("batch Feedback contains duplicate Instance IDs")
    work_ids = [item["work_id"] for item in items if item["work_id"] is not None]
    if len(work_ids) != len(set(work_ids)):
        raise ProtocolValidationError(
            "batch Feedback items must use distinct Workspace IDs"
        )
    expected_operations = tuple(document["eda_scope"])
    for item in items:
        _validate_instance_id(item["instance_id"])
        if item.get("request_id") != document.get("request_id"):
            raise ProtocolValidationError("batch Feedback item request_id disagrees with call identity")
        if "request_id" in document and ("timing" not in document or "timing" not in item):
            raise ProtocolValidationError("request-linked Feedback requires observed timing fields")
        rounds = item["rounds"]
        error = item.get("error")
        siblings = item.get('candidate_trajectories', [])
        terminals = set()
        for handle in siblings:
            if any(handle[key] != item[key] for key in ('work_id', 'instance_id', 'definition_sha256')):
                raise ProtocolValidationError('candidate trajectory disagrees with batch identity')
            terminal = handle['terminal_record_id']
            if terminal is None or terminal in terminals:
                raise ProtocolValidationError('candidate trajectories require distinct terminal Records')
            terminals.add(terminal)
        if siblings and any(row['record_id'] not in terminals for row in rounds):
            raise ProtocolValidationError('selected chain is missing from candidate trajectories')
        if "trajectory" in item:
            handle = item["trajectory"]
            if (handle is None) != (item["work_id"] is None):
                raise ProtocolValidationError("trajectory handle disagrees with Workspace existence")
            if handle is not None:
                for key in ("work_id", "instance_id", "definition_sha256"):
                    if handle[key] != item[key]:
                        raise ProtocolValidationError("trajectory handle disagrees with batch identity")
                terminal = error["record_id"] if error and error["record_id"] else (rounds[-1]["record_id"] if rounds else None)
                if handle["terminal_record_id"] != terminal:
                    raise ProtocolValidationError("trajectory handle disagrees with final attempted Record")
        if error is None and (not rounds or item["work_id"] is None):
            raise ProtocolValidationError("successful batch item requires Workspace and completed rounds")
        if error is not None:
            if item["score"] != 0 or item["text"] != error["text"]:
                raise ProtocolValidationError("batch item Infrastructure error requires score=0 and error text")
            if item["work_id"] is None and (rounds or error["record_id"] is not None):
                raise ProtocolValidationError("an item without a Workspace cannot claim Records or rounds")
        selection = item.get('selection')
        if selection:
            if (error is not None or not rounds or not terminals or
                    selection != {'record_id': rounds[-1]['record_id'], 'call_id': rounds[-1].get('call_id')}):
                raise ProtocolValidationError('final selection must name the final reported candidate/call')
            steps = [row.get('step_index') for row in rounds]
            if (any(type(step) is not int for step in steps) or steps != sorted(set(steps))
                    or len({row['record_id'] for row in rounds}) != len(rounds)):
                raise ProtocolValidationError('selected evaluations must follow distinct candidate ancestry steps')
        elif [round_row["round_index"] for round_row in rounds] != list(
            range(len(rounds))
        ):
            raise ProtocolValidationError(
                f"batch Feedback item {item['item_index']} has noncontiguous round_index"
            )
        previous_record_id = None
        previous_step = -1
        for round_row in rounds:
            if ((round_row.get("generation_group_id") is None)
                    != (round_row.get("generation_index") is None)):
                raise ProtocolValidationError("generation group ID and index must be recorded together")
            if selection:
                step, parent_id = round_row['step_index'], round_row['parent_record_id']
                if ((step == 0 and parent_id is not None)
                        or (step > 0 and parent_id not in terminals)
                        or (step == previous_step + 1 and parent_id != previous_record_id)
                        or parent_id == round_row['record_id']):
                    raise ProtocolValidationError('selected evaluation has an invalid candidate parent')
                previous_step = step
            elif round_row["parent_record_id"] != previous_record_id:
                raise ProtocolValidationError(
                    f"batch Feedback item {item['item_index']} has a broken Record chain"
                )
            agent_round = round_row.get('model_invocation_source') == 'agent-actions'
            if agent_round and round_row['model_exit_code'] is not None:
                raise ProtocolValidationError('an Agent round has no single model process exit code')
            if round_row["model_timed_out"] and round_row["model_exit_code"] != 124 and not agent_round:
                raise ProtocolValidationError(
                    "a timed-out model adapter must use model_exit_code=124"
                )
            operations = tuple(
                execution["operation"] for execution in round_row["executions"]
            )
            if "request_failure" in round_row:
                ref = round_row['request_failure']
                expected = {'request_id': document['request_id'], 'work_id': item['work_id'],
                            'record_id': round_row['record_id'], 'candidate_state_sha256': round_row['candidate_state_sha256']}
                if (operations or round_row['score'] != 0 or round_row['failure_kind'] != 'infrastructure_error'
                        or any(ref[k] != value for k, value in expected.items())
                        or round_row.get('failure_policy', {}).get('request_failure') != ref
                        or 'startup_failure' in round_row):
                    raise ProtocolValidationError('Request failure must be a bound qualified zero without Executions')
            elif "startup_failure" in round_row:
                if (round_row["score"] != 0 or round_row["failure_kind"] != "infrastructure_error"
                        or operations != tuple(op for op in expected_operations if op in operations)
                        or any(row["status"] != "failed" or row["failure_kind"] != "infrastructure_error"
                               or row["score"] != 0 for row in round_row["executions"])):
                    raise ProtocolValidationError("Startup failure must contain only undispatched failure results")
            elif operations != expected_operations:
                raise ProtocolValidationError(
                    f"batch Feedback item {item['item_index']} round "
                    f"{round_row['round_index']} does not cover eda_scope exactly"
                )
            if (
                round_row["failure_kind"] == "infrastructure_error"
                and round_row["score"] != 0
            ):
                raise ProtocolValidationError(
                    "batch Feedback Infrastructure failure must have score=0"
                )
            previous_record_id = round_row["record_id"]
        if error is None and (item["score"] != rounds[-1]["score"] or item["text"] != rounds[-1]["text"]):
            raise ProtocolValidationError(
                f"batch Feedback item {item['item_index']} must copy final round score/text"
            )




def _validate_gym_request(document: dict[str, Any]) -> None:
    _validate_dataset_batch(document["batch"])
    items = document["items"]
    if len(items) != len(document["batch"]["items"]):
        raise ProtocolValidationError("request item count disagrees with sampled batch")
    for item, sampled in zip(items, document["batch"]["items"], strict=True):
        if any(item[key] != sampled[key] for key in ("item_index", "instance_id", "definition_sha256")):
            raise ProtocolValidationError("request item identity disagrees with sampled batch")
        handle = item["trajectory"]
        if handle and any(handle[key] != item[key] for key in ("instance_id", "definition_sha256")):
            raise ProtocolValidationError("request trajectory disagrees with item identity")
        if 'selection' in item and (item['status'] != 'completed' or handle is None
                or item['selection']['record_id'] != handle['terminal_record_id']
                or document.get('completion_mode') == 'independent'):
            raise ProtocolValidationError('request selection disagrees with completed candidate identity')
        ended = item["status"] in {"completed", "failed", "closed"}
        if item['status'] == 'closed' and document.get('completion_mode') != 'independent':
            raise ProtocolValidationError('only independent context items may close without selection')
        if (item["error"] is not None) != (item["status"] == "failed"):
            raise ProtocolValidationError("request item failure disagrees with status")
        if ((item["timing"]["finished_at"] is not None) != ended
                or (item["timing"]["elapsed_seconds"] is not None) != ended):
            raise ProtocolValidationError("request item terminal timing disagrees with status")
        if (item["timing"]["started_at"] is None) != (item["status"] == "queued"):
            raise ProtocolValidationError("request item start disagrees with status")
        if item["status"] == "queued" and handle is not None:
            raise ProtocolValidationError("queued request item cannot have a trajectory")
    ended = document["status"] != "running"
    if document['status'] == 'closed' and (document.get('completion_mode') != 'independent'
            or any(item['status'] != 'closed' for item in items)):
        raise ProtocolValidationError('closed context must contain only independently closed items')
    if ((document["timing"]["finished_at"] is not None) != ended
            or (document["timing"]["elapsed_seconds"] is not None) != ended):
        raise ProtocolValidationError("request terminal timing disagrees with status")
    if ((document["feedback"] is not None) != (document["status"] == "completed")
            or (document["error"] is not None) != (document["status"] == "failed")):
        raise ProtocolValidationError("request terminal result disagrees with status")
    if document["status"] == "completed" and any(item["status"] not in {"completed", "failed"} for item in items):
        raise ProtocolValidationError("completed request still has nonterminal items")


def _validate_eda_run_event_shape(event: dict[str, Any]) -> None:
    event_name = event["event"]
    status_by_event = {
        "requested": "queued",
        "started": "running",
        "execution-created": "running",
        "execution-reused": "running",
        "execution-terminal": "running",
        "completed": "completed",
        "failed": "failed",
        "cancelled": "cancelled",
    }
    if event["status"] != status_by_event[event_name]:
        raise ProtocolValidationError(
            f"event {event_name} requires status={status_by_event[event_name]}"
        )

    request_fields = (
        "requested_scope",
        "evaluation_plan_id",
        "evaluation_plan_sha256",
        "resolved_plan_path",
        "resolved_plan_sha256",
        "expected_operations",
        "retention_policy_path",
        "retention_policy_sha256",
    )
    if event_name == "requested":
        missing = [field for field in request_fields if event[field] is None]
        if missing:
            raise ProtocolValidationError(
                f"requested event is missing: {', '.join(missing)}"
            )
        if event["event_seq"] != 1:
            raise ProtocolValidationError("requested event must use event_seq=1")
        if _scope_key(event["requested_scope"]) != tuple(event["requested_scope"]):
            raise ProtocolValidationError("requested_scope must use canonical Operation order")
        if event["expected_operations"] != event["requested_scope"]:
            raise ProtocolValidationError(
                "expected_operations must equal requested_scope in the Operation DAG"
            )
    elif any(event[field] is not None for field in request_fields):
        raise ProtocolValidationError(
            f"{event_name} event must not repeat immutable request fields"
        )

    execution_event = event_name in EXECUTION_BIND_EVENTS | EXECUTION_TERMINAL_EVENTS
    if execution_event:
        if event["execution_id"] is None or event["operation"] is None:
            raise ProtocolValidationError(
                f"{event_name} event requires execution_id and operation"
            )
    elif event["execution_id"] is not None or event["operation"] is not None:
        raise ProtocolValidationError(
            f"{event_name} event must not carry execution_id or operation"
        )
    if event_name == 'execution-reused' and event['operation'] != 'synthesis':
        raise ProtocolValidationError('Only Synthesis dependencies can be reused')

    if event_name == "completed":
        if event["scope_feedback_path"] is None or event["scope_feedback_sha256"] is None:
            raise ProtocolValidationError(
                "completed event requires Scope Feedback path and sha256"
            )
        if event["failure_kind"] not in {None, "infrastructure_error"}:
            raise ProtocolValidationError(
                "completed EDA Run failure_kind may only be infrastructure_error"
            )
    elif event["scope_feedback_path"] is not None or event["scope_feedback_sha256"] is not None:
        raise ProtocolValidationError(
            f"{event_name} event must not carry terminal Scope Feedback"
        )

    if event_name == "failed" and event["failure_kind"] != "infrastructure_error":
        raise ProtocolValidationError(
            "failed EDA Run requires failure_kind=infrastructure_error"
        )
    if event_name not in {"completed", "failed"} and event["failure_kind"] is not None:
        raise ProtocolValidationError(f"{event_name} event must not carry failure_kind")


def _validate_semantics(kind: str, document: dict[str, Any]) -> None:
    # This trusted deployment-only document may point at /mnt/raid or another
    # host store. Persisted Workspace/Record/Execution documents stay relative.
    if kind != "environment-deployment":
        _walk_path_fields(document)
    if kind == "feedback-history":
        entries = document["entries"]
        if len({row["feedback_id"] for row in entries}) != len(entries):
            raise ProtocolValidationError("duplicate feedback history ID")
        if len({(row["record_id"], row["eda_run_id"], row.get('request_failure', {}).get('call_id')) for row in entries}) != len(entries):
            raise ProtocolValidationError("duplicate feedback history source")
        for row in entries:
            expected = {"available": None, "unavailable": "missing", "corrupt": "integrity"}[row["availability"]]
            if row["reason"] != expected or row["record_id"] == document["record_id"]:
                raise ProtocolValidationError("invalid feedback history availability/source")
    elif kind == "public-instance":
        _validate_instance_id(document["id"])
        parts = document["id"].split("--")
        if [document[key] for key in ("design", "subdesign", "task")] != [parts[0], parts[2], parts[4]]:
            raise ProtocolValidationError("public Instance hierarchy disagrees with ID")
        files = document["agent_files"]
        if (len({item["id"] for item in files}) != len(files)
                or len({item["path"] for item in files}) != len(files)):
            raise ProtocolValidationError("public Instance contains duplicate agent files")
        candidates = document["candidate_files"]
        if len({item["path"] for item in candidates}) != len(candidates):
            raise ProtocolValidationError("public Instance contains duplicate candidate paths")
        if document["problem_statement"] is not None:
            import hashlib
            statements = [item for item in files if item["id"] == "task-statement"]
            content = document["problem_statement"].encode("utf-8")
            if (len(statements) != 1 or statements[0]["sha256"] != hashlib.sha256(content).hexdigest()
                    or statements[0]["size_bytes"] != len(content)):
                raise ProtocolValidationError("public task statement disagrees with its file identity")
    elif kind == "hf-export":
        if any(reference["path"] != f"{split}.parquet" for split, reference in document["splits"].items()):
            raise ProtocolValidationError("HF export split must use its fixed local filename")
    elif kind == "agent-interface":
        _validate_agent_interface(document)
    elif kind == "source-bindings":
        _validate_source_bindings(document)
    elif kind == "instance":
        _validate_instance(document)
    elif kind == "definition-dependency-manifest":
        _validate_definition_dependency_manifest(document)
    elif kind == "agent-view-audit":
        _validate_agent_view_audit(document)
    elif kind in {"configuration", "resolved-configuration"}:
        _validate_configuration(document)
        task_parameters = {}
        if kind == "resolved-configuration" and "task_evaluation_policy_source" in document:
            import hashlib
            frozen_policy = document["task_evaluation_policy_source"]
            if hashlib.sha256(frozen_policy["text"].encode()).hexdigest() != frozen_policy["reference"]["sha256"]:
                raise ProtocolValidationError("Task evaluation policy source hash mismatch")
            try:
                policy = yaml.load(frozen_policy["text"], Loader=ProtocolSafeLoader)
            except yaml.YAMLError as exc:
                raise ProtocolValidationError("invalid frozen Task evaluation policy") from exc
            validate_document("evaluation-policy", policy)
            if policy["policy_id"] != frozen_policy["reference"]["id"]:
                raise ProtocolValidationError("Task evaluation policy source ID mismatch")
            task_parameters = policy["parameters"]
            actual_policy = document.get("evaluation_policy", {})
            if any(key not in actual_policy or actual_policy[key] != value for key, value in task_parameters.items()):
                raise ProtocolValidationError("resolved Task evaluation policy differs from frozen source")
        if kind == "resolved-configuration" and "configuration_inheritance" in document:
            from veriloggym._runtime import configuration_resolver
            try:
                effective = configuration_resolver.validate_inheritance(document["configuration_inheritance"])
            except configuration_resolver.ConfigurationError as exc:
                raise ProtocolValidationError(str(exc)) from exc
            if task_parameters:
                configuration_policy = effective.get("evaluation_policy", {})
                if set(task_parameters) & set(configuration_policy):
                    raise ProtocolValidationError("Configuration duplicates Task evaluation parameters")
                effective["evaluation_policy"] = {**task_parameters, **configuration_policy}
            static_keys = set(SCHEMAS[SCHEMA_FILES["configuration"]]["properties"]) - {"extends"}
            if set(document) & static_keys != set(effective):
                raise ProtocolValidationError("resolved Configuration field set differs from inheritance")
            for key, value in effective.items():
                actual = document.get(key)
                if key == "provider":
                    actual = {field: actual[field] for field in value}
                if actual != value:
                    raise ProtocolValidationError(f"resolved Configuration differs from inheritance at {key}")
    elif kind == "configuration-bundle":
        from veriloggym._runtime import configuration_resolver
        try:
            configuration_resolver.validate_bundle(document)
        except configuration_resolver.ConfigurationError as exc:
            raise ProtocolValidationError(str(exc)) from exc
    elif kind in {"feedback-composition", "feedback-bundle"}:
        from veriloggym import contracts as feedback_contracts
        try:
            if kind == "feedback-composition":
                feedback_contracts.validate_composition(document)
            else:
                feedback_contracts.validate_manifest(document)
        except (feedback_contracts.FeedbackPackageError, ValueError) as exc:
            raise ProtocolValidationError(str(exc)) from exc
    elif kind == "dependency-override":
        from veriloggym._runtime import dependency_overrides
        try:
            dependency_overrides.validate(document)
        except dependency_overrides.DependencyError as exc:
            raise ProtocolValidationError(str(exc)) from exc
    elif kind == "evaluation-plan":
        _validate_evaluation_plan(document)
    elif kind == "workspace":
        _validate_instance_id(document["instance_id"])
    elif kind == "record":
        _validate_record(document)
    elif kind == "trajectory-handle":
        _validate_instance_id(document["instance_id"])
    elif kind == "model-run":
        running = document["status"] == "running"
        external = "external" in document
        agent = document.get('agent_edit')
        if bool(agent) != (external and document['external']['source'] == 'agent-actions'):
            raise ProtocolValidationError('Agent edit summary/source mismatch')
        if agent and (document['status'] != 'sealed' or agent['end_reason'] != document['end_reason']
                      or document['external'].get('timing_source') != 'runtime'):
            raise ProtocolValidationError('Agent edit terminal summary is inconsistent')
        if external and not agent and document['external'].get('timing_source') == 'runtime':
            raise ProtocolValidationError('trainer completion cannot claim Runtime timing')
        unknown_timing = external and document['external'].get('timing_source') == 'unavailable'
        if unknown_timing and any(document.get(k) is not None for k in ('started_at', 'finished_at', 'elapsed_seconds')):
            raise ProtocolValidationError('unobserved external generation cannot claim timestamps')
        reasons = ('completed', 'resource-limit', 'timed-out', 'nonzero-exit') if agent else ('completed', 'resource-limit')
        if external and (running or document["exit_code"] is not None or document["end_reason"] not in reasons):
            raise ProtocolValidationError("external completion has no observed process exit code")
        failure = document.get('resource_failure')
        if bool(failure) != (document['end_reason'] == 'resource-limit') and not (agent and not failure and document['end_reason'] == 'resource-limit'):
            raise ProtocolValidationError('model-run resource failure disagrees with end reason')
        if failure:
            limits = document.get('resource_limits', {})
            exceeded = (failure['observed'] < failure['maximum'] if failure['key'] == 'min_free_bytes'
                        else failure['observed'] > failure['maximum'])
            if limits.get(failure['key']) != failure['maximum'] or not exceeded:
                raise ProtocolValidationError('model-run resource failure disagrees with frozen budget')
        observed = ("finished_at", "timed_out", "end_reason") if external else ("finished_at", "exit_code", "timed_out", "end_reason")
        if not external and failure and failure['key'] == 'min_free_bytes' and document['exit_code'] is None:
            observed = ("finished_at", "timed_out", "end_reason")  # Reserve guard rejected dispatch.
        if unknown_timing:
            observed = ('timed_out', 'end_reason')
        if any((document[field] is None) != running for field in observed):
            raise ProtocolValidationError("model-run observed result disagrees with status")
        if not unknown_timing and "elapsed_seconds" in document and (document["elapsed_seconds"] is None) != running:
            raise ProtocolValidationError("model-run elapsed time disagrees with status")
        if (document["candidate_state_sha256"] is not None) != (document["status"] == "sealed"):
            raise ProtocolValidationError("model-run candidate hash requires sealed status")
        if not running:
            reason, code = document["end_reason"], document["exit_code"]
            if document["timed_out"] != (reason == "timed-out") or (reason == "timed-out" and code != 124 and not agent):
                raise ProtocolValidationError("model-run timeout result is inconsistent")
            if (reason == "completed" and code != 0 and not external) or (reason == "nonzero-exit" and code == 0):
                raise ProtocolValidationError("model-run exit result is inconsistent")
            if reason == "launch-failed" and code != 127:
                raise ProtocolValidationError("model-run launch failure requires exit 127")
            if not unknown_timing and _parse_time(document["finished_at"]) < _parse_time(document["started_at"]):
                raise ProtocolValidationError("model-run finish precedes start")
    elif kind == "candidate-validation":
        _validate_candidate_validation(document)
    elif kind == "execution":
        _validate_execution(document)
    elif kind == "eda-run-event":
        _validate_eda_run_event_shape(document)
    elif kind == "resolved-evaluation-plan":
        _validate_resolved_evaluation_plan(document)
    elif kind == "operation-result":
        _validate_operation_result(document)
    elif kind == "artifact-manifest":
        _validate_artifact_manifest(document)
    elif kind == "diagnostic-item":
        _validate_diagnostic_item(document)
    elif kind == "evidence-identity":
        _validate_evidence_identity(document)
    elif kind == "metric-catalog":
        _ensure_catalogs()
        _validate_metric_catalog_shape(document)
        _cross_validate_metric_and_unit_catalogs(document, DEFAULT_UNIT_CATALOG)
    elif kind == "unit-catalog":
        _validate_unit_catalog_shape(document)
    elif kind == "retention-catalog":
        _validate_retention_catalog_shape(document)
    elif kind == "retention-policy":
        _validate_retention_mapping(document["policy"], allow_legacy_aliases=True)
    elif kind == "operation-feedback":
        _validate_operation_feedback(document)
    elif kind == "scope-feedback":
        _validate_scope_feedback(document)
    elif kind == "qualification-result":
        _validate_qualification_result(document)
    elif kind == "resolved-dataset":
        _validate_resolved_dataset(document)
    elif kind == "dataset-batch":
        _validate_dataset_batch(document)
    elif kind == "batch-feedback":
        _validate_batch_feedback(document)
    elif kind == "gym-request":
        _validate_gym_request(document)


def _validate_document_uncached(kind: str, document: Any) -> None:
    _validate_json_schema(kind, document)
    if not isinstance(document, dict):
        raise ProtocolValidationError("protocol document must be a mapping")
    if kind in {"instance", "workspace", "operation-result", "operation-feedback",
                "scope-result", "scope-feedback", "public-feedback", "batch-feedback",
                "qualification-result"}:
        from veriloggym._runtime import score_policy
        try:
            score_policy.bounds(document)
            if kind not in {"instance", "workspace"}:
                score_policy.validate_tree(document)
        except ValueError as exc:
            raise ProtocolValidationError(str(exc)) from exc
    _validate_semantics(kind, document)


@lru_cache(maxsize=512)
def _validated_document_content(kind: str, encoded: str) -> None:
    # Schemas/catalogs are process-owned constants. File references, definition
    # closure hashes and candidate trees are NOT checked/cached here. Runtime
    # documents are validated by their actual contents, never by file identity.
    _validate_document_uncached(kind, json.loads(encoded))


def validate_document(kind: str, document: Any) -> None:
    _validate_json_compatible(document)
    encoded = json.dumps(document, ensure_ascii=False, allow_nan=False,
                         separators=(',', ':'))
    if len(encoded) <= 128 * 1024:
        _validated_document_content(kind, encoded)
        return
    _validate_document_uncached(kind, document)


def _load_default_catalog(filename: str, kind: str) -> dict[str, Any]:
    document = _load_document(CATALOG_DIR / filename)
    _validate_json_compatible(document)
    _validate_json_schema(kind, document)
    if not isinstance(document, dict):
        raise ProtocolValidationError(f"{kind} must be a mapping")
    if kind == "metric-catalog":
        _validate_metric_catalog_shape(document)
    elif kind == "unit-catalog":
        _validate_unit_catalog_shape(document)
    elif kind == "retention-catalog":
        _validate_retention_catalog_shape(document)
    return document


def _ensure_catalogs() -> None:
    global _CATALOG_READY
    if _CATALOG_READY:
        return
    with _INITIALIZE_LOCK:
        if _CATALOG_READY:
            return
        units = _load_default_catalog('units.yaml', 'unit-catalog')
        metrics = _load_default_catalog('metrics.yaml', 'metric-catalog')
        retention = _load_default_catalog('retention.yaml', 'retention-catalog')
        _cross_validate_metric_and_unit_catalogs(metrics, units)
        globals().update(
            DEFAULT_UNIT_CATALOG=units, DEFAULT_METRIC_CATALOG=metrics,
            DEFAULT_RETENTION_CATALOG=retention,
            DEFAULT_UNIT_BY_ID={entry['unit_id']:entry for entry in units['units']},
            DEFAULT_METRIC_BY_ID={entry['metric_id']:entry for entry in metrics['metrics']},
            DEFAULT_RETENTION_BY_KEY={entry['key']:entry for entry in retention['entries']},
            DEFAULT_RETENTION_ALIAS_BY_KEY={entry['alias']:entry for entry in retention['legacy_aliases']})
        _CATALOG_READY = True


def _validate_timestamp_value(value: str, label: str) -> datetime:
    _ensure_schema_types()
    if not FormatChecker().conforms(value, "date-time"):
        raise ProtocolValidationError(f"{label} is not a date-time: {value}")
    parsed = _parse_time(value)
    if parsed is None or parsed.tzinfo is None:
        raise ProtocolValidationError(f"{label} has no timezone: {value}")
    return parsed


def _canonical_json_field(value: str, expected: type, label: str) -> Any:
    try:
        parsed = json.loads(value, object_pairs_hook=_construct_unique_json_object)
    except (json.JSONDecodeError, ProtocolValidationError) as exc:
        raise ProtocolValidationError(f"{label} is not valid JSON: {exc}") from exc
    if not isinstance(parsed, expected):
        raise ProtocolValidationError(f"{label} must encode a {expected.__name__}")
    _validate_json_compatible(parsed, label)
    canonical = json.dumps(
        parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    if value != canonical:
        raise ProtocolValidationError(
            f"{label} must use canonical compact JSON: {canonical}"
        )
    return parsed


def _read_exact_tsv(path: Path, header: tuple[str, ...], label: str) -> list[list[str]]:
    if not path.is_file():
        raise ProtocolValidationError(f"{label} does not exist: {path}")
    if path.stat().st_size > 64 * 1024 * 1024:
        raise ProtocolValidationError(f"{label} exceeds 64 MiB: {path}")
    rows: list[list[str]] = []
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, delimiter="\t", quoting=csv.QUOTE_NONE)
        try:
            actual_header = tuple(next(reader))
        except StopIteration as exc:
            raise ProtocolValidationError(f"{label} is empty") from exc
        if actual_header != header:
            raise ProtocolValidationError(
                f"{label} header mismatch; expected: " + "\t".join(header)
            )
        for line_number, row in enumerate(reader, start=2):
            if not row or row == [""]:
                raise ProtocolValidationError(
                    f"{label} contains a blank row at line {line_number}"
                )
            if len(row) != len(header):
                raise ProtocolValidationError(
                    f"{label} line {line_number} has {len(row)} fields; "
                    f"expected {len(header)}"
                )
            rows.append(row)
    return rows


def validate_stage_table(path: Path) -> list[dict[str, Any]]:
    raw_rows = _read_exact_tsv(path, STAGE_TABLE_HEADER, "stages.tsv")
    stages: list[dict[str, Any]] = []
    stage_ids: set[str] = set()
    for line_number, fields in enumerate(raw_rows, start=2):
        row = dict(zip(STAGE_TABLE_HEADER, fields, strict=True))
        try:
            schema_version = int(row["schema_version"])
        except ValueError as exc:
            raise ProtocolValidationError(
                f"stages.tsv line {line_number} has a non-integer schema_version"
            ) from exc
        if schema_version != 1:
            raise ProtocolValidationError(
                f"stages.tsv line {line_number} requires schema_version=1"
            )
        for field in ("stage_id", "phase", "target"):
            _validate_identifier_value(row[field], f"stages.tsv line {line_number} {field}")
        for field in ("parent_stage_id", "case_id", "runner_id", "tool_id"):
            if row[field] != "-":
                _validate_identifier_value(
                    row[field], f"stages.tsv line {line_number} {field}"
                )
        for field in ("command_artifact_id", "log_artifact_id"):
            if row[field] != "-":
                _validate_identifier_value(
                    row[field], f"stages.tsv line {line_number} {field}"
                )
        if row["stage_id"] in stage_ids:
            raise ProtocolValidationError(
                f"stages.tsv contains duplicate stage_id: {row['stage_id']}"
            )
        if row["process_status"] not in {
            "exited",
            "timed-out",
            "cancelled",
            "failed-to-start",
            "not-run",
        }:
            raise ProtocolValidationError(
                f"stages.tsv line {line_number} has invalid process_status"
            )
        started = None
        finished = None
        if row["started_at"] != "-":
            started = _validate_timestamp_value(
                row["started_at"], f"stages.tsv line {line_number} started_at"
            )
        if row["finished_at"] != "-":
            finished = _validate_timestamp_value(
                row["finished_at"], f"stages.tsv line {line_number} finished_at"
            )
        if row["process_status"] == "not-run":
            if started is not None or finished is not None or row["exit_code"] != "-":
                raise ProtocolValidationError(
                    f"stages.tsv line {line_number} not-run stage has runtime fields"
                )
        else:
            if started is None or finished is None:
                raise ProtocolValidationError(
                    f"stages.tsv line {line_number} requires start and finish times"
                )
            if finished < started:
                raise ProtocolValidationError(
                    f"stages.tsv line {line_number} finishes before it starts"
                )
        exit_code: int | None = None
        if row["exit_code"] != "-":
            try:
                exit_code = int(row["exit_code"])
            except ValueError as exc:
                raise ProtocolValidationError(
                    f"stages.tsv line {line_number} has a non-integer exit_code"
                ) from exc
            if str(exit_code) != row["exit_code"]:
                raise ProtocolValidationError(
                    f"stages.tsv line {line_number} has a non-canonical exit_code"
                )
        if row["process_status"] == "exited" and exit_code is None:
            raise ProtocolValidationError(
                f"stages.tsv line {line_number} exited stage requires exit_code"
            )
        if row["process_status"] != "exited" and exit_code is not None:
            raise ProtocolValidationError(
                f"stages.tsv line {line_number} non-exited stage must use exit_code=-"
            )
        parsed: dict[str, Any] = {
            **row,
            "schema_version": schema_version,
            "parent_stage_id": _nullable(row["parent_stage_id"]),
            "case_id": _nullable(row["case_id"]),
            "runner_id": _nullable(row["runner_id"]),
            "tool_id": _nullable(row["tool_id"]),
            "started_at": None if started is None else row["started_at"],
            "finished_at": None if finished is None else row["finished_at"],
            "exit_code": exit_code,
            "command_artifact_id": _nullable(row["command_artifact_id"]),
            "log_artifact_id": _nullable(row["log_artifact_id"]),
        }
        stages.append(parsed)
        stage_ids.add(row["stage_id"])

    stage_by_id = {entry["stage_id"]: entry for entry in stages}
    for stage in stages:
        parent = stage["parent_stage_id"]
        if parent is not None and parent not in stage_by_id:
            raise ProtocolValidationError(
                f"stage {stage['stage_id']} references unknown parent {parent}"
            )
        if parent == stage["stage_id"]:
            raise ProtocolValidationError(f"stage {stage['stage_id']} is its own parent")
    for stage in stages:
        seen = {stage["stage_id"]}
        parent = stage["parent_stage_id"]
        while parent is not None:
            if parent in seen:
                raise ProtocolValidationError("stages.tsv parent relationships contain a cycle")
            seen.add(parent)
            parent = stage_by_id[parent]["parent_stage_id"]
    return stages


def _parse_source_refs(value: str, label: str) -> list[dict[str, Any]]:
    refs = _canonical_json_field(value, list, label)
    seen: set[tuple[str, str, str | None]] = set()
    for index, entry in enumerate(refs):
        if not isinstance(entry, dict) or set(entry) != {"id", "kind", "locator"}:
            raise ProtocolValidationError(
                f"{label}[{index}] must contain exactly id, kind, locator"
            )
        if entry["kind"] not in {"artifact", "observation", "stage"}:
            raise ProtocolValidationError(f"{label}[{index}] has invalid kind")
        _validate_identifier_value(entry["id"], f"{label}[{index}].id")
        locator = entry["locator"]
        if locator is not None and (
            not isinstance(locator, str) or not 1 <= len(locator) <= 4096
        ):
            raise ProtocolValidationError(f"{label}[{index}] has invalid locator")
        key = (entry["kind"], entry["id"], locator)
        if key in seen:
            raise ProtocolValidationError(f"{label} contains duplicate references")
        seen.add(key)
    return refs


def _validate_dimension_mapping(dimensions: dict[str, Any], label: str) -> None:
    for name, value in dimensions.items():
        if METRIC_ID_RE.fullmatch(name) is None:
            raise ProtocolValidationError(f"{label} has invalid dimension name {name}")
        if isinstance(value, (dict, list)):
            raise ProtocolValidationError(f"{label} dimension {name} is not scalar")
    _scan_for_secrets(dimensions, label)


def _validate_observation_catalog_entry(row: dict[str, Any], line_number: int) -> None:
    _ensure_catalogs()
    label = f"observations.tsv line {line_number}"
    metric_id = row["metric_id"]
    metric = DEFAULT_METRIC_BY_ID.get(metric_id)
    if metric is None:
        _validate_catalog_extension(metric_id, EXTENSION_METRIC_RE, "metric_id")
    if row["availability"] != "available":
        return

    unit_id = None if row["unit"] == "-" else row["unit"]
    if unit_id is not None and unit_id not in DEFAULT_UNIT_BY_ID:
        _validate_catalog_extension(unit_id, EXTENSION_UNIT_RE, "unit")
    if metric is None:
        return
    if row["value_type"] not in metric["value_types"]:
        raise ProtocolValidationError(
            f"{label} value_type {row['value_type']} is not allowed for {metric_id}"
        )
    if unit_id not in metric["allowed_units"]:
        rendered = "-" if unit_id is None else unit_id
        raise ProtocolValidationError(
            f"{label} unit {rendered} is not allowed for {metric_id}"
        )
    canonical_unit = metric["canonical_unit"]
    if canonical_unit is not None and unit_id != canonical_unit:
        raise ProtocolValidationError(
            f"{label} must normalize {metric_id} to {canonical_unit}"
        )
    if row["value_role"] not in metric["allowed_roles"]:
        raise ProtocolValidationError(
            f"{label} value_role {row['value_role']} is not allowed for {metric_id}"
        )
    enum_values = metric["enum_values"]
    if enum_values is not None and row["value"] not in enum_values:
        raise ProtocolValidationError(
            f"{label} enum value {row['value']} is not allowed for {metric_id}"
        )


def validate_observation_table(path: Path) -> list[dict[str, Any]]:
    raw_rows = _read_exact_tsv(
        path, OBSERVATION_TABLE_HEADER, "observations.tsv"
    )
    observations: list[dict[str, Any]] = []
    observation_ids: set[str] = set()
    for line_number, fields in enumerate(raw_rows, start=2):
        row = dict(zip(OBSERVATION_TABLE_HEADER, fields, strict=True))
        try:
            schema_version = int(row["schema_version"])
        except ValueError as exc:
            raise ProtocolValidationError(
                f"observations.tsv line {line_number} has a non-integer schema_version"
            ) from exc
        if schema_version != 1:
            raise ProtocolValidationError(
                f"observations.tsv line {line_number} requires schema_version=1"
            )
        _validate_identifier_value(
            row["observation_id"],
            f"observations.tsv line {line_number} observation_id",
        )
        _validate_identifier_value(
            row["stage_id"], f"observations.tsv line {line_number} stage_id"
        )
        if METRIC_ID_RE.fullmatch(row["metric_id"]) is None:
            raise ProtocolValidationError(
                f"observations.tsv line {line_number} has invalid metric_id"
            )
        if row["observation_id"] in observation_ids:
            raise ProtocolValidationError(
                "observations.tsv contains duplicate observation_id: "
                + row["observation_id"]
            )
        if row["availability"] not in {
            "available",
            "not-measured",
            "not-applicable",
            "unavailable",
        }:
            raise ProtocolValidationError(
                f"observations.tsv line {line_number} has invalid availability"
            )
        if row["comparability"] not in {
            "comparable",
            "not-comparable",
            "unknown",
        }:
            raise ProtocolValidationError(
                f"observations.tsv line {line_number} has invalid comparability"
            )
        if row["target_relation"] not in {"-", "at-least", "at-most"}:
            raise ProtocolValidationError(
                f"observations.tsv line {line_number} has invalid target_relation"
            )
        if (row["target"] == "-") != (row["target_relation"] == "-"):
            raise ProtocolValidationError(
                f"observations.tsv line {line_number} target and target_relation "
                "must either both be present or both use -"
            )
        parsed_bounds: dict[str, Decimal] = {}
        for field in ("max", "target"):
            if row[field] == "-":
                continue
            try:
                parsed_bound = Decimal(row[field])
            except InvalidOperation as exc:
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} {field} is not a number"
                ) from exc
            if not parsed_bound.is_finite():
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} {field} is not finite"
                )
            parsed_bounds[field] = parsed_bound
        value_fields = ("value_type", "value", "unit", "raw_value", "raw_unit")
        if row["availability"] != "available":
            if any(row[field] != "-" for field in value_fields) or row["value_role"] != "-":
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} unavailable value must use -"
                )
        else:
            if row["value_type"] not in {"integer", "number", "boolean", "enum"}:
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} has invalid value_type"
                )
            if row["value"] == "-":
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} available value is missing"
                )
            if row["value_role"] not in {
                "reported",
                "estimated",
                "derived",
                "threshold",
                "reference",
            }:
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} has invalid value_role"
                )
            if row["value_type"] == "integer":
                try:
                    parsed_value = int(row["value"])
                except ValueError as exc:
                    raise ProtocolValidationError(
                        f"observations.tsv line {line_number} value is not an integer"
                    ) from exc
                if str(parsed_value) != row["value"]:
                    raise ProtocolValidationError(
                        f"observations.tsv line {line_number} integer is not canonical"
                    )
            elif row["value_type"] == "number":
                try:
                    parsed_value = json.loads(row["value"])
                except json.JSONDecodeError as exc:
                    raise ProtocolValidationError(
                        f"observations.tsv line {line_number} value is not a number"
                    ) from exc
                if (
                    isinstance(parsed_value, bool)
                    or not isinstance(parsed_value, (int, float))
                    or not math.isfinite(float(parsed_value))
                ):
                    raise ProtocolValidationError(
                        f"observations.tsv line {line_number} value is not finite"
                    )
            elif row["value_type"] == "boolean" and row["value"] not in {"true", "false"}:
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} Boolean must be true or false"
                )
            elif row["value_type"] == "enum" and not row["value"]:
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} enum is empty"
                )
            if row["unit"] != "-" and UNIT_RE.fullmatch(row["unit"]) is None:
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} has invalid unit"
                )
            if row["raw_unit"] != "-" and UNIT_RE.fullmatch(row["raw_unit"]) is None:
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} has invalid raw_unit"
                )
            if parsed_bounds and row["value_type"] not in {"integer", "number"}:
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} max/target require a "
                    "numeric value_type"
                )
            if "max" in parsed_bounds:
                numeric_value = Decimal(row["value"])
                if numeric_value > parsed_bounds["max"]:
                    raise ProtocolValidationError(
                        f"observations.tsv line {line_number} value exceeds max"
                    )
            if (
                "max" in parsed_bounds
                and "target" in parsed_bounds
                and row["target_relation"] == "at-least"
                and parsed_bounds["target"] > parsed_bounds["max"]
            ):
                raise ProtocolValidationError(
                    f"observations.tsv line {line_number} at-least target exceeds max"
                )
        if not row["subject"] or len(row["subject"]) > 4096:
            raise ProtocolValidationError(
                f"observations.tsv line {line_number} has invalid subject"
            )
        dimensions = _canonical_json_field(
            row["dimensions"], dict, f"observations.tsv line {line_number} dimensions"
        )
        _validate_dimension_mapping(
            dimensions, f"observations.tsv line {line_number}.dimensions"
        )
        source_refs = _parse_source_refs(
            row["source_refs"],
            f"observations.tsv line {line_number} source_refs",
        )
        parsed_row: dict[str, Any] = {
            **row,
            "schema_version": schema_version,
            "dimensions": dimensions,
            "source_refs": source_refs,
        }
        _validate_observation_catalog_entry(parsed_row, line_number)
        observations.append(parsed_row)
        observation_ids.add(row["observation_id"])
    return observations


def validate_diagnostic_list(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        raise ProtocolValidationError(f"diagnostics.jsonl does not exist: {path}")
    if path.stat().st_size > 64 * 1024 * 1024:
        raise ProtocolValidationError(f"diagnostics.jsonl exceeds 64 MiB: {path}")
    diagnostics: list[dict[str, Any]] = []
    diagnostic_ids: set[str] = set()
    with path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, start=1):
            if not line.endswith("\n"):
                raise ProtocolValidationError(
                    f"diagnostics.jsonl line {line_number} has no newline terminator"
                )
            serialized = line[:-1]
            if not serialized:
                raise ProtocolValidationError(
                    f"diagnostics.jsonl contains a blank line at {line_number}"
                )
            try:
                document = json.loads(
                    serialized, object_pairs_hook=_construct_unique_json_object
                )
                validate_document("diagnostic-item", document)
            except (json.JSONDecodeError, ProtocolValidationError) as exc:
                raise ProtocolValidationError(
                    f"diagnostics.jsonl line {line_number}: {exc}"
                ) from exc
            diagnostic_id = document["diagnostic_id"]
            if diagnostic_id in diagnostic_ids:
                raise ProtocolValidationError(
                    f"diagnostics.jsonl contains duplicate diagnostic_id: {diagnostic_id}"
                )
            diagnostic_ids.add(diagnostic_id)
            diagnostics.append(document)
    return diagnostics


def validate_evidence_bundle(
    path: Path, *, artifact_manifest: dict[str, Any] | None = None
) -> None:
    """Validate all Evidence relationships against one Artifact inventory.

    Runtime may supply an in-memory inventory before Feedback/retention. It is
    validated with the same rules as the final manifest but is not published.
    Ordinary callers continue to validate the persisted artifacts.yaml.
    """
    if not path.is_dir():
        raise ProtocolValidationError(f"Evidence bundle is not a directory: {path}")
    identity = _load_document(path / "identity.yaml")
    validate_document("evidence-identity", identity)
    stages = validate_stage_table(path / "stages.tsv")
    observations = validate_observation_table(path / "observations.tsv")
    diagnostics = validate_diagnostic_list(path / "diagnostics.jsonl")
    manifest = (
        _load_document(path / "artifacts.yaml")
        if artifact_manifest is None
        else artifact_manifest
    )
    validate_document("artifact-manifest", manifest)

    if identity["execution_id"] != manifest["execution_id"]:
        raise ProtocolValidationError(
            "Evidence identity and Artifact manifest name different Executions"
        )

    stage_ids = {entry["stage_id"] for entry in stages}
    observation_ids = {entry["observation_id"] for entry in observations}
    artifact_ids = {entry["artifact_id"] for entry in manifest["artifacts"]}
    artifact_by_id = {
        entry["artifact_id"]: entry for entry in manifest["artifacts"]
    }
    stage_by_id = {entry["stage_id"]: entry for entry in stages}
    fixed_dimensions = identity["fixed_dimensions"]

    for stage in stages:
        for field, expected_class in (
            ("command_artifact_id", "command"),
            ("log_artifact_id", "raw-log"),
        ):
            artifact_id = stage[field]
            if artifact_id is None:
                continue
            if artifact_id not in artifact_ids:
                raise ProtocolValidationError(
                    f"stage {stage['stage_id']} references unknown Artifact {artifact_id}"
                )
            if artifact_by_id[artifact_id]["artifact_class"] != expected_class:
                raise ProtocolValidationError(
                    f"stage {stage['stage_id']} {field} has wrong Artifact class"
                )
    for artifact in manifest["artifacts"]:
        producer_stage = artifact["producer_stage_id"]
        if producer_stage is not None and producer_stage not in stage_ids:
            raise ProtocolValidationError(
                f"Artifact {artifact['artifact_id']} references unknown producer stage"
            )
        retention_key = artifact["retention_key"]
        retention_entry = DEFAULT_RETENTION_BY_KEY.get(retention_key)
        if (
            retention_entry is not None
            and retention_entry["stage_phases"]
            and producer_stage is not None
            and stage_by_id[producer_stage]["phase"]
            not in retention_entry["stage_phases"]
        ):
            raise ProtocolValidationError(
                f"Artifact {artifact['artifact_id']} retention key {retention_key} "
                f"does not apply to phase {stage_by_id[producer_stage]['phase']}"
            )
    for observation in observations:
        if observation["stage_id"] not in stage_ids:
            raise ProtocolValidationError(
                f"Observation {observation['observation_id']} references unknown stage"
            )
        repeated = sorted(set(observation["dimensions"]) & set(fixed_dimensions))
        if repeated:
            raise ProtocolValidationError(
                f"Observation {observation['observation_id']} repeats fixed dimensions: "
                + ", ".join(repeated)
            )
        metric = DEFAULT_METRIC_BY_ID.get(observation["metric_id"])
        if metric is not None and observation["comparability"] == "comparable":
            effective_dimensions = {**fixed_dimensions, **observation["dimensions"]}
            missing_dimensions = [
                name
                for name in metric["required_comparability_dimensions"]
                if effective_dimensions.get(name) is None
            ]
            if missing_dimensions:
                raise ProtocolValidationError(
                    f"Observation {observation['observation_id']} is comparable but "
                    "lacks dimensions: " + ", ".join(missing_dimensions)
                )
    for diagnostic in diagnostics:
        stage_id = diagnostic["stage_id"]
        if stage_id is not None and stage_id not in stage_ids:
            raise ProtocolValidationError(
                f"Diagnostic {diagnostic['diagnostic_id']} references unknown stage"
            )
        repeated = sorted(set(diagnostic["dimensions"]) & set(fixed_dimensions))
        if repeated:
            raise ProtocolValidationError(
                f"Diagnostic {diagnostic['diagnostic_id']} repeats fixed dimensions: "
                + ", ".join(repeated)
            )

    def validate_refs(owner: str, refs: list[dict[str, Any]]) -> None:
        identities = {
            "artifact": artifact_ids,
            "observation": observation_ids,
            "stage": stage_ids,
        }
        for ref in refs:
            if ref["id"] not in identities[ref["kind"]]:
                raise ProtocolValidationError(
                    f"{owner} references unknown {ref['kind']} {ref['id']}"
                )

    observation_sources: dict[str, set[str]] = {}
    for observation in observations:
        validate_refs(
            f"Observation {observation['observation_id']}", observation["source_refs"]
        )
        observation_sources[observation["observation_id"]] = {
            ref["id"]
            for ref in observation["source_refs"]
            if ref["kind"] == "observation"
        }
    for diagnostic in diagnostics:
        validate_refs(
            f"Diagnostic {diagnostic['diagnostic_id']}", diagnostic["source_refs"]
        )

    require_acyclic(observation_sources, "Observation source references contain a cycle")


def _nullable(value: str) -> str | None:
    return None if value == "-" else value


def _nullable_list(value: str) -> list[str] | None:
    if value == "-":
        return None
    if not value:
        raise ProtocolValidationError("list-valued EDA Run field is empty; use - for null")
    parts = value.split(",")
    if any(not part or part.strip() != part for part in parts):
        raise ProtocolValidationError(f"invalid comma-separated EDA Run field: {value}")
    return parts


def _parse_eda_run_row(row: list[str], line_number: int) -> dict[str, Any]:
    if len(row) != len(EDA_RUN_HEADER):
        raise ProtocolValidationError(
            f"runs.tsv line {line_number} has {len(row)} fields; "
            f"expected {len(EDA_RUN_HEADER)}"
        )
    raw = dict(zip(EDA_RUN_HEADER, row, strict=True))
    try:
        schema_version = int(raw["schema_version"])
        event_seq = int(raw["event_seq"])
    except ValueError as exc:
        raise ProtocolValidationError(
            f"runs.tsv line {line_number} has a non-integer version or sequence"
        ) from exc
    return {
        "schema_version": schema_version,
        "event_seq": event_seq,
        "eda_run_id": raw["eda_run_id"],
        "event": raw["event"],
        "timestamp": raw["timestamp"],
        "status": raw["status"],
        "requested_scope": _nullable_list(raw["requested_scope"]),
        "evaluation_plan_id": _nullable(raw["evaluation_plan_id"]),
        "evaluation_plan_sha256": _nullable(raw["evaluation_plan_sha256"]),
        "resolved_plan_path": _nullable(raw["resolved_plan_path"]),
        "resolved_plan_sha256": _nullable(raw["resolved_plan_sha256"]),
        "expected_operations": _nullable_list(raw["expected_operations"]),
        "execution_id": _nullable(raw["execution_id"]),
        "operation": _nullable(raw["operation"]),
        "failure_kind": _nullable(raw["failure_kind"]),
        "retention_policy_path": _nullable(raw["retention_policy_path"]),
        "retention_policy_sha256": _nullable(raw["retention_policy_sha256"]),
        "scope_feedback_path": _nullable(raw["scope_feedback_path"]),
        "scope_feedback_sha256": _nullable(raw["scope_feedback_sha256"]),
    }


def _validate_eda_run_groups(events: list[dict[str, Any]]) -> None:
    by_run: dict[str, list[dict[str, Any]]] = defaultdict(list)
    producers, finished_runs = {}, set()
    for event in events:
        by_run[event["eda_run_id"]].append(event)
        if event['event'] == 'execution-created':
            if event['execution_id'] in producers:
                raise ProtocolValidationError('Execution has multiple producing Runs')
            producers[event['execution_id']] = event
        elif event['event'] == 'completed':
            finished_runs.add(event['eda_run_id'])
        elif event['event'] == 'execution-reused':
            source = producers.get(event['execution_id'])
            if (source is None or source['eda_run_id'] == event['eda_run_id']
                    or source['eda_run_id'] not in finished_runs or source['operation'] != 'synthesis'):
                raise ProtocolValidationError('Reused Synthesis must belong to an earlier completed Run')

    for eda_run_id, run_events in by_run.items():
        if run_events[0]["event"] != "requested":
            raise ProtocolValidationError(
                f"EDA Run {eda_run_id} does not begin with requested"
            )
        expected_seq = 1
        started = False
        terminal = False
        requested_scope = set(run_events[0]["requested_scope"] or [])
        created: dict[str, str] = {}
        created_by_operation: dict[str, str] = {}
        completed_executions: set[str] = set()
        previous_timestamp: datetime | None = None

        for event in run_events:
            if event["event_seq"] != expected_seq:
                raise ProtocolValidationError(
                    f"EDA Run {eda_run_id} expected event_seq={expected_seq}, "
                    f"got {event['event_seq']}"
                )
            expected_seq += 1
            event_timestamp = _parse_time(event["timestamp"])
            if event_timestamp is None:  # guarded by the event JSON Schema
                raise ProtocolValidationError(
                    f"EDA Run {eda_run_id} event has no timestamp"
                )
            if previous_timestamp is not None and event_timestamp < previous_timestamp:
                raise ProtocolValidationError(
                    f"EDA Run {eda_run_id} event timestamp moves backwards"
                )
            previous_timestamp = event_timestamp
            if terminal:
                raise ProtocolValidationError(
                    f"EDA Run {eda_run_id} contains an event after terminal state"
                )

            event_name = event["event"]
            if event_name == "started":
                if started:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} contains multiple started events"
                    )
                started = True
            elif event_name in EXECUTION_BIND_EVENTS:
                if not started:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} creates an Execution before started"
                    )
                execution_id = event["execution_id"]
                operation = event["operation"]
                if operation not in requested_scope:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} creates unexpected Operation {operation}"
                    )
                if execution_id in created:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} creates duplicate Execution {execution_id}"
                    )
                if operation in created_by_operation:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} creates duplicate Operation {operation}"
                    )
                created[execution_id] = operation
                created_by_operation[operation] = execution_id
                if event_name == 'execution-reused':
                    if 'implementation' not in requested_scope:
                        raise ProtocolValidationError('Synthesis reuse requires an Implementation consumer')
                    completed_executions.add(execution_id)
            elif event_name == "execution-terminal":
                execution_id = event["execution_id"]
                operation = event["operation"]
                if created.get(execution_id) != operation:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} terminates unknown or mismatched Execution "
                        f"{execution_id}"
                    )
                if execution_id in completed_executions:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} terminates Execution {execution_id} twice"
                    )
                completed_executions.add(execution_id)
            elif event_name == "completed":
                if not started:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} completes without started"
                    )
                if set(created) != completed_executions:
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} completes with non-terminal Executions"
                    )
                # An explicitly failed startup may end before all directories
                # exist. Its Scope Feedback must carry startup_failure; normal
                # completion still requires exactly the requested Operations.
                if set(created.values()) != requested_scope and event["failure_kind"] != "infrastructure_error":
                    raise ProtocolValidationError(
                        f"EDA Run {eda_run_id} does not create every requested Operation"
                    )
                terminal = True
            elif event_name in {"failed", "cancelled"}:
                terminal = True

        if not terminal:
            continue


def validate_eda_run_log(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        raise ProtocolValidationError(f"EDA Run log does not exist: {path}")
    events: list[dict[str, Any]] = []
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, delimiter="\t", quoting=csv.QUOTE_NONE)
        try:
            header = tuple(next(reader))
        except StopIteration as exc:
            raise ProtocolValidationError("runs.tsv is empty") from exc
        if header != EDA_RUN_HEADER:
            raise ProtocolValidationError(
                "runs.tsv header mismatch; expected: " + "\t".join(EDA_RUN_HEADER)
            )
        for line_number, row in enumerate(reader, start=2):
            if not row or row == [""]:
                raise ProtocolValidationError(
                    f"runs.tsv contains a blank row at line {line_number}"
                )
            event = _parse_eda_run_row(row, line_number)
            try:
                validate_document("eda-run-event", event)
            except ProtocolValidationError as exc:
                raise ProtocolValidationError(
                    f"runs.tsv line {line_number}: {exc}"
                ) from exc
            events.append(event)
    if not events:
        raise ProtocolValidationError("runs.tsv has a header but no events")
    _validate_eda_run_groups(events)
    return events


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate a SiliconGym core, extension or governance document."
    )
    parser.add_argument(
        "kind",
        choices=sorted((*SCHEMA_FILES.keys(), *CUSTOM_FILE_KINDS)),
        help=(
            "protocol kind; table/list kinds validate their exact file format and "
            "evidence-bundle validates Context plus the four Evidence planes"
        ),
    )
    parser.add_argument("path", type=Path, help="protocol document, table, list, or bundle")
    parser.add_argument("--quiet", action="store_true", help="suppress success output")
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    try:
        if arguments.kind == "eda-run-log":
            validate_eda_run_log(arguments.path)
        elif arguments.kind == "stage-table":
            validate_stage_table(arguments.path)
        elif arguments.kind == "observation-table":
            validate_observation_table(arguments.path)
        elif arguments.kind == "diagnostic-list":
            validate_diagnostic_list(arguments.path)
        elif arguments.kind == "evidence-bundle":
            validate_evidence_bundle(arguments.path)
        else:
            document = _load_document(arguments.path)
            validate_document(arguments.kind, document)
    except (ProtocolValidationError, OSError) as exc:
        print(f"protocol validation failed: {exc}", file=sys.stderr)
        return 2
    if not arguments.quiet:
        print(f"valid {arguments.kind}: {arguments.path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
