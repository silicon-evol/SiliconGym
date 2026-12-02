"""Qualification index metadata and live certificate verification.

The index writer and Dataset admission share these rules. This module owns no
Dataset policy or execution state and never caches file verification results.
"""
from __future__ import annotations

import csv
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from veriloggym._runtime import project_paths
from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym._runtime.file_io import sha256_bytes, sha256_file as _sha256_file
from .contracts import normalize_eda_scope, validate_relative_path
from .registry import RegistryInstance, SHA256_RE

FACET_NAMES = (
    "executable", "reference_candidate", "negative_paths",
    "oracle_isolation", "agent_visibility",
)
QUALIFICATION_STATUSES = {"passed", "failed", "unqualified", "stale"}
QUALIFICATION_HEADER = (
    "qualification_format_version", "qualification_id", "instance_id",
    "definition_sha256", "eda_scope", *FACET_NAMES,
    "result_path", "result_sha256", "stale_reason",
)


class QualificationError(ValueError):
    """A malformed or unavailable Qualification index or certificate."""


def reference_binding(plan, environments, *, dispatch=None, default_dispatch=None):
    """Pure projection for exact reference lookup; this verifies no evidence.

    Callers retain their phase-specific identity/preflight checks. A declared
    environment passed here is not proof that it was observed or may score zero.
    """
    return deepcopy({
        'eda_scope': plan['eda_scope'],
        'evaluation_plan': {'id': plan['source_plan']['id'], 'source_sha256': plan['source_plan']['sha256']},
        'configurations': [{'operation': node['operation'],
            **{key: node['configuration'][key] for key in ('id', 'sha256')}} for node in plan['nodes']],
        'environments': environments,
        **({'dispatch': dispatch, 'default_dispatch': dispatch == default_dispatch} if dispatch is not None else {}),
    })


@dataclass(frozen=True)
class QualificationAssertion:
    qualification_id: str
    instance_id: str
    definition_sha256: str
    eda_scope: tuple[str, ...]
    facets: Mapping[str, str]
    result_path: str
    result_sha256: str
    stale_reason: str | None


def reference_stale_reason(
    root: Path, reference: Mapping[str, str], label: str
) -> str | None:
    serialized = reference["path"]
    if (
        not serialized
        or "\\" in serialized
        or serialized.startswith("/")
        or any(part in {"", ".", ".."} for part in serialized.split("/"))
    ):
        return f"{label} has an unsafe path"
    try:
        candidate = project_paths.resolve_logical_path(serialized, repo_root=root)
    except project_paths.ProjectPathError:
        return f"{label} has an unsafe path"
    if candidate.is_symlink() or not candidate.is_file():
        return f"{label} is unavailable"
    try:
        project_paths.logical_path(candidate, repo_root=root)
    except ValueError:
        return f"{label} escapes project roots"
    if _sha256_file(candidate) != reference["sha256"]:
        return f"{label} sha256 changed"
    return None


def _stale_reasons(
    root: Path,
    document: Mapping[str, Any],
    instances: Mapping[str, RegistryInstance],
) -> list[str]:
    reasons: list[str] = []
    instance = document["instance"]
    current = instances.get(instance["id"])
    if current is None:
        reasons.append("Instance is absent from the current Registry")
    elif current.definition_sha256 != instance["definition_sha256"]:
        reasons.append(
            "definition_sha256 changed "
            f"({instance['definition_sha256']} -> {current.definition_sha256})"
        )
    suite = document["key"]["suite"]
    reason = reference_stale_reason(root, suite, "Qualification suite")
    if reason is not None:
        reasons.append(reason)
    for evidence in document["evidence"]:
        if evidence["kind"] != "audit-report":
            continue
        reason = reference_stale_reason(
            root, evidence, f"audit evidence {evidence['evidence_id']}"
        )
        if reason is not None:
            reasons.append(reason)
    return reasons


def read_index(path: Path) -> dict[tuple[str, tuple[str, ...]], tuple[QualificationAssertion, ...]]:
    """Parse metadata once; certificate contents are checked only when selected."""
    if path.is_symlink() or not path.is_file():
        raise QualificationError(
            f"Qualification index does not exist: {path}. Install the data pack's "
            "qualification evidence/index, or select one with --qualification-index; "
            "inspection never creates qualifications."
        )
    assertions: dict[tuple[str, tuple[str, ...]], list[QualificationAssertion]] = {}
    seen_ids: set[str] = set()
    folded_ids: set[str] = set()
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, delimiter="\t")
        if tuple(reader.fieldnames or ()) != QUALIFICATION_HEADER:
            raise QualificationError(
                "Qualification index header mismatch; expected: "
                + "\t".join(QUALIFICATION_HEADER)
            )
        for line_number, row in enumerate(reader, start=2):
            if None in row or any(value is None for value in row.values()):
                raise QualificationError(
                    f"Qualification index line {line_number} has missing or extra columns"
                )
            if row["qualification_format_version"] != "1":
                raise QualificationError(
                    f"Qualification index line {line_number} requires format version 1"
                )
            qualification_id = row["qualification_id"]
            try:
                PROTOCOL._validate_identifier_value(
                    qualification_id, "Qualification ID"
                )
                PROTOCOL._validate_instance_id(row["instance_id"])
            except PROTOCOL.ProtocolValidationError as exc:
                raise QualificationError(
                    f"Qualification index line {line_number}: {exc}"
                ) from exc
            if qualification_id in seen_ids:
                raise QualificationError(
                    f"Qualification index repeats ID: {qualification_id}"
                )
            if qualification_id.casefold() in folded_ids:
                raise QualificationError(f"case-fold Qualification ID collision: {qualification_id}")
            seen_ids.add(qualification_id)
            folded_ids.add(qualification_id.casefold())
            if SHA256_RE.fullmatch(row["definition_sha256"]) is None:
                raise QualificationError(
                    f"Qualification index line {line_number} has invalid definition hash"
                )
            try:
                scope = normalize_eda_scope(row["eda_scope"].split(","))
            except PROTOCOL.ProtocolValidationError as exc:
                raise QualificationError(f"Qualification index line {line_number}: {exc}") from exc
            facets = {name: row[name] for name in FACET_NAMES}
            invalid = {
                name: status
                for name, status in facets.items()
                if status not in QUALIFICATION_STATUSES
            }
            if invalid:
                raise QualificationError(
                    f"Qualification index line {line_number} has invalid facet status: "
                    f"{invalid}"
                )
            if SHA256_RE.fullmatch(row["result_sha256"]) is None:
                raise QualificationError(f"Qualification index line {line_number} has invalid result hash")
            try:
                PROTOCOL._validate_relative_path(row["result_path"], "Qualification result")
            except PROTOCOL.ProtocolValidationError as exc:
                raise QualificationError(f"Qualification index line {line_number}: {exc}") from exc
            assertions.setdefault((row["instance_id"], scope), []).append(
                QualificationAssertion(
                    qualification_id=qualification_id,
                    instance_id=row["instance_id"],
                    definition_sha256=row["definition_sha256"],
                    eda_scope=scope,
                    facets=facets,
                    result_path=row["result_path"],
                    result_sha256=row["result_sha256"],
                    stale_reason=None if row["stale_reason"] == "-" else row["stale_reason"],
                )
            )
    return {key: tuple(rows) for key, rows in assertions.items()}


def read_result(root: Path, serialized: str, instances: Mapping[str, RegistryInstance], *,
                expected: QualificationAssertion | None = None) -> tuple[QualificationAssertion, dict]:
    """Read one certificate; optionally verify an index row against its live contents."""
    label = "Qualification result" + (f" {expected.qualification_id}" if expected else "")
    try:
        validate_relative_path(serialized, label)
        path = project_paths.resolve_logical_path(serialized, repo_root=root)
        if path.is_symlink() or not path.is_file():
            raise QualificationError(f"{label} is not a regular non-symlink file: {serialized}")
        project_paths.logical_path(path, repo_root=root)
        data = path.read_bytes()
    except (OSError, ValueError) as exc:
        raise QualificationError(str(exc)) from exc
    digest = sha256_bytes(data)
    if expected is not None and digest != expected.result_sha256:
        raise QualificationError(
            f"Qualification result hash changed for {expected.qualification_id}; rebuild the Qualification index")
    try:
        document = PROTOCOL._parse_text(data.decode("utf-8"), json_format=path.suffix.lower() == ".json")
        PROTOCOL.validate_document("qualification-result", document)
    except (UnicodeError, PROTOCOL.ProtocolValidationError) as exc:
        raise QualificationError(f"{label}: {exc}") from exc
    identity = (document["qualification_id"], document["instance"]["id"],
                document["instance"]["definition_sha256"], tuple(document["key"]["eda_scope"]))
    if expected is not None and identity != (expected.qualification_id, expected.instance_id,
                                             expected.definition_sha256, expected.eda_scope):
        raise QualificationError(f"Qualification index/result identity mismatch: {expected.qualification_id}")
    if path.stem != document["qualification_id"]:
        raise QualificationError(
            f"Qualification result filename/ID mismatch: {path.name} != {document['qualification_id']}.yaml")
    reasons = _stale_reasons(root, document, instances)
    assertion = QualificationAssertion(
        *identity,
        facets={name: "stale" if reasons else document["facets"][name]["status"] for name in FACET_NAMES},
        result_path=serialized, result_sha256=digest,
        stale_reason="; ".join(reasons) if reasons else None,
    )
    if expected is not None and assertion != expected:
        raise QualificationError(f"Qualification index is stale for {expected.qualification_id}; rebuild it")
    return assertion, document
