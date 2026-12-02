"""Pure protocol values and feedback rules, without schema IO or execution state.

Existing validator/runtime/publisher entry points re-export these authorities.
"""
from __future__ import annotations

import re
from graphlib import CycleError, TopologicalSorter
from typing import Iterable

OPERATION_ORDER = ("rtl-simulation", "synthesis", "implementation", "report-analysis", "formal-verification")
STAGE_TABLE_HEADER = (
    "schema_version", "stage_id", "parent_stage_id", "phase", "target", "case_id",
    "runner_id", "tool_id", "started_at", "finished_at", "process_status", "exit_code",
    "command_artifact_id", "log_artifact_id",
)
OBSERVATION_TABLE_HEADER = (
    "schema_version", "observation_id", "stage_id", "metric_id", "availability", "value_type",
    "value", "max", "target", "target_relation", "unit", "raw_value", "raw_unit", "value_role",
    "comparability", "subject", "dimensions", "source_refs",
)
IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
SAFE_ID_RE = IDENTIFIER_RE


class ProtocolValidationError(ValueError):
    """A stable, user-facing protocol validation failure."""


def require_acyclic(predecessors, message: str) -> None:
    """Check a graph whose nodes and references the owning rule has validated."""
    try:
        TopologicalSorter(predecessors).prepare()
    except CycleError as exc:
        raise ProtocolValidationError(message) from exc


def normalize_eda_scope(values: Iterable[str]) -> tuple[str, ...]:
    scope = tuple(values)
    if not scope:
        raise ProtocolValidationError("EDA Scope cannot be empty")
    if any(not isinstance(operation, str) for operation in scope):
        raise ProtocolValidationError("EDA Scope Operations must be strings")
    if len(scope) != len(set(scope)):
        raise ProtocolValidationError("EDA Scope contains duplicate Operations")
    unknown = sorted(set(scope) - set(OPERATION_ORDER))
    if unknown:
        raise ProtocolValidationError("EDA Scope contains unknown Operations: " + ", ".join(unknown))
    if "implementation" in scope and "synthesis" not in scope:
        raise ProtocolValidationError("implementation requires synthesis in the same EDA Scope")
    return tuple(operation for operation in OPERATION_ORDER if operation in scope)


def validate_instance_id(instance_id: str) -> None:
    if any(character in instance_id for character in ("/", "\\", "\x00", "\r", "\n", "\t")):
        raise ProtocolValidationError("instance_id contains a forbidden path character")
    parts = instance_id.split("--")
    if len(parts) != 7 or parts[1] != "subdesigns" or parts[3] != "tasks" or parts[5] != "instances":
        raise ProtocolValidationError(
            "instance_id must encode "
            "<design>--subdesigns--<subdesign>--tasks--<task>--instances--<instance>"
        )
    if any(not part for part in parts):
        raise ProtocolValidationError("instance_id contains an empty -- separated segment")


def validate_relative_path(value: str, location: str) -> None:
    if not isinstance(value, str):
        return
    if "\\" in value or any(character in value for character in ("\x00", "\r", "\n", "\t")):
        raise ProtocolValidationError(f"{location} is not a safe POSIX relative path")
    # pathlib normalizes repeated separators and '.' segments. Protocol paths
    # are identities, so validate their serialized spelling before any lookup.
    if value.startswith("/") or any(
        part in {"", ".", ".."} for part in value.split("/")
    ):
        raise ProtocolValidationError(f"{location} is not a safe POSIX relative path")


def validate_identifier_value(value: str, label: str) -> None:
    if not isinstance(value, str) or not 1 <= len(value) <= 160:
        raise ProtocolValidationError(f"{label} is not a valid identifier")
    if IDENTIFIER_RE.fullmatch(value) is None:
        raise ProtocolValidationError(f"{label} is not a valid identifier: {value}")


class RuntimeProtocolError(ValueError):
    """Stable user-facing runtime failure."""


def require_safe_id(label: str, value: str) -> None:
    if len(value) > 160 or SAFE_ID_RE.fullmatch(value) is None:
        raise RuntimeProtocolError(f"invalid {label}: {value}")


def require_relative_path(label: str, value: str) -> None:
    try:
        validate_relative_path(value, label)
    except ProtocolValidationError as exc:
        raise RuntimeProtocolError(str(exc)) from exc


class FeedbackPackageError(ValueError):
    pass


def _require(condition, text):
    if not condition:
        raise FeedbackPackageError(text)


def _unique_paths(files):
    names = []
    for entry in files:
        require_relative_path("Feedback filename", entry["path"])
        name = entry["path"].casefold()
        _require(not any(name == old or name.startswith(old + "/") or old.startswith(name + "/") for old in names),
                 "Feedback filenames collide or overlap")
        names.append(name)


def validate_composition(document):
    _unique_paths(document["files"])
    for entry in document["files"]:
        kind = entry["kind"]
        base = {"path", "kind", "media_type", "max_bytes"}
        if kind in {"execution-file", "vcd-window"}:
            required = {"operation", "source_path", "disclosure"}
            if kind == "vcd-window":
                required |= {"signals", "start_tick", "end_tick", "case_id"}
            _require(required <= set(entry), "execution Feedback source lacks reviewed disclosure or selection")
            _require(entry["source_path"].split("/")[0] in {"logs", "evidence", "artifacts", "waves", "manifests"},
                     "Feedback source must be an explicit EDA output, not source/oracle/runtime files")
            require_relative_path("Feedback source", entry["source_path"])
            allowed = base | required | ({"start_line", "line_count"} if kind == "execution-file" else set())
            if kind == "vcd-window":
                _require(entry["start_tick"] <= entry["end_tick"], "invalid waveform window")
        elif kind == "text":
            _require("text" in entry, "text Feedback file lacks text")
            allowed = base | {"text"}
        else:
            allowed = base
        _require(not set(entry) - allowed, "Feedback file contains irrelevant or unknown source fields")


def validate_manifest(document):
    _unique_paths(document["files"])
    for entry in document["files"]:
        available = entry["availability"] == "available"
        _require((entry["sha256"] is not None) == available and (entry["size_bytes"] is not None) == available,
                 "Feedback availability differs from file identity")
        _require((entry["reason"] is None) == available, "Feedback availability differs from reason")
