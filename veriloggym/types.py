"""Public data carriers and model-command contract; no execution ownership."""
from __future__ import annotations

import copy
from dataclasses import dataclass
from typing import Any, Sequence

from .contracts import validate_identifier_value, ProtocolValidationError

class GymError(ValueError):
    """A stable public Dataset/Gym orchestration failure."""

    def __init__(self, message: str, *, request_id: str | None = None,
                 request_fault: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.request_id = request_id
        self.gym_fault = request_fault


class StorageBudgetError(GymError):
    """Host storage admission failed; not a terminal candidate/EDA result."""

    def __init__(self, failure: dict[str, Any]) -> None:
        self.storage_failure = failure
        super().__init__('Workspace storage budget exceeded')


class WorkspaceBudgetError(GymError):
    """New interaction work was refused, not a candidate/EDA zero."""

    def __init__(self, budget: str) -> None:
        self.workspace_budget = budget
        super().__init__('Workspace deadline exhausted' if budget == 'seconds'
                         else 'Workspace ' + budget + ' budget exhausted')


def _validate_identifier(value: str, label: str) -> None:
    try:
        validate_identifier_value(value, label)
    except ProtocolValidationError as exc:
        raise GymError(str(exc)) from exc



@dataclass(frozen=True)
class DatasetBatch:
    """One validated sample for the trusted Runtime, not a model prompt.

    The document may carry private frozen EDA selections. Public Agent exports
    deliberately exclude them; item identity and sampling remain independent.
    """

    document: dict[str, Any]

    @property
    def batch_id(self) -> str:
        return self.document["batch_id"]

    @property
    def eda_scope(self) -> tuple[str, ...]:
        return tuple(self.document["eda_scope"])

    @property
    def dataset_usage(self) -> str:
        return self.document["dataset_usage"]

    @property
    def items(self) -> tuple[dict[str, Any], ...]:
        return tuple(copy.deepcopy(self.document["items"]))



@dataclass(frozen=True)
class GymRun:
    """A synchronous terminal run; feedback is ordered by batch item_index."""

    batch: DatasetBatch
    feedback: dict[str, Any]

    @property
    def request_id(self) -> str | None:
        """Identity of this call; historical Feedback may not have recorded it."""
        return self.feedback.get("request_id")

    @property
    def trajectories(self) -> tuple[dict[str, Any] | None, ...]:
        """JSON-serializable handles, in batch item order; None if uncreated."""
        from .trajectory import make_handle
        return tuple(copy.deepcopy(item["trajectory"] if "trajectory" in item else make_handle(item))
                     for item in self.feedback["items"])



@dataclass(frozen=True)
class ModelContext:
    batch_id: str
    batch_index: int
    item_index: int
    round_index: int
    instance_id: str
    definition_sha256: str
    work_id: str
    record_id: str
    parent_record_id: str | None
    request_id: str | None = None
    feedback_history_sha256: str | None = None



@dataclass(frozen=True)
class CommandModelAdapter:
    """A trusted adapter that selects one command run inside the Agent sandbox.

    The adapter itself is host-side integration code.  The command it returns
    is the untrusted model process and receives only the mounted Agent view and
    sanitized `VG_*` identity variables.
    """

    adapter_id: str
    command: tuple[str, ...]

    def __init__(self, adapter_id: str, command: Sequence[str]):
        _validate_identifier(adapter_id, "model adapter ID")
        normalized = tuple(str(argument) for argument in command)
        if not normalized or any(not argument or "\x00" in argument for argument in normalized):
            raise GymError("model adapter command contains an empty or invalid argument")
        object.__setattr__(self, "adapter_id", adapter_id)
        object.__setattr__(self, "command", normalized)

    def command_for(self, _context: ModelContext) -> tuple[str, ...]:
        return self.command
