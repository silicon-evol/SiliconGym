"""Gym batch/round orchestration.

This layer owns model rounds, request completion and batch barriers. Dataset
admission, Agent sandboxing and sealed-candidate evaluation have separate owners.
"""

from __future__ import annotations

import copy
from contextlib import contextmanager
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import replace
from pathlib import Path
from typing import Any, Mapping, Sequence

import yaml

from veriloggym._runtime import validate_protocol_schema as PROTOCOL
from veriloggym._runtime.project_paths import REPO_ROOT
from . import dataset_registry
from veriloggym._runtime import eda_scheduler
from veriloggym._runtime import project_paths
from veriloggym._runtime import protocol_runtime as runtime
from veriloggym._runtime import resource_limits as budgets
from veriloggym._runtime import storage_accounting as storage
from veriloggym._runtime import evaluation_plan
from .types import CommandModelAdapter, DatasetBatch, GymError, GymRun, ModelContext, StorageBudgetError, WorkspaceBudgetError
from .completion_state import WorkspaceControl, workspace_policy
from .agent import BubblewrapAgentExecutor
from .trajectory import load_trajectory
from .request_store import RequestJournal, load_request
from .evaluation import Evaluator
from . import eda_config, feedback_history, feedback_packages
from .contracts import normalize_eda_scope


class Gym:
    """Execute Dataset batches as isolated, auditable Record trajectories."""

    def get_trajectory(self, handle: Mapping[str, Any], *, include_diff: bool = False) -> dict[str, Any]:
        return load_trajectory(handle, workspaces_root=self.workspaces_root, include_diff=include_diff)

    def get_request(self, request_id: str) -> dict[str, Any]:
        return load_request(request_id, workspaces_root=self.workspaces_root)

    def __init__(
        self,
        *,
        workspaces_root: str | Path = REPO_ROOT / "workspaces",
        deployment_path: str | Path = eda_scheduler.DEFAULT_DEPLOYMENT,
        registry: dataset_registry.DatasetRegistry | None = None,
        agent_executor: BubblewrapAgentExecutor | None = None,
        operation_worker: eda_scheduler.OperationWorker | None = None,
        scope_aggregator: eda_scheduler.ScopeAggregator | None = None,
        eda_timeout_seconds: int | None = None,
        resource_limits: dict | None = None,
        storage_limits: dict | None = None,
    ) -> None:
        self.evaluator = Evaluator(deployment_path=deployment_path, operation_worker=operation_worker,
                                   scope_aggregator=scope_aggregator, eda_timeout_seconds=eda_timeout_seconds)
        self.workspaces_root = Path(workspaces_root).resolve()
        self.registry = registry or dataset_registry.DatasetRegistry(REPO_ROOT)
        self.resource_limits = budgets.resolve(resource_limits,
            defaults=getattr(agent_executor, 'resource_limits', budgets.CANDIDATE_LIMITS))
        self.agent_executor = agent_executor
        if hasattr(self.agent_executor, 'resource_limits') and self.agent_executor.resource_limits != self.resource_limits:
            raise GymError('Agent executor and Runtime resource limits differ')
        self.storage_limits = budgets.resolve(storage_limits)
        if set(self.storage_limits) - {'workspace_bytes', 'entries', 'min_free_bytes'}:
            raise GymError('storage_limits only supports workspace_bytes, entries and min_free_bytes')
        self._storage_lock = threading.Lock()
        self._storage_started = False

    def __getstate__(self):
        state = self.__dict__.copy()
        state.pop('_storage_lock')
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        # Spawned callers use the same independent root monitor.
        self._storage_lock = threading.Lock()
        self._storage_started = False

    def _prepare_storage(self):
        """Start monitoring before the first managed write, never on a query."""
        if self.storage_limits:
            if not self._storage_started:
                storage.start(self.workspaces_root, self.storage_limits)
                self._storage_started = True

    def _check_storage_budget(self) -> None:
        """Read stop/health and free space, never wait for usage aggregation."""
        if not self.storage_limits:
            return
        with self._storage_lock:
            self._prepare_storage()
            try:
                storage.check(self.workspaces_root)
            except budgets.ResourceLimitError as exc:
                raise StorageBudgetError(exc.resource_failure) from exc

    @contextmanager
    def _storage_writer(self, path, *, guard=None, admit=False):
        try:
            if admit:
                storage.check(self.workspaces_root)
            with storage.path_mutation(self.workspaces_root, path, guard=guard):
                yield
        except budgets.ResourceLimitError as exc:
            raise StorageBudgetError(exc.resource_failure) from exc

    def query_eda(self, handle: Mapping[str, str]) -> dict[str, Any]:
        """Inspect local EDA owner liveness and the authoritative frozen run."""
        from veriloggym._runtime import durable_runtime
        directory = durable_runtime.control_dir(**dict(handle), workspaces_root=self.workspaces_root)
        return durable_runtime.status(directory)

    def recover_eda(self, handle: Mapping[str, str]) -> dict[str, Any]:
        """Reconnect/recover the same EDA Run; never generate or train a model."""
        from veriloggym._runtime import durable_runtime
        directory = durable_runtime.control_dir(**dict(handle), workspaces_root=self.workspaces_root)
        with self._storage_writer(directory.parents[2],
                guard=directory.relative_to(self.workspaces_root).as_posix()):
            return durable_runtime.recover_scope(**dict(handle), workspaces_root=self.workspaces_root)

    def cancel_eda(self, handle: Mapping[str, str]) -> None:
        from veriloggym._runtime import durable_runtime
        directory = durable_runtime.control_dir(**dict(handle), workspaces_root=self.workspaces_root)
        with self._storage_writer(directory.parents[2],
                guard=directory.relative_to(self.workspaces_root).as_posix()):
            durable_runtime.cancel_scope(**dict(handle), workspaces_root=self.workspaces_root)

    def _create_workspace(self, entry: dataset_registry.RegistryInstance) -> runtime.WorkspaceContext:
        self._check_storage_budget()
        parts = entry.directory.split("/")
        try:
            return runtime._initialize_workspace(
                parts[1], parts[3], parts[5], parts[7], self.workspaces_root,
                requested_work_id=None, retention_overrides=(),
            )
        except (runtime.RuntimeProtocolError, OSError) as exc:
            raise GymError(f"cannot create Workspace: {exc}") from exc

    def _create_record(self, work_id: str, parent_record_id: str | None) -> str:
        self._check_storage_budget()
        try:
            return runtime.initialize_record(
                work_id, self.workspaces_root, parent_record_id=parent_record_id,
                requested_trajectory_id=None, new_trajectory=False,
                generation_group_id=None, generation_index=None,
                requested_record_id=None, inherit_candidate=True,
            )
        except (runtime.RuntimeProtocolError, OSError) as exc:
            raise GymError(f"cannot create Record: {exc}") from exc


    def _validate_batch(self, batch: DatasetBatch) -> None:
        try:
            PROTOCOL.validate_document("dataset-batch", batch.document)
        except PROTOCOL.ProtocolValidationError as exc:
            raise GymError(f"invalid Dataset batch: {exc}") from exc
        scope = tuple(batch.document["eda_scope"])
        for item in batch.document["items"]:
            try:
                self.registry.require_instance(item["instance_id"], scope, batch.document["dataset_usage"],
                    definition_sha256=item["definition_sha256"])
            except dataset_registry.DatasetError as exc:
                raise GymError(f"batch admission failed: {exc}") from exc

    @staticmethod
    def _write_previous_feedback(
        record: runtime.RecordContext,
        previous: Mapping[str, Any] | None,
    ) -> None:
        if previous is None:
            return
        document = {"score": previous["score"], "text": previous["text"],
                    **runtime.score_policy.fields(previous)}
        runtime.atomic_write_bytes(
            record.record_dir / "feedback" / "previous.yaml",
            yaml.safe_dump(
                document,
                sort_keys=False,
                allow_unicode=True,
                width=100000,
            ).encode("utf-8"),
        )


    def _run_item_guarded(self, batch: DatasetBatch, item: Mapping[str, Any],
                          model: CommandModelAdapter, **options: Any) -> dict[str, Any]:
        request: RequestJournal = options["_request"]
        request.start_item(item["item_index"])
        progress: dict[str, Any] = {
            "work_id": None, "record_id": None, "round_index": None,
            "phase": "workspace-create", "rounds": [],
        }
        try:
            result = self._run_item(batch, item, model, _progress=progress, **options)
        except Exception as exc:
            from veriloggym._runtime.request_faults import safe_error
            # Once dispatch may have happened, a facade exception cannot stop
            # or terminate its detached owner. Leave the item inspectable and
            # raise with its request handle; do not return a fabricated zero.
            uncertain = (progress.get('evaluation_status') == 'unknown'
                         or progress['phase'] in ('eda', 'feedback-read', 'feedback-publication'))
            rejected = isinstance(exc, WorkspaceBudgetError) and not uncertain
            receipt = request.observe_fault(exc, phase=progress['phase'], item_index=item['item_index'],
                work_id=progress['work_id'], record_id=progress['record_id'], round_index=progress['round_index'],
                call_id=progress.get('call_id'),
                evaluation_status='unknown' if uncertain else 'not-started')
            if uncertain or not receipt['persisted']:
                raise GymError(safe_error(exc, progress['phase']), request_id=request.request_id,
                               request_fault=receipt) from exc
            error = {
                "failure_kind": "infrastructure_error", "phase": progress["phase"],
                "exception_type": type(exc).__name__,
                "text": safe_error(exc, progress['phase']), "request_fault": receipt,
                "record_id": progress["record_id"], "round_index": progress["round_index"],
            }
            if options.get("include_candidate_diff", False):
                diff_text = "Unavailable: this item did not create a Record."
                if progress["record_id"] is not None:
                    try:
                        record = runtime.resolve_record(progress["work_id"], progress["record_id"], self.workspaces_root)
                        _diff, diff_text = runtime.candidate_diff_feedback(record, True)
                    except Exception:
                        diff_text = "Unavailable: the failed Record could not be read safely."
                error["text"] += "\n\n[candidate-diff]\n" + diff_text
            result = {
                "item_index": item["item_index"], "instance_id": item["instance_id"],
                "definition_sha256": item["definition_sha256"], "work_id": progress["work_id"],
                **({} if rejected else {"score": 0}), "text": error["text"], "error": error,
                "rounds": progress["rounds"],
            }
            if progress["work_id"] is not None:
                try:
                    # Failure persistence must not depend on a fresh Registry:
                    # a stale definition may itself be the original exception.
                    runtime.require_safe_id("work ID", progress["work_id"])
                    work_dir = self.workspaces_root / progress["work_id"]
                    if work_dir.is_symlink() or (work_dir / ".state").is_symlink():
                        raise GymError("refusing a symbolic failure metadata directory")
                    workspace = runtime.load_document(work_dir / "workspace.yaml", "workspace")
                    if workspace["work_id"] != progress["work_id"]:
                        raise GymError("failure Workspace identity mismatch")
                    runtime.atomic_write_bytes(work_dir / ".state/item-failure.yaml", runtime.dump_yaml({
                        "schema_version": 1, "batch_id": batch.batch_id,
                        "request_id": request.request_id,
                        "item_index": item["item_index"], "work_id": progress["work_id"],
                        "error": error, "created_at": runtime.utc_now(),
                    }))
                    rollout_path = work_dir / ".state/rollout.yaml"
                    if rollout_path.is_file() and not rollout_path.is_symlink():
                        rollout = PROTOCOL._load_document(rollout_path)
                        rollout.update(status="failed", stop_reason="workspace-budget" if rejected else "infrastructure-error",
                                       finished_at=runtime.utc_now_not_before(rollout["created_at"]))
                        runtime.atomic_write_bytes(rollout_path, runtime.dump_yaml(rollout))
                except Exception as persist_error:
                    error["text"] += '\n' + safe_error(persist_error, 'item-failure-persistence')
                    result["text"] = error["text"]
            if rejected:
                # Journal timing/trajectory/error, not a score or BatchFeedback.
                # Completed siblings and earlier Record feedback remain readable.
                request.finish_item(item['item_index'], result)
                exc.request_id = request.request_id
                raise
        request.finish_item(item["item_index"], result)
        return result

    def _run_item(
        self,
        batch: DatasetBatch,
        item: Mapping[str, Any],
        model: CommandModelAdapter,
        *,
        max_rounds: int,
        stop_score: float | None,
        operation_jobs: int,
        model_timeout_seconds: int | None,
        retention_overrides: Sequence[str],
        configurations: evaluation_plan.ConfigurationSelection,
        include_candidate_diff: bool,
        include_history: bool = False,
        workspace_limits: Mapping[str, int] | None = None,
        dependency_override: dict[str, Any] | None = None,
        feedback_composition: dict[str, Any] | None = None,
        _progress: dict[str, Any],
        _request: RequestJournal,
    ) -> dict[str, Any]:
        entry = self.registry.instances[item["instance_id"]]
        work = self._create_workspace(entry)
        work_id = work.work_id
        _progress["work_id"] = work_id
        _request.attach(item["item_index"], work_id)
        _progress["phase"] = "rollout-prepare"
        control = WorkspaceControl(work, _request.request_id, workspace_limits, create=True)
        rollout = {
            "schema_version": 1, "work_id": work_id, "batch_id": batch.batch_id,
            "request_id": _request.request_id,
            "batch_index": batch.document["batch_index"], "item_index": item["item_index"],
            "max_rounds": max_rounds, "stop_score": stop_score,
            "feedback_options": {"include_candidate_diff": include_candidate_diff},
            "status": "running", "stop_reason": None,
            "terminal_record_id": None, "created_at": runtime.utc_now(), "finished_at": None,
        }
        if include_history:
            rollout["feedback_options"]["include_history"] = True
        rollout_path = work.work_dir / ".state/rollout.yaml"
        def save_rollout():
            data = runtime.dump_yaml(rollout)
            with self._storage_writer(rollout_path):
                runtime.atomic_write_bytes(rollout_path, data)
        save_rollout()
        rounds: list[dict[str, Any]] = _progress["rounds"]
        parent_record_id: str | None = None
        previous_feedback: Mapping[str, Any] | None = None
        history_entries: list[dict[str, Any]] = []
        for round_index in range(max_rounds):
            _progress.update(phase="workspace-admission", record_id=None, round_index=round_index,
                             evaluation_status="not-started", call_id=None)
            with control.admit('records'):
                _progress['phase'] = 'record-create'
                record_id = self._create_record(work_id, parent_record_id)
            _progress.update(phase="model-prepare", record_id=record_id)
            _request.attach(item["item_index"], work_id, record_id)
            rollout["terminal_record_id"] = record_id
            save_rollout()
            record = runtime.resolve_record(
                work_id, record_id, self.workspaces_root
            )
            with self._storage_writer(record.record_dir, admit=True,
                    guard=(record.record_dir / '.state/model-job').relative_to(self.workspaces_root).as_posix()):
                self._write_previous_feedback(record, previous_feedback)
                context = ModelContext(
                    batch_id=batch.batch_id,
                    batch_index=batch.document["batch_index"],
                    item_index=item["item_index"],
                    round_index=round_index,
                    instance_id=item["instance_id"],
                    definition_sha256=item["definition_sha256"],
                    work_id=work_id,
                    record_id=record_id,
                    parent_record_id=parent_record_id,
                    request_id=_request.request_id,
                )
                if include_history:
                    history_sha256 = feedback_history.prepare_history(record, context, history_entries)
                    context = replace(context, feedback_history_sha256=history_sha256)
                executor = self.agent_executor or BubblewrapAgentExecutor(resource_limits=self.resource_limits)
                sandbox_command = executor.command(record, context, model)
                _progress["phase"] = "model-edit-and-seal"
                runtime.managed_edit_and_seal(
                    work_id,
                    record_id,
                    self.workspaces_root,
                    sandbox_command,
                    timeout_seconds=model_timeout_seconds,
                    resource_limits=self.resource_limits,
                    edit_lease=control.edit(record_id),
                    model_context={
                        "request_id": _request.request_id,
                        "batch_id": batch.batch_id, "batch_index": batch.document["batch_index"],
                        "item_index": item["item_index"], "round_index": round_index,
                        "adapter_id": model.adapter_id,
                        **({"feedback_history": {"path": feedback_history.INDEX_PATH,
                                                  "sha256": context.feedback_history_sha256}}
                           if include_history else {}),
                    },
                )
            round_summary, publication = self.evaluator.evaluate(
                record, context, registry=self.registry, journal=_request, scope=batch.eda_scope,
                configurations=configurations, retention_overrides=retention_overrides, jobs=operation_jobs,
                include_candidate_diff=include_candidate_diff, dependency_override=dependency_override,
                publish=include_history, feedback_composition=feedback_composition, progress=_progress,
            )
            rounds.append(round_summary)
            if publication is not None:
                history_entries.append(publication)
            previous_feedback = round_summary
            parent_record_id = record_id
            if stop_score is not None and round_summary["score"] >= stop_score:
                rollout["stop_reason"] = "stop-score"
                break
        rollout.update(
            status="completed", stop_reason=rollout["stop_reason"] or "max-rounds",
            terminal_record_id=parent_record_id,
            finished_at=runtime.utc_now_not_before(rollout["created_at"]),
        )
        save_rollout()
        return {
            "item_index": item["item_index"],
            "instance_id": item["instance_id"],
            "definition_sha256": item["definition_sha256"],
            "work_id": work_id,
            "score": rounds[-1]["score"],
            **runtime.score_policy.fields(work.metadata),
            "text": rounds[-1]["text"],
            "rounds": rounds,
            "error": None,
        }

    def _prepare_configurations(
        self, batch: DatasetBatch, registered: Mapping | None = None,
        custom: Mapping | None = None, dependencies: Mapping | None = None,
    ) -> dict[str, evaluation_plan.ConfigurationSelection]:
        """Freeze choices and prove each selected graph before model invocation."""
        selections = eda_config.select(batch.document, registered, custom, repo_root=REPO_ROOT)
        for instance_id, selected in selections.items():
            try:
                entry = self.registry.instances[instance_id]
                instance = runtime.load_document(project_paths.resolve_logical_path(
                    f"{entry.directory}/instance.yaml", repo_root=REPO_ROOT), "instance")
                evaluation_plan.compile_plan(
                    instance, "gym-preflight", batch.eda_scope, repo_root=REPO_ROOT,
                    configurations=selected, dependency_override=(dependencies or {}).get(instance_id),
                )
            except (runtime.RuntimeProtocolError, PROTOCOL.ProtocolValidationError) as exc:
                raise GymError(f"invalid EDA configuration/dependencies for {instance_id}: {exc}") from exc
        return selections

    def run(
        self,
        *,
        model: CommandModelAdapter,
        batch: DatasetBatch,
        eda_scope: Sequence[str] | None = None,
        max_rounds: int = 1,
        stop_score: float | None = 1.0,
        jobs: int | None = None,
        operation_jobs: int | None = None,
        model_timeout_seconds: int | None = None,
        workspace_limits: Mapping[str, int] | None = None,
        retention_overrides: Sequence[str] = (),
        feedback_options: Mapping[str, bool] | None = None,
        registered_configurations: Mapping[str, Mapping[str, str]] | None = None,
        custom_configurations: Mapping[
            str, Mapping[str, str | Path]
        ] | None = None,
        dependency_overrides: Mapping[str, Mapping[str, Any] | str | Path] | None = None,
        feedback_compositions: Mapping[str, dict[str, Any] | str | Path] | None = None,
    ) -> GymRun:
        """Run each sampled item to completion and return Feedback in item order.

        ``jobs`` is the maximum number of concurrently advancing batch items;
        the effective limit is ``min(jobs, len(batch.items))``. Omitting it uses
        the actual item count, including a smaller final sample page.
        ``operation_jobs`` separately limits dependency-ready Operations in
        each Record; omitting it uses the number of Operations in the scope.
        Neither option limits EDA-internal compiler threads, GPUs, or licenses.
        An item may enter its next round while other items remain in an earlier
        round; the synchronous barrier is at the end of the whole batch.
        ``workspace_limits`` freezes the shared per-item admission policy.
        Exhaustion raises with the request handle, never a fabricated reward;
        completed Record feedback and other items remain queryable.
        """
        if not isinstance(model, CommandModelAdapter):
            raise GymError("Gym.run requires a CommandModelAdapter")
        selected_workspace_limits = workspace_policy(workspace_limits)
        self._validate_batch(batch)
        if feedback_compositions is not None and not isinstance(feedback_compositions, Mapping):
            raise GymError("feedback_compositions must be an Instance mapping")
        selected_compositions = {}
        for instance_id, value in (feedback_compositions or {}).items():
            if instance_id not in {item["instance_id"] for item in batch.items}:
                raise GymError("Feedback composition names an Instance outside this batch")
            try:
                selected_compositions[instance_id] = feedback_packages.read_composition(value)
            except (ValueError, OSError, runtime.RuntimeProtocolError) as exc:
                raise GymError(f"invalid Feedback composition: {exc}") from exc
        if feedback_options is not None and not isinstance(feedback_options, Mapping):
            raise GymError("feedback_options must be a mapping")
        selected_feedback_options = {"include_candidate_diff": False}
        if feedback_options is not None:
            if set(feedback_options) - {"include_candidate_diff", "include_history"}:
                raise GymError("unknown feedback_options key")
            if any(type(value) is not bool for value in feedback_options.values()):
                raise GymError("feedback_options values must be Boolean")
            selected_feedback_options.update(feedback_options)
        if eda_scope is not None:
            try:
                selected_scope = normalize_eda_scope(eda_scope)
            except PROTOCOL.ProtocolValidationError as exc:
                raise GymError(str(exc)) from exc
            if selected_scope != batch.eda_scope:
                raise GymError("Gym EDA Scope override must exactly match the resolved Dataset")
        if not isinstance(max_rounds, int) or isinstance(max_rounds, bool) or max_rounds < 1:
            raise GymError("max_rounds must be a positive integer")
        if stop_score is not None:
            for item in batch.items:
                entry = self.registry.instances[item['instance_id']]
                definition = runtime.load_document(project_paths.resolve_logical_path(
                    entry.directory + '/instance.yaml', repo_root=REPO_ROOT), 'instance')
                try:
                    runtime.score_policy.validate(stop_score, definition)
                except ValueError as exc:
                    raise GymError('stop_score must be null or within every sampled Instance score range: ' + str(exc)) from exc
        item_count = len(batch.document["items"])
        selected_jobs = item_count if jobs is None else jobs
        selected_operation_jobs = (
            len(batch.eda_scope) if operation_jobs is None else operation_jobs
        )
        if (
            not isinstance(selected_jobs, int)
            or isinstance(selected_jobs, bool)
            or selected_jobs < 1
            or not isinstance(selected_operation_jobs, int)
            or isinstance(selected_operation_jobs, bool)
            or selected_operation_jobs < 1
        ):
            raise GymError("jobs and operation_jobs must be positive integers")
        if model_timeout_seconds is not None and (
            not isinstance(model_timeout_seconds, int)
            or isinstance(model_timeout_seconds, bool)
            or model_timeout_seconds < 1
        ):
            raise GymError("model_timeout_seconds must be null or a positive integer")

        self.workspaces_root.mkdir(parents=True, exist_ok=True)
        request: RequestJournal | None = None
        try:
            if dependency_overrides is not None and not isinstance(dependency_overrides, Mapping):
                raise GymError("dependency_overrides must be an Instance mapping")
            selected_dependencies = {}
            for instance_id, value in (dependency_overrides or {}).items():
                if instance_id not in {item["instance_id"] for item in batch.items}:
                    raise GymError("dependency override names an Instance outside this batch")
                try:
                    document = runtime.dependency_overrides.read(value)
                    if set(document["eda_scope"]) != set(batch.eda_scope):
                        raise GymError("dependency override EDA Scope differs from Dataset")
                    selected_dependencies[instance_id] = document
                except (runtime.dependency_overrides.DependencyError, runtime.RuntimeProtocolError) as exc:
                    raise GymError(f"invalid dependency override for {instance_id}: {exc}") from exc
            # Resolve the *selected*, already-frozen Configurations before any
            # model invocation. Checking only the default graph misses inherited
            # dependencies and changed Artifact contracts in custom selections.
            configurations = self._prepare_configurations(
                batch, registered_configurations, custom_configurations, selected_dependencies)
            request = RequestJournal(self.workspaces_root, batch.document, model.adapter_id, {
                "max_rounds": max_rounds, "stop_score": stop_score,
                "jobs": min(selected_jobs, item_count), "operation_jobs": selected_operation_jobs,
                "model_timeout_seconds": model_timeout_seconds, "feedback_options": selected_feedback_options,
                "resource_limits": self.resource_limits,
                "storage_limits": self.storage_limits,
                "workspace_limits": selected_workspace_limits,
            })
            try:
                self._check_storage_budget()
            except Exception as exc:
                request.observe_fault(exc, phase='storage-admission', evaluation_status='not-started')
                raise
            item_results: dict[int, dict[str, Any]] = {}
            with ThreadPoolExecutor(max_workers=min(selected_jobs, item_count)) as pool:
                futures = {
                    pool.submit(
                        self._run_item_guarded,
                        batch,
                        item,
                        model,
                        _request=request,
                        max_rounds=max_rounds,
                        stop_score=stop_score,
                        operation_jobs=selected_operation_jobs,
                        model_timeout_seconds=model_timeout_seconds,
                        workspace_limits=selected_workspace_limits,
                        retention_overrides=retention_overrides,
                        include_candidate_diff=selected_feedback_options["include_candidate_diff"],
                        include_history=selected_feedback_options.get("include_history", False) or item["instance_id"] in selected_compositions,
                        dependency_override=selected_dependencies.get(item["instance_id"]),
                        feedback_composition=selected_compositions.get(item["instance_id"]),
                        configurations=configurations[item["instance_id"]],
                    ): item["item_index"]
                    for item in batch.document["items"]
                }
                for future in as_completed(futures):
                    item_index = futures[future]
                    item_results[item_index] = future.result()
            feedback = {
                "schema_version": 1,
                "batch_id": batch.batch_id,
                "dataset": copy.deepcopy(batch.document["dataset"]),
                "dataset_usage": batch.document["dataset_usage"],
                "split": batch.document["split"],
                "batch_index": batch.document["batch_index"],
                "eda_scope": list(batch.eda_scope),
                "status": "completed",
                "items": [item_results[index] for index in range(item_count)],
                "feedback_options": selected_feedback_options,
                "created_at": runtime.utc_now(),
            }
            request.finish(feedback)
            if selected_compositions:
                try:
                    cleanup = feedback_packages.collect_feedback_files(request.request_id, workspaces_root=self.workspaces_root)
                    with self._storage_writer(request.directory / 'feedback-cleanup.json'):
                        runtime.atomic_write_bytes(request.directory / "feedback-cleanup.json", feedback_packages.encode(cleanup))
                except Exception:
                    # Publication is already durable. A cleanup/reporting I/O
                    # failure must not erase a completed request's Feedback.
                    logging.getLogger(__name__).warning(
                        "Feedback cleanup deferred for completed request %s; retry collect_feedback_files",
                        request.request_id, exc_info=True,
                    )
            return GymRun(batch=batch, feedback=feedback)
        except BaseException as exc:
            if request is not None:
                try:
                    request.fail(exc)
                except Exception as persist_error:
                    exc.add_note(f"could not persist failed request {request.request_id}: {persist_error}")
                if isinstance(exc, Exception):
                    if isinstance(exc, WorkspaceBudgetError):
                        exc.request_id = request.request_id
                        raise
                    from veriloggym._runtime.request_faults import safe_error
                    raise GymError(safe_error(exc, 'request'), request_id=request.request_id,
                                   request_fault=getattr(exc, 'gym_fault', None)) from exc
            raise
