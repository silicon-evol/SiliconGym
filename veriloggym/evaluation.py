"""One sealed-candidate evaluation path for Gym and external completions.

The callers own model generation and request/group completion. This module
owns dispatch/reconnection, verified round results and public publication.
It never receives a Gym facade or an external-completion session.
"""
from __future__ import annotations

from contextlib import ExitStack, nullcontext
from copy import deepcopy
from pathlib import Path
import threading
from typing import Any, Sequence

from veriloggym._runtime.project_paths import REPO_ROOT, resolve_logical_path
from veriloggym._runtime.record_store import read_record, read_reference
from veriloggym._runtime.record_store import checked_path
from veriloggym._runtime import instance_definition
SCRIPTS_DIR = Path(__file__).resolve().parents[1] / 'scripts'
from veriloggym._runtime import eda_scheduler
from veriloggym._runtime import protocol_runtime as runtime
from veriloggym._runtime import evaluation_outcomes
from .types import GymError
from .request_store import timing
from . import feedback_history, request_outcomes
from veriloggym._runtime import durable_runtime, evaluation_plan, scope_finalization
from veriloggym._runtime import durable_process, request_faults
from veriloggym._runtime import storage_accounting as storage
from .contracts import normalize_eda_scope

DEFAULT_CALL = request_outcomes.DEFAULT_CALL


class EvaluationCall:
    """One owned call, transferable between preparation and completion workers.

    Only the file-backed call lease crosses threads. A caller-supplied capacity
    context is entered and exited in result(), on the same thread; it may be a
    thread-owned lock, not necessarily a transferable semaphore.
    """
    def __init__(self, evaluator, record, context, options, progress):
        self.evaluator, self.record, self.context = evaluator, record, context
        self.options, self.progress = options, progress
        self.resources, self.guard = ExitStack(), threading.RLock()
        self.outcome, self.connected = None, False
        self.closed, self.completed = False, False
        self.value, self.error = None, None

    def _connect(self):
        options, evaluator = self.options, self.evaluator
        # Preparation may have waited for execution capacity. Freeze the same
        # caller/deployment options again before any resume or new dispatch.
        evaluator._bind_call(self.record, self.context, options['call_id'], {
            key: options[key] for key in ('scope', 'configurations', 'retention_overrides', 'jobs',
                'include_candidate_diff', 'dependency_override', 'publish', 'feedback_composition')})
        outcome = evaluator._resume(self.record, self.context.request_id, options['scope'],
            options['include_candidate_diff'], self.progress, options['call_id'])
        if outcome is None:
            storage.check(self.record.workspace.workspaces_root)
            outcome = evaluator.execute(self.record, registry=options['registry'], journal=options['journal'],
                **{key: options[key] for key in ('scope', 'configurations', 'retention_overrides', 'jobs',
                    'include_candidate_diff', 'dependency_override', 'call_id')},
                defer_cleanup=options['feedback_composition'] is not None,
                public_feedback=dict(context=vars(self.context), composition=options['feedback_composition'])
                    if options['publish'] else None)
        self.outcome, self.connected = outcome, True

    def ready(self):
        """Scheduling hint only: never validates, publishes or recovers a result."""
        return (not self.connected or not isinstance(self.outcome, _PendingScope)
                or (self.outcome.directory / 'owner-result.json').exists())

    def start(self):
        """Dispatch only after the scheduler has reserved bounded execution capacity."""
        with self.guard:
            if self.closed:
                raise GymError('evaluation call is closed')
            try:
                if not self.connected and self.options['operation_limiter'] is None:
                    self._connect()
            except BaseException:
                self.close()
                raise
        return self

    def execution_released(self):
        """Conservative scheduling hint; never a public result or lease verdict."""
        if not self.connected:
            return False
        if not isinstance(self.outcome, _PendingScope):
            return True
        return (self.outcome.operations is not None and durable_runtime.execution_released(
            self.record, self.outcome.handle['eda_run_id'], self.outcome.operations))

    def needs_recovery(self):
        return (self.connected and isinstance(self.outcome, _PendingScope) and not self.ready()
                and not durable_runtime._owner_alive(self.outcome.directory))

    def recover(self):
        """Explicit scheduler progress, not a side effect of a status query."""
        with self.guard:
            if not self.closed and self.needs_recovery():
                durable_runtime.ensure_owner(self.outcome.directory)

    def result(self):
        with self.guard:
            if self.completed:
                if self.error is not None:
                    raise self.error
                return deepcopy(self.value)
            if self.closed:
                raise GymError('evaluation call was closed before completion; reconnect the same call')
            try:
                limiter = self.options['operation_limiter']
                with limiter if limiter is not None else nullcontext():
                    if not self.connected:
                        self._connect()
                    outcome = self.evaluator._wait_execution(self.outcome)
                self.progress['phase'] = 'feedback-read'
                with durable_process.host_phase(self.options['postprocess_admission'],
                        self.record.record_dir / request_outcomes.call_path(self.options['call_id'], ''), 'feedback-delivery'):
                    summary = self.evaluator.summarize(self.record, outcome, registry=self.options['registry'])
                    self.progress['phase'] = 'feedback-publication' if self.options['publish'] else 'cleanup'
                    scope_finalization.finish(self.record, outcome, publication=dict(
                        context=vars(self.context), composition=self.options['feedback_composition'])
                        if self.options['publish'] else None)
                    publication = outcome.get('public_feedback') if self.options['publish'] else None
                    self.evaluator._bundle_summary(self.record, summary, publication)
                self.value = summary, publication
                return deepcopy(self.value)
            except BaseException as exc:
                self.error = exc
                raise
            finally:
                self.completed = True
                self.close()

    def close(self):
        """Release this caller, never cancel or redispatch its durable owner."""
        with self.guard:
            if not self.closed:
                self.closed = True
                self.resources.close()


class _PendingScope:
    def __init__(self, handle, directory, root, attempt=None, reconnect=False, record=None):
        self.handle, self.directory, self.root, self.attempt = handle, directory, root, attempt
        self.reconnect = reconnect
        self.operations = (None if record is None else tuple(
            runtime._load_resolved_plan(record, handle['eda_run_id'])[1]['expected_operations']))


class Evaluator:
    def __init__(self, *, deployment_path=eda_scheduler.DEFAULT_DEPLOYMENT,
                 operation_worker=None, scope_aggregator=None, eda_timeout_seconds=None):
        if eda_timeout_seconds is not None and (
                type(eda_timeout_seconds) is not int or eda_timeout_seconds < 1):
            raise GymError("eda_timeout_seconds must be null or a positive integer")
        self.deployment_path = Path(deployment_path).resolve()
        self.operation_worker = operation_worker
        self.scope_aggregator = scope_aggregator
        self.eda_timeout_seconds = eda_timeout_seconds

    def default_aggregator(self, instance_dir: Path):
        instance = runtime.load_document(instance_dir / "instance.yaml", "instance")
        reference = instance["default_evaluation_plan"]
        if reference is None:
            raise GymError("Instance has no default EvaluationPlan")
        path = resolve_logical_path(reference["path"], repo_root=REPO_ROOT)
        plan = instance_definition.load_plan(path, root=REPO_ROOT, expected_sha256=reference["sha256"])
        aggregator = evaluation_plan.verify_reference(plan["scope_aggregator"], "Scope aggregator", repo_root=REPO_ROOT)
        return eda_scheduler.ExternalScopeAggregator(aggregator, self.eda_timeout_seconds)

    def evaluate(self, record, context, *, registry, journal, scope: Sequence[str],
                 configurations=None, retention_overrides=(), jobs=1,
                 include_candidate_diff=False, publish=False, feedback_composition=None,
                 dependency_override=None, operation_limiter=None, progress=None, call_id=DEFAULT_CALL):
        """Run/reconnect one identity-bound call, never infer the latest Run.

        A new call ID creates a new Run on the same sealed candidate. The same
        ID must retain its inputs and resumes its original outcome, even after
        another call completes. Direct calls use the fixed ID ``default``.
        """
        call = self.begin(record, context, registry=registry, journal=journal, scope=scope,
            configurations=configurations, retention_overrides=retention_overrides, jobs=jobs,
            include_candidate_diff=include_candidate_diff, publish=publish,
            feedback_composition=feedback_composition, dependency_override=dependency_override,
            operation_limiter=operation_limiter, progress=progress, call_id=call_id)
        try:
            return call.result()
        finally:
            call.close()

    def begin(self, record, context, *, registry, journal, scope: Sequence[str],
              configurations=None, retention_overrides=(), jobs=1,
              include_candidate_diff=False, publish=False, feedback_composition=None,
              dependency_override=None, operation_limiter=None, progress=None, call_id=DEFAULT_CALL):
        """Prepare one owned call; start() dispatches, result() also starts if needed."""
        progress = {} if progress is None else progress
        progress.update(phase="eda", evaluation_status="unknown", call_id=call_id)
        # Refresh the sealed storage identity, not the entire current Instance
        # closure. New dispatch verifies that closure under record_lock, after
        # waiting for capacity, in request_eda_run. Reconnect verifies it below.
        record = read_record(record.workspace.workspaces_root, record.workspace.work_id, record.record_id)
        runtime.verify_candidate(record)
        scope = list(normalize_eda_scope(scope))
        retention_overrides = tuple(retention_overrides)
        dependency_override = deepcopy(dependency_override)
        if feedback_composition is not None:
            from .feedback_packages import read_composition
            feedback_composition = read_composition(feedback_composition)
        publish = publish or feedback_composition is not None
        directory = checked_path(record.record_dir, request_outcomes.call_path(call_id, 'call.lock'), regular=False).parent
        options = dict(registry=registry, journal=journal, scope=scope, configurations=configurations,
            retention_overrides=retention_overrides, jobs=jobs, include_candidate_diff=include_candidate_diff,
            publish=publish, feedback_composition=feedback_composition, dependency_override=dependency_override,
            operation_limiter=operation_limiter, call_id=call_id,
            postprocess_admission=eda_scheduler.postprocess_policy(self.operation_worker, self.scope_aggregator))
        call = EvaluationCall(self, record, context, options, progress)
        try:
            call.resources.enter_context(storage.path_mutation(record.workspace.workspaces_root,
                record.record_dir, guard=directory.relative_to(record.workspace.workspaces_root).as_posix()))
            call.resources.enter_context(runtime.file_lock(directory / 'call.lock', blocking=False))
            self._bind_call(record, context, call_id, dict(scope=scope, configurations=configurations,
                retention_overrides=retention_overrides, jobs=jobs, include_candidate_diff=include_candidate_diff,
                dependency_override=dependency_override, publish=publish, feedback_composition=feedback_composition))
            return call
        except BaseException:
            call.close()
            raise

    @staticmethod
    def _bundle_summary(record, summary, publication):
        if publication is not None and 'bundle' in publication:
            summary['feedback_bundle'] = dict(feedback_id=publication['feedback_id'],
                record_id=record.record_id, **publication['bundle'])

    def _bind_call(self, record, context, call_id, options):
        """Freeze small caller options beside the existing Run control files."""
        selection = options['configurations']
        options['configurations'] = {'registered': dict(selection.registered), 'custom': {
            operation: runtime.sha256_bytes(entry.data) for operation, entry in selection.custom.items()}} if selection else None
        options['retention_overrides'] = runtime._parse_retention_overrides(options['retention_overrides'])
        options['deployment_sha256'] = runtime.sha256_file(self.deployment_path)
        options['timeout_seconds'] = self.eda_timeout_seconds
        options['adapters'] = {name: ({'command': str(adapter.command), 'timeout': adapter.timeout_seconds}
            if isinstance(adapter, (eda_scheduler.ExternalOperationWorker, eda_scheduler.ExternalScopeAggregator))
            else repr(adapter)) if adapter is not None else None
            for name, adapter in (('worker', self.operation_worker), ('aggregator', self.scope_aggregator))}
        selected_post = eda_scheduler.postprocess_policy(self.operation_worker, self.scope_aggregator)
        if selected_post is not None:
            options['postprocess_admission'] = selected_post
        document = dict(identity=request_outcomes._identity_for(record, call_id), context=vars(context), options=options)
        path = checked_path(record.record_dir, request_outcomes.call_path(call_id, 'call.json'), regular=False)
        with runtime.file_lock(record.record_lock):
            if path.exists():
                if durable_process.read(path) != document:
                    raise GymError('EDA call ID already has different inputs')
            else:
                if any((path.parent / name).exists() for name in ('request-admission.json', 'request-result.json')):
                    raise GymError('EDA call has prior admission without a call binding; explicit recovery required')
                request_outcomes._quiet(record, call_id)
                request_faults._write_once(path, document)

    def query(self, record, context, call_id=DEFAULT_CALL, *, include_summary=False, registry=None,
              include_publication=False):
        """Read a call's public result without dispatch, recovery or publication."""
        record = read_record(record.workspace.workspaces_root, record.workspace.work_id, record.record_id)
        runtime.verify_candidate(record)
        directory = checked_path(record.record_dir, request_outcomes.call_path(call_id, 'call.json')).parent
        call = durable_process.read(directory / 'call.json')
        if call['identity'] != request_outcomes._identity_for(record, call_id) or call['context'] != vars(context):
            raise GymError('EDA call belongs to another candidate or caller')
        events = [row for row in runtime._event_rows(record.record_dir / 'executions/runs.tsv') if row['eda_run_id'] == call_id]
        run_id = call_id if events else None
        failed_before_run = (directory / 'request-result.json').exists()
        if events and failed_before_run:
            raise GymError('EDA call has both a pre-Run failure and a Run; explicit recovery required')
        terminal = bool(events and events[-1]['event'] == 'completed') or failed_before_run
        result = dict(call_id=call_id, eda_run_id=run_id, status='pending', feedback=None)
        if not terminal:
            if events:
                result['status'] = events[-1]['status']
            return result
        receipt_path = directory / 'public-feedback.json'
        if not call['options']['publish'] or not receipt_path.exists():
            # Even without a public projection, a terminal status needs a
            # verified source. Query never repairs a missing/corrupt result.
            if run_id is None:
                request_outcomes.load(record, call_id=call_id)
            else:
                feedback_history.read_source(record, run_id)
            return {**result, 'status': 'finalizing' if call['options']['publish'] else 'completed'}
        receipt = durable_process.read(receipt_path)
        if (receipt['eda_run_id'] != run_id or
                (run_id is None and receipt.get('request_failure', {}).get('call_id') != call_id)):
            raise GymError('EDA call publication names another Run')
        public = feedback_history._read_published(record, context, receipt, return_document=True)
        result.update(status='completed', feedback=public)
        if include_publication:
            result['publication'] = receipt
        if include_summary:
            outcome = dict(eda_run_id=run_id, **({'request_failure': receipt['request_failure']}
                           if 'request_failure' in receipt else {}))
            summary = self.summarize(record, outcome, registry=registry)
            self._bundle_summary(record, summary, receipt)
            result.update(summary=summary, publication=receipt, scope=call['options']['scope'])
        return result

    def _resume(self, record, request_id, scope, include_diff, progress, call_id=DEFAULT_CALL):
        saved_result = (record.record_dir / request_outcomes.call_path(call_id, 'request-result.json')).exists()
        runs = {row["eda_run_id"] for row in runtime._event_rows(record.record_dir / "executions/runs.tsv")}
        if saved_result or call_id in runs:
            # A reconnect does not pass through request_eda_run. Independently
            # verify current definitions and candidate bytes at this boundary.
            record = runtime.resolve_record(record.workspace.work_id, record.record_id,
                                            record.workspace.workspaces_root)
            runtime.verify_candidate(record)
        if saved_result:
            if call_id in runs:
                raise GymError('EDA call has both a pre-Run failure and a Run; explicit recovery required')
            # This candidate may have later advanced Runs. The original terminal
            # request result remains authoritative for its admitted request.
            return request_outcomes.resume(record, request_id, ",".join(scope), include_diff, call_id=call_id)
        if call_id in runs:
            eda_run_id = call_id
            events = runtime._run_events(record, eda_run_id)
            directory = record.record_dir / 'executions/.state' / eda_run_id
            if (directory / 'owner-request.json').exists():
                # This is an explicit evaluation/reconnect, never a query. A
                # terminal receipt's publication recovery remains in result().
                durable_runtime.ensure_owner(directory)
                pending = _PendingScope(dict(work_id=record.workspace.work_id, record_id=record.record_id,
                    eda_run_id=eda_run_id), directory, record.workspace.workspaces_root, reconnect=True, record=record)
                if pending.operations != tuple(scope):
                    raise GymError('saved EDA Run Scope differs from the candidate request')
                return pending
            if events[-1]["event"] == "completed":
                source, _ = feedback_history.read_source(record, eda_run_id)
                if source["eda_scope"] != list(scope):
                    raise GymError("saved EDA Run Scope differs from the candidate request")
                return scope_finalization.completed_scope(record, eda_run_id, defer_cleanup=True)
            # A started durable Run without its owner request cannot be safely
            # redispatched. The existing validator reports that lost binding.
            durable_runtime.ensure_owner(directory)
            return _PendingScope(dict(work_id=record.workspace.work_id, record_id=record.record_id,
                eda_run_id=eda_run_id), directory, record.workspace.workspaces_root, reconnect=True, record=record)
        # A snapshot or retention file without an event is an interrupted
        # reservation, even if the final plan file was not written yet.
        try:
            request_outcomes._quiet(record, call_id)
        except ValueError as exc:
            progress["phase"] = "eda-reservation-recovery"
            raise GymError("incomplete EDA Run reservation without events; explicit recovery required") from exc
        return None

    def execute(self, record, *, scope: Sequence[str], registry, journal=None,
                configurations: evaluation_plan.ConfigurationSelection | None = None,
                retention_overrides=(), jobs=1, include_candidate_diff=False,
                dependency_override=None, defer_cleanup=False, public_feedback=None, call_id=DEFAULT_CALL):
        """Dispatch a new run using explicit settings, without positional introspection."""
        worker = self.operation_worker or eda_scheduler.ExternalOperationWorker(
            SCRIPTS_DIR / "operation_worker.py", self.eda_timeout_seconds)
        aggregator = self.scope_aggregator or self.default_aggregator(record.workspace.instance_dir)
        arguments = (record.workspace.work_id, record.record_id, record.workspace.work_dir.parent,
                     self.deployment_path, ",".join(scope), retention_overrides, worker, aggregator)
        options = dict(configurations=configurations, jobs=jobs, include_candidate_diff=include_candidate_diff,
                       dependency_override=dependency_override, defer_cleanup=defer_cleanup, requested_id=call_id)
        selected_post = eda_scheduler.postprocess_policy(worker, aggregator)
        if selected_post is not None:
            options['postprocess_admission'] = selected_post
        if not (isinstance(worker, eda_scheduler.ExternalOperationWorker)
                and isinstance(aggregator, eda_scheduler.ExternalScopeAggregator)):
            # Trusted Python callbacks execute in process; only executable
            # adapters can be serialized for a detached durable owner.
            return eda_scheduler.run_eda_scope(*arguments, **options)
        attempt = None
        # A reference proof covers the default worker script without a watchdog,
        # compared by hash and timeout like the frozen dispatch binding. An explicit
        # worker that only adds host admission (the remote bridge's) still qualifies.
        if (journal is not None and self.scope_aggregator is None
                and self.eda_timeout_seconds is None
                and not (configurations or dependency_override or defer_cleanup)
                and worker.timeout_seconds is None
                and runtime.sha256_file(worker.command) == runtime.sha256_file(SCRIPTS_DIR / "operation_worker.py")):
            attempt = request_outcomes.Attempt(record, journal, ",".join(scope), worker, aggregator,
                registry=registry, deployment_path=self.deployment_path, include_diff=include_candidate_diff, call_id=call_id)
            cached = attempt.prepare()
            if cached is not None:
                return cached
        try:
            handle, directory = durable_runtime._submit_scope(*arguments, public_feedback=public_feedback, **options)
            return _PendingScope(handle, directory, record.workspace.workspaces_root, attempt, record=record)
        except Exception as exc:
            result = attempt.complete_failure(exc) if attempt is not None else None
            if result is not None:
                return result
            raise

    @staticmethod
    def _wait_execution(outcome):
        if not isinstance(outcome, _PendingScope):
            return outcome
        try:
            if outcome.reconnect:
                return durable_runtime.recover_scope(**outcome.handle, workspaces_root=outcome.root)
            # Reuse the connection admitted by _submit_scope. The terminal
            # claimant still validates candidate, Plan, owner and deployment.
            result = durable_runtime.poll_scope(outcome.handle, outcome.root)
            return (result if result is not None else
                    durable_runtime._wait_connected_scope(outcome.handle, outcome.root, outcome.directory))
        except Exception as exc:
            result = outcome.attempt.complete_failure(exc) if outcome.attempt is not None else None
            if result is not None:
                return result
            raise

    def summarize(self, record, scheduler_result, *, registry):
        """Project one verified terminal result and its persisted model metadata."""
        scope_feedback, _ = feedback_history.read_source(record, scheduler_result["eda_run_id"], scheduler_result.get('request_failure'))
        if scope_feedback.get("request_failure") != scheduler_result.get("request_failure"):
            raise GymError("request result reference mismatch")
        model_document = runtime.load_document(record.record_dir / ".state/model-run.yaml", "model-run")
        if (model_document["status"] != "sealed" or any(
                model_document[key] != record.metadata[key]
                for key in ("work_id", "record_id", "candidate_state_sha256"))):
            raise GymError("Model result does not belong to the sealed Record")
        executions: list[dict[str, Any]] = []
        for reference in scope_feedback["operation_feedback"]:
            operation_path = record.record_dir / reference["path"]
            operation_feedback = read_reference(record.record_dir, reference, "operation-feedback")
            execution_document = runtime.load_document(operation_path.parent.parent / "execution.yaml", "execution")
            executions.append(
                {
                    "operation": reference["operation"],
                    "execution_id": reference["execution_id"],
                    "source_eda_run_id": execution_document['eda_run_id'],
                    "status": operation_feedback["execution_status"],
                    "score": operation_feedback["score"],
                    "failure_kind": operation_feedback["failure_kind"],
                    "timing": timing(execution_document["created_at"], execution_document["started_at"],
                                     execution_document["finished_at"]),
                }
            )
        return {
            "round_index": model_document["context"]["round_index"],
            "step_index": record.metadata['step_index'],
            "call_id": scheduler_result.get('request_failure', {}).get('call_id') or scheduler_result['eda_run_id'],
            "record_id": record.record_id,
            "parent_record_id": record.metadata["parent_record_id"],
            "generation_group_id": record.metadata["generation_group_id"],
            "generation_index": record.metadata["generation_index"],
            # External completions were generated before this Record existed;
            # their honest generation timestamps remain in model_timing.
            "timing": timing(record.metadata["created_at"],
                             record.metadata["created_at"] if model_document.get("external") else model_document["started_at"],
                             scope_feedback["created_at"]),
            "model_timing": timing(None, model_document["started_at"], model_document["finished_at"],
                                   model_document.get("elapsed_seconds")),
            "candidate_state_sha256": model_document["candidate_state_sha256"],
            "model_adapter_id": model_document["context"]["adapter_id"],
            "model_exit_code": model_document["exit_code"],
            "model_timed_out": model_document["timed_out"],
            **({'model_invocation_source': 'agent-actions'} if model_document.get('agent_edit') else {}),
            "eda_run_id": scheduler_result["eda_run_id"],
            "executions": executions,
            "score": scope_feedback["score"],
            **runtime.score_policy.fields(scope_feedback),
            "text": scope_feedback["text"],
            "failure_kind": scope_feedback["failure_kind"],
            **({'startup_failure': scope_feedback['startup_failure']} if 'startup_failure' in scope_feedback else {}),
            **({'request_failure': scope_feedback['request_failure']} if 'request_failure' in scope_feedback else {}),
            **({'failure_policy': scope_feedback['failure_policy'] if 'request_failure' in scope_feedback
                else self.failure_policy(record, scope_feedback, registry=registry)}
               if scope_feedback['failure_kind'] in ('infrastructure_error', 'dependency_failure') else {}),
        }

    def failure_policy(self, record, feedback, *, registry):
        """Resolve a reference proof for a terminal failure, without rerunning EDA.

        Scope still owns score/text/category. The round/completion persists only
        this consumption decision. Never treat an unbound setup as qualified.
        """
        from .qualifications import reference_binding
        binding = {'eda_scope': feedback['eda_scope']}
        skipped_dependencies = []
        startup_reference = None
        proof = None
        reason = 'No matching current reference Qualification for the executed configuration/environment.'
        try:
            plan, event = runtime._load_resolved_plan(record, feedback['eda_run_id'])
            from veriloggym._runtime.durable_runtime import load_dispatch_binding
            dispatch = load_dispatch_binding(record.record_dir, record.metadata, feedback['eda_run_id'], event['resolved_plan_sha256'])
            binding = reference_binding(plan, [], dispatch=dispatch, default_dispatch={
                    'worker': {'sha256': runtime.sha256_file(SCRIPTS_DIR / 'operation_worker.py'), 'timeout_seconds': None},
                    'aggregator': {'sha256': plan['scope_aggregator']['sha256'], 'timeout_seconds': None}})
            if ('dependency_override' in plan
                    or (dispatch is None and (self.operation_worker is not None or self.scope_aggregator is not None
                                              or self.eda_timeout_seconds is not None))):
                reason = 'Custom dependencies or unbound dispatch are not covered by a reference proof.'
            else:
                operations = {row['operation']: row for row in feedback['operation_feedback']}
                startup = None
                if 'startup_failure' in feedback:
                    startup, startup_reference = runtime.load_startup_failure(
                        record, feedback['eda_run_id'], feedback['startup_failure'])
                    if (startup.get('environment_verification') != 'passed'
                            or [row['operation'] for row in startup.get('environments', [])] != plan['eda_scope']):
                        raise GymError('Startup failure has no complete verified environment binding')
                for node in plan['nodes']:
                    operation = node['operation']
                    if startup is not None:
                        config = runtime._resolved_configuration(record, node['configuration'],
                            node.get('configuration_origin', 'instance-default'))
                    else:
                        directory, execution = runtime._find_execution(record, operations[operation]['execution_id'])
                        config = runtime.load_document(directory / execution['resolved_configuration_path'], 'resolved-configuration')
                    reference = node['configuration']
                    # _find_execution verifies the resolved file's own hash.
                    # Its hash differs from the source Configuration's hash:
                    # resolution adds provider identities and inherited policy.
                    if config['source_configuration'] != reference:
                        raise GymError('Execution Configuration differs from its frozen Plan')
                    provider = config['provider']
                    expected = eda_scheduler.environment.environment_identity(operation, {
                        'provider': provider, 'tool_environment': provider['tool_environment'],
                        'prepared_environment': provider['prepared_environment']})
                    if startup is not None:
                        identity = next(row for row in startup['environments'] if row['operation'] == operation)
                    elif execution.get('failure_kind') == 'dependency_failure' and execution.get('environment_resolution') is None:
                        skipped = eda_scheduler.verified_dependency_skip(record, execution['execution_id'])
                        skipped_dependencies.append(skipped)
                        # Only compare the declared identity to the whole-chain
                        # reference. Do not claim this environment was observed.
                        identity = expected
                    else:
                        identity = eda_scheduler.environment.verified_environment_identity(directory, execution)
                    if identity != expected:
                        raise GymError('Verified environment differs from frozen Configuration')
                    binding['environments'].append(identity)
                entry = registry.instances[record.workspace.instance_id]
                if entry.definition_sha256 != record.workspace.definition_sha256:
                    raise GymError('Current Instance definition differs from the sealed Workspace')
                # Defaults, registered choices and frozen caller choices must
                # all match ONE certificate's exact config/environment hashes.
                # Selection origin alone neither grants nor denies a proof.
                proof = registry.reference_qualification(entry, binding)
                if proof is not None:
                    reason = ('Current Instance, source Plan, Configurations and environment bindings match '
                              'a passing reference Qualification (including the recorded dispatch/watchdogs when present). '
                              'Keep this terminal failure as score 0; '
                              'its failure kind and unavailable measurements are unchanged.')
                    if skipped_dependencies:
                        reason += (' Undispatched dependency nodes: '
                                   + ', '.join(row['operation'] for row in skipped_dependencies)
                                   + '. Their frozen declared environment identities match that same reference chain; '
                                   'the failed upstream gates are verified, but these downstream tools/environments '
                                   'were not run or observed.')
                    if startup is not None:
                        reason += (' Startup failed before EDA dispatch. Current environment identities were '
                                   'separately verified after that failure; no candidate tool execution or '
                                   'tool measurement is claimed.')
        except (GymError, ValueError, OSError, KeyError, TypeError) as exc:
            reason = 'Reference proof unavailable (' + type(exc).__name__ + '); no qualified-failure-zero authorization.'
        if skipped_dependencies:
            # Per-Execution evidence belongs to this receipt's binding, not the
            # Registry's reusable configuration/environment lookup cache key.
            binding['undispatched_dependencies'] = skipped_dependencies
        if startup_reference is not None:
            binding['startup_failure'] = startup_reference
        return evaluation_outcomes.failure_policy(feedback, binding, proof, reason)
