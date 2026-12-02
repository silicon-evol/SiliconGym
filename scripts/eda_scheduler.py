#!/usr/bin/env python3
"""EDA Scope resolver and dependency-aware scheduler.

The scheduler owns lifecycle and dependency semantics.  Operation workers own
tool invocation and task evaluation; Scope aggregators own task-specific score
composition.  Both return small validated documents, so the scheduler never
infers a verdict from a process exit code or a tool name.
"""

from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import Any, Callable, Sequence

import yaml

from veriloggym._runtime import environment_runtime as environment
from veriloggym._runtime import protocol_runtime as runtime
from veriloggym._runtime import dependency_overrides, evaluation_plan, scope_finalization
from veriloggym._runtime import durable_process, resource_limits as budgets
from veriloggym._runtime.record_store import read_record


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DEPLOYMENT = REPO_ROOT / "config" / "environment-deployments.yaml"
TERMINAL_EXECUTION_STATES = {"completed", "failed", "cancelled"}

OperationWorker = Callable[[dict[str, Any]], dict[str, Any]]
ScopeAggregator = Callable[[dict[str, Any]], dict[str, Any]]


class SchedulerError(ValueError):
    """Stable scheduler failure."""


class SchedulerInfrastructureError(SchedulerError):
    """A worker/aggregator contract could not produce an authoritative result."""

    def __init__(self, message, *, details=None):
        super().__init__(message)
        self.details = details


def _worker_failure_summary(execution_dir, receipt):
    """Bounded, public-safe facts from trusted receipts, not raw tool output."""
    details = {'worker_status': receipt['status'], 'worker_exit_code': receipt['exit_code'],
               'failure_phase': 'unknown', 'last_finished_phase': None,
               'exception_type': None, 'phase_status': None, 'phase_exit_code': None,
               'phase_signal': None, 'oom_evidence': 'unknown', 'root_cause': 'unknown'}
    path = execution_dir / '.state/worker-failure.json'
    try:
        saved = durable_process.read(path)
        phases = {'initialization', 'runner', 'postprocess', 'evidence-collector', 'evaluator', 'finalization'}
        if (saved.get('execution_id') != execution_dir.name or saved.get('phase') not in phases
                or saved.get('last_finished_phase') not in phases | {None}):
            return details
        details.update(failure_phase=saved['phase'], last_finished_phase=saved['last_finished_phase'])
        exception = saved.get('exception_type')
        if isinstance(exception, str) and exception.isidentifier() and len(exception) <= 100:
            details['exception_type'] = exception
        job = execution_dir / '.state/phases' / saved['phase']
        if (job / 'receipt.json').is_file():
            observed = durable_process.status(job)
            code = observed.get('exit_code')
            if observed['status'] in {'exited', 'failed', 'timed-out', 'cancelled', 'lost'}:
                details['phase_status'] = observed['status']
                if type(code) is int:
                    details['phase_exit_code'] = code
                    details['phase_signal'] = -code if code < 0 else None
                failure = observed.get('resource_failure')
                if (isinstance(failure, dict) and set(failure) == {'key', 'maximum', 'observed', 'enforcement'}
                        and failure['key'] in budgets.KEYS and failure['enforcement'] in ('soft', 'hard')
                        and all(type(failure[k]) is int and failure[k] >= 0 for k in ('maximum', 'observed'))):
                    details.update(root_cause='resource-limit', resource_failure=failure)
    except (ValueError, OSError, KeyError, TypeError):
        pass
    return details


def _minimal_subprocess_environment() -> dict[str, str]:
    from veriloggym._runtime.trusted_host_environment import minimal_environment
    return minimal_environment()


def postprocess_policy(worker, aggregator=None):
    values = [durable_process.admission_policy(adapter.postprocess_admission)
              if isinstance(adapter, (ExternalOperationWorker, ExternalScopeAggregator)) else None
              for adapter in (worker, aggregator)]
    selected = next((value for value in values if value is not None), None)
    if any(value is not None and value != selected for value in values):
        raise SchedulerError('Operation and Scope postprocess budgets differ')
    if selected is not None and set(selected) != {'directory', 'slots'}:
        raise SchedulerError('Host postprocess admission accepts a slot budget only')
    return selected


class ExternalOperationWorker:
    """Execute one trusted host adapter without exposing the caller environment."""

    def __init__(self, command: Path, timeout_seconds: int | None = None, *, admission=None,
                 postprocess_admission=None):
        command = command.resolve()
        if not command.is_file() or not os.access(command, os.X_OK):
            raise SchedulerError(f"Operation worker is not executable: {command}")
        self.command = command
        self.timeout_seconds = timeout_seconds
        self.admission = durable_process.admission_policy(admission)
        self.postprocess_admission = durable_process.admission_policy(postprocess_admission)

    def __call__(self, request: dict[str, Any]) -> dict[str, Any]:
        # Preserve the public callable boundary. The scheduler's exact built-in
        # path may keep this same lexical result lease through its own commit.
        with self._result_context(request, phase='worker-import') as result:
            return result

    def _wait_result(self, request):
        """Wait/recover the original durable child without a parent host slot."""
        execution_dir = Path(request["execution_dir"])
        result_path = execution_dir / ".state" / "external-operation-result.yaml"
        cancel_path = Path(request['record_dir']) / 'executions/.state' / request['eda_run_id'] / 'cancel.json'
        worker_environment = _minimal_subprocess_environment()
        worker_environment.update(request["resolved_configuration"]["environment"])
        runtime_environment = request["runtime_paths"]["runtime_environment"]
        worker_environment.update(
            {
                "HOME": runtime_environment["HOME"],
                "XDG_CACHE_HOME": runtime_environment["XDG_CACHE_HOME"],
                "XDG_CONFIG_HOME": runtime_environment["XDG_CONFIG_HOME"],
                "TMPDIR": runtime_environment["TMPDIR"],
                "VG_CACHE_ROOT": runtime_environment["CACHE_ROOT"],
                "VG_BUILD_ROOT": runtime_environment["BUILD_ROOT"],
                "VG_WORK_ID": request["work_id"],
                "VG_RECORD_ID": request["record_id"],
                "VG_RUNFILES_DIR": request.get(
                    "runfiles_dir", str(Path(request["record_dir"]) / "runfiles")
                ),
                "VG_RECORDS_DIR": str(Path(request["record_dir"]).parent),
                "VG_EDA_RUN_ID": request["eda_run_id"],
                "VG_EXECUTION_ID": request["execution_id"],
                "VG_OPERATION": request["operation"],
                "VG_REPO_ROOT": request["repo_root"],
                "VG_WORK_DIR": request["work_dir"],
                "VG_RECORD_DIR": request["record_dir"],
                "VG_DESIGN_DIR": request["design_dir"],
                "VG_SUBDESIGN_DIR": request["subdesign_dir"],
                "VG_TASK_DIR": request["task_dir"],
                "VG_INSTANCE_DIR": request["instance_dir"],
                "VG_EXECUTION_DIR": request["execution_dir"],
                "VG_SOURCE_DIR": request["runtime_paths"]["source_dir"],
                "VG_RUNTIME_DIR": request["runtime_paths"]["runtime_dir"],
                "VG_RESOLVED_CONFIGURATION_PATH": request[
                    "resolved_configuration_path"
                ],
                "VG_PREPARED_EXPORTS_JSON": json.dumps(
                    request["runtime_paths"]["prepared_exports"], sort_keys=True
                ),
                "VG_CONTAINER_IMAGE_ID": request["runtime_paths"][
                    "container_image_id"
                ]
                or "",
                "VG_INPUT_ARTIFACTS_JSON": json.dumps(
                    request["input_artifacts"], sort_keys=True
                ),
                "VG_OPERATION_RESULT_PATH": str(result_path),
                "VG_EDA_CANCEL_PATH": str(cancel_path),
            }
        )
        binding = request['runtime_paths'].get('tool_runtime_binding')
        if binding is None:
            worker_environment.pop('VG_TOOL_RUNTIME_BINDING_JSON', None)
        else:
            if Path(request['repo_root']).absolute() != REPO_ROOT or environment.REPO_ROOT != REPO_ROOT:
                raise SchedulerInfrastructureError('Worker and runtime binding deployment roots differ')
            worker_environment['VG_TOOL_RUNTIME_BINDING_JSON'] = json.dumps(binding, sort_keys=True)
        if self.admission is not None:
            worker_environment['VG_TOOL_ADMISSION_JSON'] = json.dumps(self.admission)
        else:
            worker_environment.pop('VG_TOOL_ADMISSION_JSON', None)
        selected_post = request.get('postprocess_admission', self.postprocess_admission)
        if selected_post is not None:
            worker_environment['VG_POSTPROCESS_ADMISSION_JSON'] = json.dumps(selected_post)
        else:
            worker_environment.pop('VG_POSTPROCESS_ADMISSION_JSON', None)
        receipt = durable_process.run(
            execution_dir / ".state" / "worker-job", [str(self.command)],
            cwd=Path(request["runtime_paths"]["source_dir"]), environment=worker_environment,
            stdout=execution_dir / "logs" / "worker-stdout.log",
            stderr=execution_dir / "logs" / "worker-stderr.log",
            timeout=self.timeout_seconds, outputs=(result_path,), cancel_file=cancel_path,
        )
        # Only our checkpointed orchestration worker can be restarted, once,
        # after a proven process death. Its runner/collector/evaluator jobs
        # reconnect to their original dispatch receipts; no EDA is retried.
        if (receipt['status'] == 'exited' and receipt['exit_code'] in (-9, -15)
                and self.command == REPO_ROOT / 'scripts/operation_worker.py'
                and (execution_dir / '.state/worker-initialized.json').exists()
                and not cancel_path.exists()):
            receipt = durable_process.run(execution_dir / '.state/worker-recovery-job', [str(self.command)],
                cwd=Path(request['runtime_paths']['source_dir']), environment=worker_environment,
                stdout=execution_dir / 'logs/worker-recovery-stdout.log',
                stderr=execution_dir / 'logs/worker-recovery-stderr.log',
                timeout=self.timeout_seconds, outputs=(result_path,), cancel_file=cancel_path)
        if receipt['status'] != 'exited' or receipt['exit_code'] != 0:
            for path in (execution_dir / '.state/phases').glob('*/request.json'):
                durable_process.cancel(path.parent)
                durable_process.wait(path.parent)
        if receipt["status"] != "exited":
            details = _worker_failure_summary(execution_dir, receipt)
            details['worker_wall_timeout_seconds'] = self.timeout_seconds
            raise SchedulerInfrastructureError(
                f"Operation worker {receipt['status']}: {receipt['text']}",
                details=details,
            )
        if receipt['exit_code'] != 0:
            details = _worker_failure_summary(execution_dir, receipt)
            details['worker_wall_timeout_seconds'] = self.timeout_seconds
            reason = f"Root cause={details['root_cause']}; OOM evidence={details['oom_evidence']}."
            if details.get('resource_failure'):
                failure = details['resource_failure']
                reason += (f" Resource limit={failure['key']}, limit={failure['maximum']}, "
                           f"observed={failure['observed']} ({failure['enforcement']}).")
            raise SchedulerInfrastructureError(
                f"Operation worker exited with status {receipt['exit_code']}; "
                f"failed phase={details['failure_phase']}, phase status={details['phase_status']}, "
                f"phase exit={details['phase_exit_code']}, exception={details['exception_type']}, "
                f"last finished phase={details['last_finished_phase']}. {reason}",
                details=details,
            )
        return execution_dir, result_path, receipt, selected_post

    def _import_result(self, request, result_path, receipt):
        import_details = {'worker_status': receipt['status'], 'worker_exit_code': receipt['exit_code'],
                          'failure_phase': 'result-import', 'last_finished_phase': 'worker-exit',
                          'worker_wall_timeout_seconds': self.timeout_seconds,
                          'root_cause': 'unknown', 'oom_evidence': 'unknown'}
        if not result_path.is_file() or result_path.is_symlink():
            raise SchedulerInfrastructureError(
                "Operation worker exited with status 0 but did not publish its result document",
                details=import_details,
            )
        try:
            result = runtime.load_document(result_path, "operation-result")
        except (ValueError, OSError) as exc:
            raise SchedulerInfrastructureError(
                f"Operation worker exited with status 0 but its result could not be validated ({type(exc).__name__})",
                details={**import_details, 'exception_type': type(exc).__name__},
            ) from exc
        if any(result[key] != request[key] for key in ('execution_id', 'operation')):
            raise SchedulerInfrastructureError(
                'Operation worker exited with status 0 but returned a mismatched result identity',
                details=import_details,
            )
        return result

    @contextmanager
    def _result_context(self, request, *, phase):
        execution_dir, result_path, receipt, selected_post = self._wait_result(request)
        with durable_process.host_phase(selected_post, execution_dir/'.state', phase):
            yield self._import_result(request, result_path, receipt)


class ExternalScopeAggregator:
    """Execute one trusted Scope adapter after every Operation is terminal."""

    def __init__(self, command: Path, timeout_seconds: int | None = None, *, postprocess_admission=None):
        command = command.resolve()
        if not command.is_file() or not os.access(command, os.X_OK):
            raise SchedulerError(f"Scope aggregator worker is not executable: {command}")
        self.command = command
        self.timeout_seconds = timeout_seconds
        self.postprocess_admission = durable_process.admission_policy(postprocess_admission)

    def __call__(self, request: dict[str, Any]) -> dict[str, Any]:
        job, result_path, selected_post = self._wait_result(request)
        with durable_process.host_phase(selected_post, job.parent, 'aggregator-import'):
            return self._import_result(result_path)

    def _wait_result(self, request):
        """The aggregator owns its own admission; never wait inside ours."""
        record_dir = Path(request["record_dir"])
        result_path = record_dir / ".state" / f"scope-result-{request['eda_run_id']}.yaml"
        process_environment = _minimal_subprocess_environment()
        process_environment.update(
            {
                "VG_WORK_ID": request["work_id"],
                "VG_RECORD_ID": request["record_id"],
                "VG_EDA_RUN_ID": request["eda_run_id"],
                "VG_RECORD_DIR": request["record_dir"],
                "VG_RESOLVED_PLAN_PATH": request["resolved_plan_path"],
                "VG_OPERATION_FEEDBACK_JSON": json.dumps(
                    request["operation_feedback"], ensure_ascii=False, sort_keys=True
                ),
                "VG_SCOPE_RESULT_PATH": str(result_path),
            }
        )
        job = record_dir / "executions/.state" / request['eda_run_id'] / 'aggregator-job'
        selected_post = request.get('postprocess_admission', self.postprocess_admission)
        receipt = durable_process.run(job, [str(self.command)], cwd=record_dir,
            environment=process_environment, stdout=job / 'stdout.log', stderr=job / 'stderr.log',
            timeout=self.timeout_seconds, outputs=(result_path,),
            admission=selected_post)
        if receipt['status'] != 'exited':
            raise SchedulerInfrastructureError(
                f"Scope aggregator {receipt['status']}: {receipt['text']}"
            )
        if receipt['exit_code'] != 0:
            # During migration, a few legacy Task ``evaluate.sh`` files are
            # valid Operation evaluators but predate the separate Scope
            # aggregator interface.  Their argument error is unambiguous; use
            # the already committed Operation Feedback to perform the same
            # all-operations gate once, without rerunning EDA or duplicating a
            # task-specific parser.
            stderr_path = job / 'stderr.log'
            legacy_usage = (self.command.name == 'evaluate.sh'
                            and receipt['exit_code'] == 2
                            and stderr_path.is_file()
                            and 'usage: evaluate.sh RECORD_DIR' in
                            stderr_path.read_text(encoding='utf-8', errors='replace'))
            if legacy_usage:
                items = request.get('operation_feedback', [])
                if not items:
                    raise SchedulerInfrastructureError('Legacy Scope evaluator received no Operation Feedback')
                failed = [item for item in items
                          if item.get('execution_status', item.get('status')) != 'completed'
                          or item.get('score') != 1]
                score = 0 if failed else 1
                text = '\n\n'.join(
                    f"[{item['operation']}]\n{item['text']}" for item in items)
                runtime.atomic_write_bytes(result_path, yaml.safe_dump({
                    'schema_version': 1,
                    'eda_run_id': request['eda_run_id'],
                    'score': score,
                    'text': text,
                }, sort_keys=False).encode(), mode=0o644)
                return job, result_path, selected_post
            raise SchedulerInfrastructureError(
                f"Scope aggregator exited with status {receipt['exit_code']}"
            )
        return job, result_path, selected_post

    def _import_result(self, result_path):
        if not result_path.is_file() or result_path.is_symlink():
            raise SchedulerInfrastructureError(
                "Scope aggregator did not publish its result document"
            )
        return runtime.load_document(result_path, "scope-result")


def preview_scope(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    raw_scope: str | None,
    configurations: evaluation_plan.ConfigurationSelection | None = None,
    dependency_override: dict[str, Any] | None = None,
) -> dict[str, Any]:
    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    runtime.verify_candidate(record)
    instance = runtime.load_document(record.workspace.instance_dir / "instance.yaml", "instance")
    resolved = evaluation_plan.compile_plan(
        instance, "preview", None if raw_scope is None else raw_scope.split(","),
        repo_root=runtime.REPO_ROOT, configurations=configurations, dependency_override=dependency_override,
    )
    return {
        "plan_id": resolved["source_plan"]["id"],
        "plan_sha256": resolved["source_plan"]["sha256"],
        "eda_scope": resolved["eda_scope"],
        "configuration_overrides": resolved["configuration_overrides"],
        **({"dependency_override": resolved["dependency_override"]} if "dependency_override" in resolved else {}),
        **({"configuration_dependencies": resolved["configuration_dependencies"]} if "configuration_dependencies" in resolved else {}),
        "nodes": [
            {
                "node_id": node["node_id"],
                "operation": node["operation"],
                "depends_on": node["depends_on"],
                "configuration": node["configuration"],
                "configuration_origin": node.get(
                    "configuration_origin", "instance-default"
                ),
            }
            for node in resolved["nodes"]
        ],
    }


def _write_scheduler_evidence(
    execution_dir: Path,
    name: str,
    document: dict[str, Any],
) -> dict[str, str]:
    relative = f"evidence/{name}.yaml"
    runtime.atomic_write_bytes(execution_dir / relative, runtime.dump_yaml(document))
    return {"id": name, "path": relative}


def _terminal_feedback(
    record: runtime.RecordContext, execution_id: str
) -> tuple[dict[str, Any], dict[str, Any]]:
    execution_dir, execution = runtime._find_execution(record, execution_id)
    reference = execution["feedback"]
    if reference is None:
        raise SchedulerInfrastructureError(
            f"terminal Execution has no Feedback: {execution_id}"
        )
    path = runtime._owned_output_file(execution_dir, reference['path'], 'Operation Feedback')
    feedback = runtime.load_document(path, "operation-feedback", expected_sha256=reference['sha256'])
    identity = {key: execution[key] for key in ('work_id', 'record_id', 'eda_run_id', 'execution_id', 'operation', 'failure_kind')}
    identity.update(instance_id=record.workspace.instance_id, definition_sha256=record.workspace.definition_sha256,
                    execution_status=execution['status'])
    if any(feedback[key] != value for key, value in identity.items()):
        raise SchedulerInfrastructureError('Operation Feedback identity/status mismatch')
    return execution, feedback


def _fail_queued_infrastructure(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_id: str,
    text: str,
) -> None:
    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    execution_dir, execution = runtime._find_execution(record, execution_id)
    if execution["status"] != "queued":
        raise SchedulerInfrastructureError(text)
    evidence_document = {
        "schema_version": 1,
        "execution_id": execution_id,
        "status": "failed",
        "failure_kind": "infrastructure_error",
        "text": text,
        "checks": [
            {"check": "scheduler-dispatch", "status": "failed", "text": text}
        ],
        "created_at": runtime.utc_now(),
    }
    evidence_hash = runtime.atomic_write_yaml(
        execution_dir / "evidence" / "scheduler-preflight.yaml",
        evidence_document,
        "environment-preflight",
    )
    runtime.fail_execution_preflight(
        work_id,
        record_id,
        workspaces_root,
        execution_id,
        text,
        {
            "id": "scheduler-preflight",
            "path": "evidence/scheduler-preflight.yaml",
            "sha256": evidence_hash,
        },
    )


def prepare_execution(record, directory, execution, deployment_path):
    """Commit preflight failure once, including recovery after evidence publication."""
    work_id, record_id = record.workspace.work_id, record.record_id
    workspaces_root, execution_id = record.workspace.workspaces_root, execution["execution_id"]
    relative = "evidence/environment-preflight.yaml"
    path = directory / relative
    failure = None
    try:
        if path.exists():
            saved, digest = runtime.protocol.read_document(path, "environment-preflight")
            if saved["execution_id"] != execution_id:
                raise SchedulerInfrastructureError("Preflight evidence names another Execution")
            if saved["status"] == "failed":
                failure = saved, digest
                raise environment.EnvironmentPreflightError("execution-workspace", saved["text"])
        return environment.materialize_execution(
            work_id, record_id, execution_id, workspaces_root, deployment_path)
    except environment.EnvironmentPreflightError:
        document, digest = failure or runtime.protocol.read_document(path, "environment-preflight")
        if document["execution_id"] != execution_id or document["status"] != "failed":
            raise SchedulerInfrastructureError("Missing authoritative preflight failure")
        _, current = runtime._find_execution(record, execution_id)
        if current["status"] == "queued":
            runtime.fail_execution_preflight(work_id, record_id, workspaces_root, execution_id,
                document["text"], {"id": "environment-preflight", "path": relative,
                                   "sha256": digest})
        raise


@contextmanager
def _operation_result_context(worker, request, postprocess_admission):
    """Coalesce only the built-in adapter's adjacent synchronous host work."""
    if type(worker) is ExternalOperationWorker:
        # Wait for the original child's successful terminal receipt first.
        # Its monitor still owns reservation/cleanup: this new host admission
        # must wait for that reservation normally, never release or inherit it.
        with worker._result_context(request, phase='operation-result-commit') as result:
            yield result
    else:
        # Preserve custom callables and subclass __call__ overrides, including
        # their independent import admission. Do not silently bypass adapters.
        result = worker(request)
        with durable_process.host_phase(postprocess_admission,
                Path(request['execution_dir'])/'.state', 'operation-commit'):
            yield result


def _run_operation(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    deployment_path: Path,
    execution_id: str,
    worker: OperationWorker,
    input_artifacts: list[dict[str, str]],
    candidate_validation_reference: dict[str, str],
    postprocess_admission=None,
) -> None:
    """Materialize, run, evaluate and terminalize one Operation."""
    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    execution_dir, execution = runtime._find_execution(record, execution_id)
    try:
        if execution['status'] == 'queued':
            prepare_execution(record, execution_dir, execution, deployment_path)
        elif execution['status'] != 'running' or not isinstance(worker, ExternalOperationWorker):
            raise SchedulerInfrastructureError('Only persisted external workers support running-Execution recovery')
    except environment.EnvironmentPreflightError:
        return  # Scheduler has committed the prepared failure Evidence.
    except (environment.EnvironmentRuntimeError, runtime.RuntimeProtocolError, OSError):
        if runtime._find_execution(record, execution_id)[1]["status"] in TERMINAL_EXECUTION_STATES:
            return
        _fail_queued_infrastructure(
            work_id,
            record_id,
            workspaces_root,
            execution_id,
            "Scheduler could not prepare the Execution Environment",
        )
        raise  # The scheduler records this diagnostic after terminalization.

    candidate_evidence_path = execution_dir / 'evidence/candidate-validation.yaml'
    if candidate_evidence_path.exists():
        saved_candidate = runtime.protocol._load_document(candidate_evidence_path)
        if saved_candidate['validation_sha256'] != candidate_validation_reference['sha256']:
            raise SchedulerInfrastructureError('Candidate validation evidence changed during recovery')
        candidate_evidence = {'id': 'candidate-validation', 'path': 'evidence/candidate-validation.yaml'}
    else:
        candidate_evidence = _write_scheduler_evidence(
        execution_dir,
        "candidate-validation",
        {
            "schema_version": 1,
            "execution_id": execution_id,
            "candidate_state_sha256": record.metadata["candidate_state_sha256"],
            "status": "passed",
            "validation_path": candidate_validation_reference["path"],
            "validation_sha256": candidate_validation_reference["sha256"],
            "text": "sealed candidate passed the pre-Operation validation gate",
            "created_at": runtime.utc_now(),
        },
    )
    if execution['status'] == 'queued':
        runtime.start_execution(work_id, record_id, workspaces_root, execution_id)
    resolved_configuration_path = execution_dir / execution["resolved_configuration_path"]
    resolved_configuration = runtime.load_document(
        resolved_configuration_path, "resolved-configuration"
    )
    runtime_paths = environment.runtime_paths(
        work_id, record_id, execution_id, workspaces_root, deployment_path
    )
    request = {
        "work_id": work_id,
        "record_id": record_id,
        "eda_run_id": execution["eda_run_id"],
        "execution_id": execution_id,
        "operation": execution["operation"],
        "repo_root": str(REPO_ROOT),
        "work_dir": str(record.workspace.work_dir),
        "record_dir": str(record.record_dir),
        "runfiles_dir": str(getattr(record, "runfiles_dir", Path(record.record_dir) / "runfiles")),
        "design_dir": str(record.workspace.instance_dir.parents[5]),
        "subdesign_dir": str(record.workspace.instance_dir.parents[3]),
        "task_dir": str(record.workspace.task_dir),
        "instance_dir": str(record.workspace.instance_dir),
        "execution_dir": str(execution_dir),
        "resolved_configuration_path": str(resolved_configuration_path),
        "resolved_configuration": resolved_configuration,
        "runtime_paths": runtime_paths,
        "input_artifacts": input_artifacts,
    }
    if postprocess_admission is not None:
        request['postprocess_admission'] = postprocess_admission
    try:
        with _operation_result_context(worker, request, postprocess_admission) as result:
            runtime.protocol.validate_document("operation-result", result)
            if result["execution_id"] != execution_id:
                raise SchedulerInfrastructureError("Operation result Execution ID mismatch")
            if result["operation"] != execution["operation"]:
                raise SchedulerInfrastructureError("Operation result Operation mismatch")
            declared_types = set(resolved_configuration["produces_artifacts"])
            actual_types = {artifact["artifact_type"] for artifact in result["artifacts"]}
            if not actual_types.issubset(declared_types):
                raise SchedulerInfrastructureError(
                    "Operation worker returned an undeclared Artifact type"
                )
            if result["status"] == "completed" and result["failure_kind"] is None:
                missing = sorted(declared_types - actual_types)
                if missing:
                    raise SchedulerInfrastructureError(
                        "successful Operation omitted declared Artifacts: " + ", ".join(missing)
                    )
            result_reference = _write_scheduler_evidence(
                execution_dir, "operation-result", result
            )
            runtime.finish_execution(
                work_id,
                record_id,
                workspaces_root,
                execution_id,
                result["status"],
                result["failure_kind"],
                result["score"],
                result["text"],
                evidence=[candidate_evidence, result_reference, *result["evidence"]],
                artifacts=result["artifacts"],
            )
    except Exception as exc:  # convert adapter/evaluator faults into an auditable envelope
        if runtime._find_execution(record, execution_id)[1]['status'] in TERMINAL_EXECUTION_STATES:
            raise  # A failed management lease release cannot rewrite committed Feedback.
        with durable_process.host_phase(postprocess_admission, execution_dir/'.state', 'operation-failure'):
            text = f"Operation worker infrastructure failure: {exc}"
            dispatch_evidence = _write_scheduler_evidence(
                execution_dir,
                "dispatch-failure",
                {
                    "schema_version": 1,
                    "execution_id": execution_id,
                    "status": "failed",
                    "failure_kind": "infrastructure_error",
                    "text": text,
                    "created_at": runtime.utc_now(),
                    **({'details': exc.details} if getattr(exc, 'details', None) is not None else {}),
                },
            )
            failure_evidence = [candidate_evidence, dispatch_evidence]
            validation_path = execution_dir / "evidence/evidence-validation.yaml"
            if validation_path.is_file() and not validation_path.is_symlink():
                failure_evidence.append({
                    "id": "runtime-evidence-validation", "path": "evidence/evidence-validation.yaml",
                })
            runtime.finish_execution(
                work_id,
                record_id,
                workspaces_root,
                execution_id,
                "failed",
                "infrastructure_error",
                0,
                text,
                evidence=failure_evidence,
            )


def _success_dependencies(plan: dict[str, Any], operation: str) -> set[str]:
    """Dependencies whose failure blocks dispatch; an `after` edge does not."""
    operations = {node["node_id"]: node["operation"] for node in plan["nodes"]}
    node = next(node for node in plan["nodes"] if node["operation"] == operation)
    after = {edge["upstream"] for edge in dependency_overrides.resolved_edges(plan)
             if edge["downstream"] == operation and edge["condition"] == "after"}
    return {operations[node_id] for node_id in node["depends_on"]} - after


def verified_dependency_skip(record: runtime.RecordContext, execution_id: str) -> dict[str, Any]:
    """Verify a scheduler-owned skip, not an observed downstream environment.

    Reuse the frozen graph, run journal and hash-bound Feedback/Evidence. A
    dependency_failure label or an absent environment alone is not sufficient.
    The returned binding can match the *declared* environment of this unrun
    node against a passing whole-chain reference; it never materializes EDA.
    """
    directory, execution = runtime._find_execution(record, execution_id)
    if (execution["status"] != "completed" or execution["failure_kind"] != "dependency_failure"
            or execution.get("environment_resolution") is not None
            or execution["produces_artifacts"] or execution["consumes_artifacts"]):
        raise SchedulerInfrastructureError("Execution is not an undispatched dependency failure")
    # Worktree exists empty at Execution creation. Do not mistake that for EDA;
    # conversely, cleanup must not make a dispatched worker look like a skip.
    for relative in ("execution-environment.yaml", "evidence/stages.tsv",
                     "evidence/environment-preflight.yaml", ".state/worker-job",
                     ".state/worker-recovery-job", ".state/phases", ".state/worker-initialized.json"):
        path = directory / relative
        if path.exists() or path.is_symlink():
            raise SchedulerInfrastructureError("Dependency skip has environment/worker execution evidence")
    worktree = directory / "worktree"
    if worktree.is_symlink() or worktree.exists() and any(worktree.iterdir()):
        raise SchedulerInfrastructureError("Dependency skip has a materialized worktree")

    run_id = execution["eda_run_id"]
    plan, request = runtime._load_resolved_plan(record, run_id)
    all_events = runtime._event_rows(record.record_dir / 'executions/runs.tsv')
    events = [row for row in all_events if row['eda_run_id'] == run_id]
    producers = {row['execution_id']: row['eda_run_id'] for row in all_events
                 if row['event'] == 'execution-created'}
    created = [row for row in events if row["event"] in runtime.protocol.EXECUTION_BIND_EVENTS]
    ids = {row["operation"]: row["execution_id"] for row in created}
    if len(ids) != len(created) or len(set(ids.values())) != len(ids):
        raise SchedulerInfrastructureError("Ambiguous dependency Execution binding")
    terminal = {row["execution_id"] for row in events if row["event"] in runtime.protocol.EXECUTION_TERMINAL_EVENTS}

    def bound_feedback(operation):
        selected_id = ids[operation]
        selected_dir, selected = runtime._find_execution(record, selected_id)
        identity = {"work_id": record.metadata["work_id"], "record_id": record.record_id,
                    "eda_run_id": producers[selected_id], "operation": operation, "execution_id": selected_id}
        if (any(selected[key] != value for key, value in identity.items())
                or selected_id not in terminal or selected["status"] not in {"completed", "failed"}
                or selected["feedback"] is None):
            raise SchedulerInfrastructureError("Dependency has no bound terminal Execution")
        reference = selected["feedback"]
        path = runtime._owned_output_file(selected_dir, reference["path"], "dependency Feedback")
        if runtime.sha256_file(path) != reference["sha256"]:
            raise SchedulerInfrastructureError("Dependency Feedback hash mismatch")
        feedback = runtime.load_document(path, "operation-feedback")
        expected = {**identity, "instance_id": record.workspace.instance_id,
                    "definition_sha256": record.workspace.definition_sha256,
                    "execution_status": selected["status"], "failure_kind": selected["failure_kind"]}
        if any(feedback[key] != value for key, value in expected.items()):
            raise SchedulerInfrastructureError("Dependency Feedback identity/status mismatch")
        return selected, feedback, {"operation": operation, "execution_id": selected_id,
            "path": str(path.relative_to(record.record_dir)), "sha256": reference["sha256"]}

    operation = execution["operation"]
    if ids.get(operation) != execution_id:
        raise SchedulerInfrastructureError("Dependency skip belongs to another EDA Run")
    _, feedback, reference = bound_feedback(operation)
    if feedback["score"] != 0:
        raise SchedulerInfrastructureError("Dependency skip must retain a zero score")
    evidence = [row for row in feedback["evidence"] if row["id"] == "dependency-failure"]
    if len(evidence) != 1:
        raise SchedulerInfrastructureError("No unique scheduler dependency-failure evidence")
    evidence = evidence[0]
    path = runtime._owned_output_file(directory, evidence["path"], "dependency Evidence")
    if runtime.sha256_file(path) != evidence["sha256"]:
        raise SchedulerInfrastructureError("Dependency Evidence hash mismatch")
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise SchedulerInfrastructureError("Invalid dependency Evidence") from exc
    if (not isinstance(document, dict) or document.get("schema_version") != 1
            or document.get("execution_id") != execution_id or document.get("status") != "failed"
            or document.get("failure_kind") != "dependency_failure"):
        raise SchedulerInfrastructureError("Dependency Evidence identity/status mismatch")
    dependencies = document.get("dependencies")
    if (not isinstance(dependencies, list) or not dependencies
            or any(not isinstance(item, str) for item in dependencies)
            or len(set(dependencies)) != len(dependencies)
            or not set(dependencies) <= _success_dependencies(plan, operation)):
        raise SchedulerInfrastructureError("Dependency skip disagrees with frozen success/artifact gates")
    upstream = []
    for dependency in dependencies:
        selected, _, upstream_reference = bound_feedback(dependency)
        if selected["status"] == "completed" and selected["failure_kind"] is None:
            raise SchedulerInfrastructureError("Dependency skip cites a successful upstream")
        upstream.append(upstream_reference)
    # Other dependencies can fail later in a concurrent run. Require the
    # recorded nonempty subset of failed gates, not equality to all final faults.
    return {"operation": operation, "execution_id": execution_id,
            "resolved_plan_sha256": request["resolved_plan_sha256"],
            "feedback": reference, "evidence_sha256": evidence["sha256"], "upstream_feedback": upstream}


def _complete_dependency_failure(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_id: str,
    dependencies: Sequence[str],
) -> None:
    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    execution_dir, _execution = runtime._find_execution(record, execution_id)
    text = f"{_execution['operation']} was not dispatched because required upstream success/artifact dependency failed: " + ", ".join(
        dependencies
    )
    evidence = _write_scheduler_evidence(
        execution_dir,
        "dependency-failure",
        {
            "schema_version": 1,
            "execution_id": execution_id,
            "status": "failed",
            "failure_kind": "dependency_failure",
            "dependencies": list(dependencies),
            "text": text,
            "created_at": runtime.utc_now(),
        },
    )
    runtime.finish_execution(
        work_id,
        record_id,
        workspaces_root,
        execution_id,
        "completed",
        "dependency_failure",
        0,
        text,
        evidence=[evidence],
        not_dispatched=True,
    )
    environment.cleanup_execution(work_id, record_id, execution_id, workspaces_root)


def _complete_candidate_validation_short_circuit(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    execution_ids: dict[str, str],
    validation: dict[str, Any],
    validation_reference: dict[str, str],
) -> None:
    """Terminalize planned Executions without materializing or invoking any EDA."""

    failure_kind = validation["failure_kind"]
    if failure_kind not in {"candidate_failure", "infrastructure_error"}:
        raise SchedulerInfrastructureError(
            "failed candidate validation has no terminal failure kind"
        )
    for operation, execution_id in execution_ids.items():
        record = runtime.resolve_record(work_id, record_id, workspaces_root)
        execution_dir, _execution = runtime._find_execution(record, execution_id)
        if _execution['status'] in TERMINAL_EXECUTION_STATES:
            continue
        evidence = _write_scheduler_evidence(
            execution_dir,
            "candidate-validation",
            {
                "schema_version": 1,
                "execution_id": execution_id,
                "operation": operation,
                "candidate_state_sha256": record.metadata["candidate_state_sha256"],
                "status": "failed",
                "failure_kind": failure_kind,
                "validation_path": validation_reference["path"],
                "validation_sha256": validation_reference["sha256"],
                "text": validation["text"],
                "checks": validation["checks"],
                "created_at": runtime.utc_now(),
            },
        )
        runtime.finish_execution(
            work_id,
            record_id,
            workspaces_root,
            execution_id,
            "completed" if failure_kind == "candidate_failure" else "failed",
            failure_kind,
            0,
            "EDA Operation was not dispatched because " + validation["text"],
            evidence=[evidence],
            not_dispatched=True,
        )


def _operation_state(
    record: runtime.RecordContext, execution_id: str
) -> dict[str, Any]:
    _path, execution = runtime._find_execution(record, execution_id)
    return execution


def classify_pending_nodes(
    resolved_plan: dict[str, Any],
    pending: set[str],
    execution_states: dict[str, dict[str, Any]],
) -> tuple[list[str], list[tuple[str, list[str]]]]:
    """Classify pending nodes without adding policy edges to the frozen DAG."""

    node_by_operation = {node["operation"]: node for node in resolved_plan["nodes"]}
    operation_by_node = {node["node_id"]: node["operation"] for node in resolved_plan["nodes"]}
    ready: list[str] = []
    dependency_failed: list[tuple[str, list[str]]] = []
    for operation in resolved_plan["eda_scope"]:
        if operation not in pending:
            continue
        dependencies = [
            operation_by_node[node_id]
            for node_id in node_by_operation[operation]["depends_on"]
        ]
        dependency_states = {
            dependency: execution_states[dependency] for dependency in dependencies
        }
        terminal_dependencies = all(
            state["status"] in TERMINAL_EXECUTION_STATES
            for state in dependency_states.values()
        )
        failed_dependencies = [
            dependency
            for dependency, state in dependency_states.items()
            if state["status"] in TERMINAL_EXECUTION_STATES
            and (state["status"] != "completed" or state["failure_kind"] is not None)
            and dependency in _success_dependencies(resolved_plan, operation)
        ]
        if failed_dependencies:
            dependency_failed.append((operation, failed_dependencies))
        elif terminal_dependencies:
            ready.append(operation)
    return ready, dependency_failed


def _aggregate_and_commit(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    eda_run_id: str,
    aggregator: ScopeAggregator,
    postprocess_admission=None,
    *,
    include_candidate_diff=False,
    finalize=None,
):
    """Commit Scope Feedback, keeping result work within one built-in lease.

    Child execution/import/validation faults retain the old infrastructure
    envelope. Commit and host admission/release failures are outside those
    catches: they must propagate, never rewrite committed Feedback as zero.
    For the exact built-in aggregator, the adjacent synchronous publication/
    cleanup (finalize) also runs in that lease and its result is returned;
    otherwise None is returned and the caller finalizes under its own gate.
    """
    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    with durable_process.host_phase(postprocess_admission, record.record_dir/'executions/.state'/eda_run_id, 'scope-input'):
        resolved_plan, request_event = runtime._load_resolved_plan(record, eda_run_id)
        query = runtime._query_eda_run(record, eda_run_id)
        execution_ids = {
            execution["operation"]: execution["execution_id"]
            for execution in query["executions"]
        }
        feedback_rows: list[dict[str, Any]] = []
        has_infrastructure_failure = False
        for operation in request_event["expected_operations"]:
            execution, feedback = _terminal_feedback(record, execution_ids[operation])
            has_infrastructure_failure |= execution["failure_kind"] == "infrastructure_error"
            feedback_rows.append(feedback)
        aggregate_request = {
            "work_id": work_id,
            "record_id": record_id,
            "eda_run_id": eda_run_id,
            "record_dir": str(record.record_dir),
            "resolved_plan_path": str(record.record_dir / request_event["resolved_plan_path"]),
            "resolved_plan": resolved_plan,
            "scope_aggregator": resolved_plan["scope_aggregator"],
            "operation_feedback": feedback_rows,
        }
    if postprocess_admission is not None:
        aggregate_request['postprocess_admission'] = postprocess_admission

    def failed(exc):
        return (
            {
                "schema_version": 1,
                "eda_run_id": eda_run_id,
                "score": 0,
                "text": f"Infrastructure error while aggregating Scope Feedback: {exc}",
            },
            True,
        )

    def validate(result):
        runtime.protocol.validate_document("scope-result", result)
        if result["eda_run_id"] != eda_run_id:
            raise SchedulerInfrastructureError("Scope result EDA Run ID mismatch")
        if has_infrastructure_failure and result["score"] != 0:
            raise SchedulerInfrastructureError(
                "Scope aggregator returned nonzero score after Infrastructure failure"
            )

    def commit(result, aggregate_failed):
        runtime.complete_eda_run(work_id, record_id, workspaces_root, eda_run_id,
            result['score'], result['text'], 'infrastructure_error' if aggregate_failed else None,
            include_candidate_diff=include_candidate_diff)

    if type(aggregator) is ExternalScopeAggregator:
        try:
            # The durable aggregator needs this same pool. Wait for its
            # successful terminal receipt BEFORE requesting the host lease;
            # any outstanding monitor/cleanup reservation remains authoritative.
            job, result_path, selected_post = aggregator._wait_result(aggregate_request)
        except Exception as exc:
            result, aggregate_failed = failed(exc)
        else:
            with durable_process.host_phase(selected_post, job.parent, 'scope-result-commit'):
                try:
                    result = aggregator._import_result(result_path)
                    validate(result)
                except Exception as exc:
                    result, aggregate_failed = failed(exc)
                else:
                    aggregate_failed = False
                # Outside the import/validation catch, including context exit.
                commit(result, aggregate_failed)
                # Same order as feedback-delivery: post slot, then finish()'s
                # finalization.lock. Its errors propagate like before.
                return finalize() if finalize is not None else None
    else:
        # Custom/overridden adapters retain their callable and independent
        # gates. Only the exact built-in is eligible for combined admission.
        call_gate = (nullcontext() if isinstance(aggregator, ExternalScopeAggregator) else
            durable_process.host_phase(postprocess_admission,
                record.record_dir/'executions/.state'/eda_run_id, 'scope-aggregate'))
        with call_gate:
            try:
                result = aggregator(aggregate_request)
            except Exception as exc:
                result, aggregate_failed = failed(exc)
            else:
                aggregate_failed = False
        if not aggregate_failed:
            with durable_process.host_phase(postprocess_admission,
                    record.record_dir/'executions/.state'/eda_run_id, 'scope-result'):
                try:
                    validate(result)
                except Exception as exc:
                    result, aggregate_failed = failed(exc)
    # Durable child failure/custom adapter fallback still commits under a slot.
    with durable_process.host_phase(postprocess_admission,
            record.record_dir/'executions/.state'/eda_run_id, 'scope-commit'):
        commit(result, aggregate_failed)
    return None


def _finish_startup_failure(record, eda_run_id, *, include_candidate_diff, defer_cleanup, postprocess_admission=None):
    """Complete a saved pre-dispatch failure, including interrupted publication."""
    with durable_process.host_phase(postprocess_admission, record.record_dir/'executions/.state'/eda_run_id, 'scope-failure'):
        facts, summary = runtime.load_startup_failure(record, eda_run_id)
        work_id, record_id, root = record.workspace.work_id, record.record_id, record.workspace.workspaces_root
        for execution_id in facts['created_executions'].values():
            _, execution = runtime._find_execution(record, execution_id)
            if execution['status'] == 'queued':
                _fail_queued_infrastructure(work_id, record_id, root, execution_id, facts['text'])
        runtime.complete_eda_run(work_id, record_id, root, eda_run_id, 0, facts['text'],
            'infrastructure_error', include_candidate_diff=include_candidate_diff, startup_failure=summary)
    return scope_finalization.completed_scope(record, eda_run_id, defer_cleanup=defer_cleanup,
                                             postprocess_admission=postprocess_admission)


def _record_startup_failure(record, eda_run_id, deployment_path, phase, exc):
    """Only a caught synchronous pre-dispatch error can create this receipt.

    Environment identity checks run on the failure path, not on every normal
    candidate. They do not copy a worktree, run candidate RTL or rerun reference.
    A failed/unknown environment check cannot inherit a reference certificate.
    """
    runtime.reconcile_eda_run(record, eda_run_id)
    created = runtime.undispatched_executions(record, eda_run_id)
    plan, request = runtime._load_resolved_plan(record, eda_run_id)
    directory = record.record_dir / 'executions/.state' / eda_run_id
    errno = getattr(exc, 'errno', None)
    errno = errno if type(errno) is int else None
    text = f'Infrastructure error before EDA dispatch during {phase}: {type(exc).__name__}'
    if errno is not None:
        text += f'; errno={errno} ({os.strerror(errno)})'
    text += '. No EDA tool was started; no tool measurements are available.'
    document = {'schema_version': 1,
        **{key: record.metadata[key] for key in ('work_id', 'record_id', 'candidate_state_sha256')},
        'eda_run_id': eda_run_id, 'resolved_plan_sha256': request['resolved_plan_sha256'],
        'phase': phase, 'exception_type': type(exc).__name__, 'errno': errno,
        'private_error': str(exc), 'text': text, 'created_at': runtime.utc_now(),
        'created_executions': created,
        'configurations': [{'operation': node['operation'],
            **{key: node['configuration'][key] for key in ('id', 'sha256')}} for node in plan['nodes']],
        'environments': [], 'environment_verification': 'unverified'}
    try:
        for node in plan['nodes']:
            configuration = runtime._resolved_configuration(record, node['configuration'],
                node.get('configuration_origin', 'instance-default'))
            dependency_overrides.verify_configuration(plan, node['operation'], configuration)
            resources = environment.resolve_resources(record, directory, configuration, deployment_path,
                cancel_file=directory / 'cancel.json')
            document['environments'].append(environment.environment_identity(node['operation'], {
                'provider': configuration['provider'], 'tool_environment': resources.tool,
                'prepared_environment': resources.prepared}))
        document['environment_verification'] = 'passed'
    except Exception as verification_error:
        document['verification_error'] = {'exception_type': type(verification_error).__name__,
                                          'private_error': str(verification_error)}
        document['text'] += ' Current environment identity could not be fully verified; no qualified-zero authorization.'
    path = directory / 'startup-failure.json'
    if path.exists() or path.is_symlink():
        raise SchedulerInfrastructureError('Refusing to replace an existing startup failure')
    durable_process.write(path, document)


def _reuse_synthesis(record, run_id, plan, deployment_path):
    """Bind a finalized, identical synthesis dependency; never cache a candidate.

    Standalone synthesis and nodes with control dependencies still execute.
    The original Execution remains the sole owner of feedback and artifacts;
    an append-only binding, not copied reports or a success-shaped Execution,
    records its use by this Run.
    """
    nodes = {node['operation']: node for node in plan['nodes']}
    if ('implementation' not in nodes or nodes['synthesis']['depends_on']):
        return None
    from veriloggym._runtime.durable_runtime import load_dispatch_binding
    _, request = runtime._load_resolved_plan(record, run_id)
    current_dispatch = load_dispatch_binding(record.record_dir, record.metadata, run_id, request['resolved_plan_sha256'])
    if current_dispatch is None:  # Arbitrary in-process callbacks have no portable identity.
        return None
    target = nodes['synthesis']
    configuration = runtime._resolved_configuration(record, target['configuration'],
        target.get('configuration_origin', 'instance-default'))
    def semantic(value):
        return {**{key: item for key, item in value.items() if key not in ('resolved_at', 'source_configuration')},
                'source_configuration': {key: value['source_configuration'][key] for key in ('id', 'sha256')}}
    resources_identity = None
    with runtime.file_lock(record.record_lock):
        events = runtime._event_rows(record.record_dir / 'executions/runs.tsv')
        completed = {row['eda_run_id'] for row in events if row['event'] == 'completed'}
        for row in reversed(events):
            if (row['event'] != 'execution-created' or row['operation'] != 'synthesis'
                    or row['eda_run_id'] == run_id or row['eda_run_id'] not in completed):
                continue
            directory, execution = runtime._find_execution(record, row['execution_id'])
            if execution['eda_run_id'] != row['eda_run_id'] or execution['operation'] != 'synthesis':
                raise SchedulerInfrastructureError('Synthesis disagrees with its producing Run')
            if execution['status'] != 'completed' or execution['failure_kind'] is not None:
                continue
            source_config = runtime.load_document(directory / execution['resolved_configuration_path'], 'resolved-configuration')
            if semantic(source_config) != semantic(configuration):
                continue
            source_plan, source_request = runtime._load_resolved_plan(record, row['eda_run_id'])
            if next(node for node in source_plan['nodes'] if node['operation'] == 'synthesis')['depends_on']:
                continue
            source_dispatch = load_dispatch_binding(record.record_dir, record.metadata,
                row['eda_run_id'], source_request['resolved_plan_sha256'])
            if source_dispatch is None or source_dispatch['worker'] != current_dispatch['worker']:
                continue
            # Only completed retention is stable across the two Runs. A false
            # retained flag alone is not proof of an intentional deletion.
            done = directory / '.state/artifact-finalization-done.json'
            if not done.exists() and not done.is_symlink():
                continue
            runtime._owned_output_file(directory, str(done.relative_to(directory)), 'Synthesis finalization receipt')
            cleanup = durable_process.read(runtime._owned_output_file(directory,
                '.state/artifact-finalization.json', 'Synthesis retention receipt'))
            if (cleanup['execution_id'] != execution['execution_id']
                    or cleanup['configuration_sha256'] != execution['configuration_sha256']
                    or cleanup['produces_artifacts'] != execution['produces_artifacts']
                    or durable_process.read(done) != cleanup['result']):
                raise SchedulerInfrastructureError('Synthesis retention receipt changed')
            commit = durable_process.read(runtime._owned_output_file(directory,
                '.state/terminal-commit.json', 'Synthesis terminal commit'))['execution']
            if (any(commit[key] != execution[key] for key in ('work_id', 'record_id', 'eda_run_id',
                    'execution_id', 'configuration_sha256', 'feedback', 'status', 'failure_kind'))
                    or commit['produces_artifacts'] != [{**artifact, 'retained': True}
                                                       for artifact in execution['produces_artifacts']]):
                raise SchedulerInfrastructureError('Synthesis artifact identity changed after terminal commit')
            removed = False
            for artifact in execution['produces_artifacts']:
                if not artifact['retained']:
                    if ({'path': artifact['path'], 'sha256': artifact['sha256']} not in cleanup['delete']
                            or artifact['artifact_id'] not in cleanup['result']['removed']):
                        raise SchedulerInfrastructureError('Unverified Synthesis artifact deletion')
                    removed = True
                else:
                    path = runtime._owned_output_file(directory, artifact['path'], 'Retained Synthesis artifact')
                    if path.stat().st_size != artifact['size_bytes'] or runtime.sha256_file(path) != artifact['sha256']:
                        raise SchedulerInfrastructureError('Retained Synthesis artifact hash/size mismatch')
            if removed:
                continue
            if {a['artifact_type'] for a in execution['produces_artifacts']} != set(configuration['produces_artifacts']):
                raise SchedulerInfrastructureError('Successful Synthesis has incomplete declared artifacts')
            environment_ref = execution['environment_resolution']
            if environment_ref is None:
                continue
            source_env = runtime.load_document(directory / environment_ref['path'], 'environment-resolution',
                expected_sha256=environment_ref['sha256'])
            if (source_env['execution_id'] != execution['execution_id']
                    or source_env['execution_workspace']['candidate_state_sha256'] != record.metadata['candidate_state_sha256']
                    or source_env['design_snapshot'] != configuration['design_snapshot']):
                raise SchedulerInfrastructureError('Synthesis source/candidate identity mismatch')
            if resources_identity is None:
                resources = environment.resolve_resources(record, record.record_dir / 'executions/.state' / run_id,
                    configuration, deployment_path,
                    cancel_file=record.record_dir / 'executions/.state' / run_id / 'cancel.json')
                resources_identity = environment.environment_identity('synthesis', {
                    'provider': configuration['provider'], 'tool_environment': resources.tool,
                    'prepared_environment': resources.prepared})
            if environment.environment_identity('synthesis', source_env) != resources_identity:
                continue
            _terminal_feedback(record, execution['execution_id'])  # Keep the original verified score/text.
            runtime._append_event(record, runtime._base_event(run_id, 'execution-reused', 'running',
                execution_id=execution['execution_id'], operation='synthesis'))
            return execution['execution_id']
    return None


def run_eda_scope(
    work_id: str,
    record_id: str,
    workspaces_root: Path,
    deployment_path: Path,
    raw_scope: str | None,
    retention_overrides: Sequence[str],
    worker: OperationWorker,
    aggregator: ScopeAggregator,
    *,
    configurations: evaluation_plan.ConfigurationSelection | None = None,
    jobs: int = 1,
    requested_id: str | None = None,
    include_candidate_diff: bool = False,
    dependency_override: dict[str, Any] | None = None,
    defer_cleanup: bool = False,
    resume_id: str | None = None,
    postprocess_admission=None,
    after_commit=None,
) -> dict[str, Any]:
    """after_commit(result), if given, runs only inside the exact built-in
    scope-result-commit lease (already gated); other paths never call it."""
    selected_post = postprocess_policy(worker, aggregator)
    postprocess_admission = durable_process.admission_policy(postprocess_admission)
    if postprocess_admission is None:
        postprocess_admission = selected_post
    elif selected_post is not None and postprocess_admission != selected_post:
        raise SchedulerError('Postprocess budget differs from the frozen adapters')
    if jobs < 1:
        raise SchedulerError("jobs must be a positive integer")
    if type(include_candidate_diff) is not bool:
        raise SchedulerError("include_candidate_diff must be Boolean")
    eda_run_id = resume_id or runtime.request_eda_run(
        work_id,
        record_id,
        workspaces_root,
        raw_scope,
        retention_overrides,
        requested_id,
        configurations,
        dependency_override,
    )
    runtime.require_safe_id('EDA Run ID', eda_run_id)
    record = read_record(workspaces_root, work_id, record_id)
    # One scheduler owns a run, including the pre-Execution boundary. A second
    # caller cannot close a run while its original scheduler is dispatching.
    with runtime.file_lock(record.record_dir / 'executions/.state' / eda_run_id / 'scheduler.lock', blocking=False):
        return _run_requested_scope(work_id, record_id, workspaces_root, deployment_path,
            worker, aggregator, eda_run_id, jobs, include_candidate_diff, defer_cleanup, postprocess_admission,
            after_commit=after_commit)


def _run_requested_scope(work_id, record_id, workspaces_root, deployment_path,
                         worker, aggregator, eda_run_id, jobs, include_candidate_diff, defer_cleanup,
                         postprocess_admission=None, *, after_commit=None):
    record = runtime.resolve_record(work_id, record_id, workspaces_root)
    runtime.reconcile_eda_run(record, eda_run_id)
    resolved_plan, request = runtime._load_resolved_plan(record, eda_run_id)
    query = runtime._query_eda_run(record, eda_run_id)
    if query['status'] in ('failed', 'cancelled'):
        raise SchedulerInfrastructureError('Cannot resume a terminal failed/cancelled EDA Run')
    from veriloggym._runtime.durable_runtime import freeze_dispatch_binding
    freeze_dispatch_binding(record, eda_run_id, request['resolved_plan_sha256'], worker, aggregator, postprocess_admission)
    if query['status'] == 'completed':
        return scope_finalization.completed_scope(record, eda_run_id, defer_cleanup=defer_cleanup,
                                                 postprocess_admission=postprocess_admission)
    if query['status'] == 'queued':
        runtime.start_eda_run(work_id, record_id, workspaces_root, eda_run_id)
    startup_path = record.record_dir / 'executions/.state' / eda_run_id / 'startup-failure.json'
    if startup_path.exists() or startup_path.is_symlink():
        return _finish_startup_failure(record, eda_run_id, include_candidate_diff=include_candidate_diff,
                                      defer_cleanup=defer_cleanup, postprocess_admission=postprocess_admission)
    phase = 'candidate-validation'
    try:
        validation, validation_reference = runtime.validate_sealed_candidate(record, eda_run_id)
        phase = 'execution-create'
        existing = {row['operation']: row['execution_id'] for row in query['executions']}
        # Create other nodes first: if startup fails, no borrowed dependency has
        # yet been admitted. One reuse event is the complete durable binding;
        # resume reads it through the same query as ordinary created nodes.
        operations = sorted(request['expected_operations'], key=lambda operation: operation == 'synthesis')
        execution_ids = {}
        for operation in operations:
            selected = existing.get(operation)
            if selected is None and operation == 'synthesis' and validation['status'] == 'passed':
                phase = 'synthesis-reuse'
                selected = _reuse_synthesis(record, eda_run_id, resolved_plan, deployment_path)
            phase = 'execution-create'
            execution_ids[operation] = selected or runtime.create_execution(
                work_id, record_id, workspaces_root, eda_run_id, operation, None)
    except Exception as exc:
        _record_startup_failure(record, eda_run_id, deployment_path, phase, exc)
        return _finish_startup_failure(record, eda_run_id, include_candidate_diff=include_candidate_diff,
                                      defer_cleanup=defer_cleanup, postprocess_admission=postprocess_admission)
    if validation["status"] != "passed":
        with durable_process.host_phase(postprocess_admission, record.record_dir/'executions/.state'/eda_run_id, 'scope-short-circuit'):
            _complete_candidate_validation_short_circuit(
                work_id,
                record_id,
                workspaces_root,
                execution_ids,
                validation,
                validation_reference,
            )
            runtime.complete_eda_run(
                work_id,
                record_id,
                workspaces_root,
                eda_run_id,
                0,
                validation["text"],
                (
                    "infrastructure_error"
                    if validation["failure_kind"] == "infrastructure_error"
                    else None
                ),
                include_candidate_diff=include_candidate_diff,
            )
        return scope_finalization.completed_scope(record, eda_run_id, defer_cleanup=defer_cleanup,
                                                 postprocess_admission=postprocess_admission)
    node_by_operation = {node["operation"]: node for node in resolved_plan["nodes"]}
    pending = {operation for operation in request['expected_operations']
               if _operation_state(record, execution_ids[operation])['status'] not in TERMINAL_EXECUTION_STATES}
    execution_errors: list[str] = []
    while pending:
        record = runtime.resolve_record(work_id, record_id, workspaces_root)
        execution_states = {
            operation: _operation_state(record, execution_ids[operation])
            for operation in request["expected_operations"]
        }
        ready, dependency_failed = classify_pending_nodes(
            resolved_plan, pending, execution_states
        )

        for operation, failed_dependencies in dependency_failed:
            with durable_process.host_phase(postprocess_admission, record.record_dir/'executions/.state'/eda_run_id, 'dependency-failure'):
                _complete_dependency_failure(
                    work_id,
                    record_id,
                    workspaces_root,
                    execution_ids[operation],
                    failed_dependencies,
                )
            pending.remove(operation)
        if not ready:
            if pending:
                if dependency_failed:
                    # A gate can fail Synthesis and then propagate to its
                    # Implementation consumer without dispatching either tool.
                    continue
                raise SchedulerInfrastructureError(
                    "resolved DAG made no progress; dependency state is inconsistent"
                )
            break

        def dispatch(operation: str) -> None:
            if (record.record_dir / 'executions/.state' / eda_run_id / 'cancel.json').exists():
                execution = _operation_state(record, execution_ids[operation])
                if execution['status'] == 'queued':
                    with durable_process.host_phase(postprocess_admission,
                            record.record_dir/'executions/.state'/eda_run_id, 'operation-cancel'):
                        _fail_queued_infrastructure(work_id, record_id, workspaces_root,
                            execution_ids[operation], 'Infrastructure error: EDA Run cancelled before dispatch')
                    return
            # Preserve the current physical-flow concurrency policy independently
            # of input binding: every Operation consumes its frozen graph.
            guard = (runtime.file_lock(record.record_dir / ".state" / "implementation.lock")
                     if operation == "implementation" else nullcontext())
            with guard:
                inputs = (runtime.bind_execution_inputs(
                    work_id, record_id, workspaces_root, execution_ids[operation])
                    if node_by_operation[operation]["consumes"] else [])
                return _run_operation(work_id, record_id, workspaces_root, deployment_path,
                                      execution_ids[operation], worker, inputs, validation_reference, postprocess_admission)

        with ThreadPoolExecutor(max_workers=min(jobs, len(ready))) as pool:
            futures = {pool.submit(dispatch, operation): operation for operation in ready}
            for future in as_completed(futures):
                operation = futures[future]
                try:
                    future.result()
                except Exception as exc:
                    with durable_process.host_phase(postprocess_admission,
                            record.record_dir/'executions/.state'/eda_run_id, 'dispatch-failure'):
                        execution = _operation_state(
                            runtime.resolve_record(work_id, record_id, workspaces_root),
                            execution_ids[operation],
                        )
                        if execution["status"] == "queued":
                            _fail_queued_infrastructure(
                                work_id, record_id, workspaces_root, execution_ids[operation],
                                f"Scheduler dispatch failed before EDA started: {exc}")
                        elif execution["status"] == "running":
                            runtime.finish_execution(
                                work_id, record_id, workspaces_root, execution_ids[operation],
                                "failed", "infrastructure_error", 0, f"Scheduler dispatch failed: {exc}")
                        else:
                            execution_errors.append(str(exc))
                pending.remove(operation)

    def finalize():
        # Already inside the built-in scope-result-commit lease: ungated finish().
        value = scope_finalization.completed_scope(record, eda_run_id, defer_cleanup=defer_cleanup,
                                                   execution_errors=execution_errors)
        if after_commit is not None:
            after_commit(value)
        return value
    finalized = _aggregate_and_commit(
        work_id, record_id, workspaces_root, eda_run_id, aggregator, postprocess_admission,
        include_candidate_diff=include_candidate_diff, finalize=finalize,
    )
    if finalized is not None:
        return finalized
    return scope_finalization.completed_scope(record, eda_run_id, defer_cleanup=defer_cleanup,
                                   execution_errors=execution_errors, postprocess_admission=postprocess_admission)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_record(command: argparse.ArgumentParser) -> None:
        command.add_argument("work_id")
        command.add_argument("record_id")
        command.add_argument(
            "--workspaces-root", type=Path, default=REPO_ROOT / "workspaces"
        )

    preview = subparsers.add_parser("preview")
    add_record(preview)
    preview.add_argument("--scope")
    preview.add_argument("--dependency-override", type=Path)
    preview.add_argument(
        "--configuration",
        action="append",
        default=[],
        metavar="OPERATION=CONFIGURATION_ID",
    )
    preview.add_argument(
        "--custom-configuration",
        action="append",
        default=[],
        metavar="OPERATION=PATH",
    )

    run = subparsers.add_parser("run")
    add_record(run)
    run.add_argument("--scope")
    run.add_argument("--dependency-override", type=Path)
    run.add_argument(
        "--configuration",
        action="append",
        default=[],
        metavar="OPERATION=CONFIGURATION_ID",
    )
    run.add_argument(
        "--custom-configuration",
        action="append",
        default=[],
        metavar="OPERATION=PATH",
    )
    run.add_argument("--jobs", type=int, default=1)
    run.add_argument("--eda-run-id")
    run.add_argument("--retention", action="append", default=[])
    run.add_argument("--deployment", type=Path, default=DEFAULT_DEPLOYMENT)
    run.add_argument("--operation-worker", type=Path, required=True)
    run.add_argument("--scope-aggregator", type=Path, required=True)
    run.add_argument("--timeout-seconds", type=int)

    query = subparsers.add_parser("query")
    add_record(query)
    query.add_argument("eda_run_id")
    for name in ("recover", "cancel"):
        command = subparsers.add_parser(name)
        add_record(command)
        command.add_argument("eda_run_id")
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    try:
        if arguments.command == "preview":
            result = preview_scope(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.scope,
                evaluation_plan.ConfigurationSelection.from_cli(
                    arguments.configuration, arguments.custom_configuration, repo_root=REPO_ROOT),
                dependency_overrides.read(arguments.dependency_override) if arguments.dependency_override else None,
            )
        elif arguments.command == "query":
            result = runtime.query_eda_run(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.eda_run_id,
            )
        elif arguments.command == "run":
            from veriloggym._runtime import durable_runtime
            result = durable_runtime.run_scope(
                arguments.work_id,
                arguments.record_id,
                arguments.workspaces_root,
                arguments.deployment.resolve(),
                arguments.scope,
                arguments.retention,
                ExternalOperationWorker(
                    arguments.operation_worker, arguments.timeout_seconds
                ),
                ExternalScopeAggregator(
                    arguments.scope_aggregator, arguments.timeout_seconds
                ),
                configurations=evaluation_plan.ConfigurationSelection.from_cli(
                    arguments.configuration, arguments.custom_configuration, repo_root=REPO_ROOT),
                dependency_override=dependency_overrides.read(arguments.dependency_override) if arguments.dependency_override else None,
                jobs=arguments.jobs,
                requested_id=arguments.eda_run_id,
            )
        elif arguments.command in ("recover", "cancel"):
            from veriloggym._runtime import durable_runtime
            handle = dict(work_id=arguments.work_id, record_id=arguments.record_id,
                          workspaces_root=arguments.workspaces_root, eda_run_id=arguments.eda_run_id)
            if arguments.command == "recover":
                result = durable_runtime.recover_scope(**handle)
            else:
                durable_runtime.cancel_scope(**handle)
                result = {"cancellation_requested": True, "eda_run_id": arguments.eda_run_id}
        else:  # pragma: no cover
            raise AssertionError(arguments.command)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    except (
        SchedulerError,
        runtime.RuntimeProtocolError,
        environment.EnvironmentRuntimeError,
        dependency_overrides.DependencyError,
        OSError,
    ) as exc:
        print(f"EDA scheduler error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    # The durable adapter imports this module by name. Use the same class
    # identities when invoked as a script, not duplicate __main__ adapters.
    from veriloggym._runtime.eda_scheduler import main as scheduler_main
    raise SystemExit(scheduler_main())
