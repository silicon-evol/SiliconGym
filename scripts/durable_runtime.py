#!/usr/bin/env python3
"""Detached local EDA owner and explicit recovery of the SAME frozen EDA Run.

Not a model/optimizer supervisor and not a remote transport. Private deployment
locators live under executions/.state; public identity remains Record/EDA Run/
Execution. In-process callbacks are intentionally not serialized as code.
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
from pathlib import Path
import subprocess
import threading
import time

from veriloggym._runtime import durable_process as process
from veriloggym._runtime import eda_scheduler as scheduler
from veriloggym._runtime import protocol_runtime as runtime
from veriloggym._runtime import scope_finalization
from veriloggym._runtime.record_store import read_record


def control_dir(work_id, record_id, workspaces_root, eda_run_id):
    runtime.require_safe_id('EDA Run ID', eda_run_id)
    record = read_record(Path(workspaces_root), work_id, record_id)
    return record.record_dir / 'executions/.state' / eda_run_id


def load_dispatch_binding(record_dir, record, run_id, plan_sha256):
    """Project the actual frozen dispatch, without launching/recovering an owner.

    Historical/direct scheduler runs may have no owner request. That absence is
    not evidence of a custom timeout passing. Paths/deployment credentials are
    deliberately excluded from the public, portable Qualification key.
    """
    runtime.require_safe_id('EDA Run ID', run_id)
    directory = Path(record_dir) / 'executions/.state' / run_id
    paths = [directory / name for name in ('owner-request.json', 'dispatch.json')]
    paths = [path for path in paths if path.exists() or path.is_symlink()]
    if not paths:
        return None
    if len(paths) != 1:
        raise scheduler.SchedulerInfrastructureError('Ambiguous dispatch evidence')
    path = paths[0]
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 2 * 1024 * 1024:
        raise scheduler.SchedulerInfrastructureError('Invalid dispatch request file')
    envelope = process.read(path)
    request = envelope['request']
    if envelope['sha256'] != runtime.sha256_bytes(process.encode(request)):
        raise scheduler.SchedulerInfrastructureError('Dispatch request hash mismatch')
    expected = {key: record[key] for key in ('work_id', 'record_id', 'candidate_state_sha256')}
    expected.update(eda_run_id=run_id, plan_sha256=plan_sha256)
    if any(request.get(key) != value for key, value in expected.items()):
        raise scheduler.SchedulerInfrastructureError('Dispatch request identity mismatch')
    binding = (request['dispatch'] if path.name == 'dispatch.json' else
               {key: {'sha256': request[key]['sha256'], 'timeout_seconds': request[key]['timeout']}
                for key in ('worker', 'aggregator')})
    _validate_dispatch_binding(binding)
    return binding


def _validate_dispatch_binding(binding):
    validator = runtime.protocol._schema_validator('qualification-result').evolve(
        schema={'$ref': 'https://veriloggym.org/protocol/schemas/common.schema.json#/$defs/dispatchIdentity'}
    )
    if not validator.is_valid(binding):
        raise scheduler.SchedulerInfrastructureError('Invalid dispatch identity or outer timeout')


def freeze_dispatch_binding(record, run_id, plan_sha256, worker, aggregator, postprocess_admission=None):
    """Direct CLI runs also freeze adapters/budgets before any tool starts.

    Durable runs already own this information in owner-request.json; they do
    not create a duplicate. In-process callbacks have no portable proof.
    """
    directory = record.record_dir / 'executions/.state' / run_id
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    with process.lock(directory / 'dispatch.lock'):
        existing = load_dispatch_binding(record.record_dir, record.metadata, run_id, plan_sha256)
        external = (isinstance(worker, scheduler.ExternalOperationWorker)
                    and isinstance(aggregator, scheduler.ExternalScopeAggregator))
        # Management paths stay private, outside portable Qualification identity.
        call = directory / 'call.json'
        if call.exists() and process.read(call)['options'].get('postprocess_admission') != postprocess_admission:
            raise scheduler.SchedulerInfrastructureError('Postprocess budget changed after EDA call binding')
        owner = directory / 'owner-request.json'
        if owner.exists():
            if process.read(owner)['request']['options'].get('postprocess_admission') != postprocess_admission:
                raise scheduler.SchedulerInfrastructureError('Postprocess budget changed during recovery')
        elif existing is not None:
            if process.read(directory / 'dispatch.json')['request'].get('postprocess_admission') != postprocess_admission:
                raise scheduler.SchedulerInfrastructureError('Postprocess budget changed during recovery')
        elif not external:
            policy = directory / 'callback-postprocess.json'
            if policy.exists():
                if process.read(policy)['postprocess_admission'] != postprocess_admission:
                    raise scheduler.SchedulerInfrastructureError('Postprocess budget changed during recovery')
            elif not call.exists():
                # Direct trusted callbacks have no external dispatch identity.
                # Freeze null as well, without creating any admission root.
                process.write(policy, dict(postprocess_admission=postprocess_admission))
        if not external:
            if existing is not None:
                raise scheduler.SchedulerInfrastructureError('Cannot replace frozen external dispatch with callbacks')
            return
        binding = {key: {'sha256': runtime.sha256_file(adapter.command), 'timeout_seconds': adapter.timeout_seconds}
                   for key, adapter in (('worker', worker), ('aggregator', aggregator))}
        _validate_dispatch_binding(binding)
        if existing is not None:
            if binding != existing:
                raise scheduler.SchedulerInfrastructureError('Dispatch adapters/watchdogs changed during recovery')
            return
        request = {key: record.metadata[key] for key in ('work_id', 'record_id', 'candidate_state_sha256')}
        request.update(eda_run_id=run_id, plan_sha256=plan_sha256, dispatch=binding,
                       postprocess_admission=postprocess_admission)
        process.write(directory / 'dispatch.json',
                      {'request': request, 'sha256': runtime.sha256_bytes(process.encode(request))})


def _validate(directory):
    envelope = process.read(directory / 'owner-request.json')
    request = envelope['request']
    if envelope['sha256'] != runtime.sha256_bytes(process.encode(request)):
        raise scheduler.SchedulerInfrastructureError('Owner request hash mismatch')
    runtime.require_safe_id('EDA Run ID', request['eda_run_id'])
    record = runtime.resolve_record(request['work_id'], request['record_id'], Path(request['workspaces_root']))
    actual = record.record_dir / 'executions/.state' / request['eda_run_id']
    if actual.resolve() != directory.resolve():
        raise scheduler.SchedulerInfrastructureError('Owner request directory mismatch')
    if runtime.verify_candidate(record) != request['candidate_state_sha256']:
        raise scheduler.SchedulerInfrastructureError('Owner candidate identity changed')
    _, event = runtime._load_resolved_plan(record, request['eda_run_id'])
    if event['resolved_plan_sha256'] != request['plan_sha256']:
        raise scheduler.SchedulerInfrastructureError('Owner frozen Plan changed')
    if runtime._run_events(record, request['eda_run_id'])[-1]['event'] != 'completed':
        for name in ('worker', 'aggregator'):
            if runtime.sha256_file(Path(request[name]['path'])) != request[name]['sha256']:
                raise scheduler.SchedulerInfrastructureError(f'Owner {name} changed after dispatch')
    if runtime.sha256_file(directory / 'deployment.yaml') != request['deployment_sha256']:
        raise scheduler.SchedulerInfrastructureError('Owner deployment snapshot changed')
    return request, record


def submit_scope(work_id, record_id, workspaces_root, deployment_path, raw_scope,
                 retention_overrides, worker, aggregator, **options):
    handle, _ = _submit_scope(work_id, record_id, workspaces_root, deployment_path, raw_scope,
                              retention_overrides, worker, aggregator, **options)
    return handle


def _submit_scope(work_id, record_id, workspaces_root, deployment_path, raw_scope,
                  retention_overrides, worker, aggregator, **options):
    if not isinstance(worker, scheduler.ExternalOperationWorker) or not isinstance(aggregator, scheduler.ExternalScopeAggregator):
        raise scheduler.SchedulerError('Durable execution requires executable adapters, not in-process callbacks')
    selected_post = scheduler.postprocess_policy(worker, aggregator)
    if options.get('postprocess_admission', selected_post) != selected_post:
        raise scheduler.SchedulerError('Postprocess budget differs from the frozen adapters')
    if selected_post is not None:
        options['postprocess_admission'] = selected_post
    workspaces_root = Path(workspaces_root).resolve()
    eda_run_id = runtime.request_eda_run(work_id, record_id, workspaces_root, raw_scope,
        retention_overrides, options.pop('requested_id', None), options.pop('configurations', None),
        options.pop('dependency_override', None))
    # request_eda_run checked current definitions/candidate under record_lock.
    # Read that stored identity to publish the owner request; ensure_owner
    # revalidates every frozen binding before it can launch another process.
    record = read_record(workspaces_root, work_id, record_id)
    directory = record.record_dir / 'executions/.state' / eda_run_id
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    deployment = Path(deployment_path).read_bytes()
    binding = runtime.checked_path(record.record_dir,
        f'executions/.state/{eda_run_id}/call.json', regular=False)
    if binding.exists():
        bound_options = process.read(binding)['options']
        if bound_options['deployment_sha256'] != runtime.sha256_bytes(deployment):
            raise scheduler.SchedulerInfrastructureError('Deployment changed after EDA call binding')
        if bound_options.get('postprocess_admission') != options.get('postprocess_admission'):
            raise scheduler.SchedulerInfrastructureError('Postprocess budget changed after EDA call binding')
    runtime.atomic_write_bytes(directory / 'deployment.yaml', deployment, mode=0o600)
    _, event = runtime._load_resolved_plan(record, eda_run_id)
    request = {'schema_version': 1, 'work_id': work_id, 'record_id': record_id,
        'workspaces_root': str(workspaces_root), 'eda_run_id': eda_run_id,
        'candidate_state_sha256': record.metadata['candidate_state_sha256'],
        'plan_sha256': event['resolved_plan_sha256'], 'deployment_sha256': runtime.sha256_bytes(deployment),
        'worker': {'path': str(worker.command), 'sha256': runtime.sha256_file(worker.command), 'timeout': worker.timeout_seconds,
                   'admission': worker.admission},
        'aggregator': {'path': str(aggregator.command), 'sha256': runtime.sha256_file(aggregator.command), 'timeout': aggregator.timeout_seconds},
        'options': options, 'created_at': runtime.utc_now()}
    process.write(directory / 'owner-request.json', {'request': request, 'sha256': runtime.sha256_bytes(process.encode(request))})
    handle = {'work_id': work_id, 'record_id': record_id, 'eda_run_id': eda_run_id}
    ensure_owner(directory)
    return handle, directory


def status(directory):
    request, record = _validate(directory)
    query = runtime._query_eda_run(record, request['eda_run_id'])
    if (directory / 'owner-result.json').exists():
        completed = process.read(directory / 'owner-result.json')
        pending = query['status'] == 'completed' and _needs_finalization(request, completed)
        return {'state': 'recoverable' if pending else ('completed' if completed['ok'] else 'failed'),
                'query': query, 'owner_alive': False, 'result': completed}
    identity = process.read(directory / 'owner.json') if (directory / 'owner.json').exists() else None
    running = process.alive(identity)
    return {'state': 'running' if running else 'recoverable', 'query': query, 'owner_alive': running,
            'owner': identity, 'heartbeat': process.read(directory / 'heartbeat.json') if (directory / 'heartbeat.json').exists() else None}


def _owner_alive(directory):
    # A launch receipt covers cold startup before owner.json is published.
    # Existence is insufficient: check boot ID, PID and process start time.
    return any(path.exists() and process.alive(process.read(path))
               for path in (directory / 'owner.json', directory / 'owner-launch.json'))


def ensure_owner(directory):
    _validate(directory)
    with process.lock(directory / 'launch.lock'):
        if (directory / 'owner-result.json').exists():
            return
        if _owner_alive(directory):
            return
        from veriloggym._runtime import host_process
        identity = host_process.launch('owner', directory)
        process.write(directory / 'owner-launch.json', identity)


def wait_scope(handle, workspaces_root):
    directory = control_dir(**handle, workspaces_root=workspaces_root)
    # Validation/hashing happens once on connection, not on every poll.
    _validate(directory)
    return _wait_connected_scope(handle, workspaces_root, directory)


def _wait_connected_scope(handle, workspaces_root, directory):
    while not (directory / 'owner-result.json').exists():
        if not _owner_alive(directory):
            ensure_owner(directory)
        # The launch may not have acquired this lock yet. Its live receipt
        # avoids repeating validation; a lost owner takes the recovery path.
        with process.lock(directory / 'owner.lock'):
            pass
        if not (directory / 'owner-result.json').exists():
            time.sleep(.2)
    return _connected_result(handle, workspaces_root, directory)


def poll_scope(handle, workspaces_root):
    """Claim a terminal owner receipt without launching, waiting or repairing.

    No result is trusted from the in-memory connection. Independent callers and
    the synchronous waiter share the same fresh terminal identity checks.
    """
    directory = control_dir(**handle, workspaces_root=workspaces_root)
    return _connected_result(handle, workspaces_root, directory)


def execution_released(record, eda_run_id, expected_operations):
    """Conservative scheduling hint after ALL frozen Operations leave runners.

    A runner's durable receipt follows child exit and resource cleanup, including
    the Pool borrow context. Planned/dependency-blocked Operations cannot be
    omitted. This releases management capacity, not an EDA lease or a result.
    """
    # expected_operations came from the freshly validated frozen Plan at
    # connection. Poll only the existing append-only Run/phase receipts, not
    # the full definition/Plan/Execution trees. Terminal claims stay fresh.
    rows = runtime._run_events(record, eda_run_id)
    if tuple(rows[0]['expected_operations']) != expected_operations:
        raise scheduler.SchedulerInfrastructureError('Connected Scope operations changed')
    created = {row['operation']: row for row in rows if row['event'] in runtime.protocol.EXECUTION_BIND_EVENTS}
    if any(operation not in created for operation in expected_operations):
        return False
    terminal = {row['execution_id'] for row in rows if row['event'] in runtime.protocol.EXECUTION_TERMINAL_EVENTS}
    for operation in expected_operations:
        execution = created[operation]
        if execution['execution_id'] in terminal or execution['event'] == 'execution-reused':
            continue
        directory = record.record_dir / 'executions' / operation / execution['execution_id'] / '.state/phases/runner'
        if not process.resources_settled(directory):
            return False
        receipt = process.status(directory)  # Check the original request/receipt binding.
        if receipt['status'] in ('queued', 'running', 'orphaned'):
            return False
    return bool(expected_operations)


def _connected_result(handle, workspaces_root, directory):
    if not (directory / 'owner-result.json').exists():
        return None
    request, record = _validate(directory)
    if (any(request[key] != handle[key] for key in ('work_id', 'record_id', 'eda_run_id'))
            or Path(request['workspaces_root']).resolve() != Path(workspaces_root).resolve()):
        raise scheduler.SchedulerInfrastructureError('Owner result differs from its connected handle')
    return _read_result(directory, record)


def _read_result(directory, record):
    result = process.read(directory / 'owner-result.json')
    if not result['ok']:
        raise scheduler.SchedulerInfrastructureError(result['error'])
    feedback = record.record_dir / result['result']['feedback_path']
    if runtime.sha256_file(feedback) != result['feedback_sha256']:
        raise scheduler.SchedulerInfrastructureError('Recovered Scope Feedback hash mismatch')
    return result['result']


def run_scope(*args, **kwargs):
    handle, directory = _submit_scope(*args, **kwargs)
    # ensure_owner just validated this connection. Independent wait/recovery
    # retains its own starting validation, and every return validates afresh.
    return _wait_connected_scope(handle, args[2], directory)


def recover_scope(work_id, record_id, workspaces_root, eda_run_id):
    handle = {'work_id': work_id, 'record_id': record_id, 'eda_run_id': eda_run_id}
    directory = control_dir(**handle, workspaces_root=workspaces_root)
    if (directory / 'owner-result.json').exists():
        # A terminal receipt ends the EDA attempt, not necessarily publication
        # or cleanup. Serialize retries with the same owner lock; no new EDA.
        owner(directory, blocking=True)
    else:
        ensure_owner(directory)
    return wait_scope(handle, workspaces_root)


def cancel_scope(work_id, record_id, workspaces_root, eda_run_id):
    directory = control_dir(work_id, record_id, workspaces_root, eda_run_id)
    request, record = _validate(directory)
    process.write(directory / 'cancel.json', {'requested_at': runtime.utc_now()})
    for path in (record.record_dir / 'executions').glob('*/*/.state/worker-job/request.json'):
        execution = runtime.load_document(path.parents[2] / 'execution.yaml', 'execution')
        if execution['eda_run_id'] == request['eda_run_id'] and execution['status'] not in ('completed', 'failed', 'cancelled'):
            process.cancel(path.parent)
    ensure_owner(directory)


def _needs_finalization(request, receipt):
    if not receipt['ok']:
        return True
    options = request['options']
    return receipt['result']['cleanup_deferred'] and (
        not options.get('defer_cleanup') or options.get('public_feedback') is not None)


def owner(directory, *, blocking=False):
    with process.lock(directory / 'owner.lock', blocking=blocking):
        request, record = _validate(directory)
        completed = runtime._run_events(record, request['eda_run_id'])[-1]['event'] == 'completed'
        receipt = process.read(directory / 'owner-result.json') if (directory / 'owner-result.json').exists() else None
        if receipt is not None and (not completed or not _needs_finalization(request, receipt)):
            return
        identity = process.process_identity(os.getpid())
        process.write(directory / 'owner.json', identity)
        stop = threading.Event()

        def heartbeat():
            while not stop.is_set():
                process.write(directory / 'heartbeat.json', {'owner': identity, 'observed_at': runtime.utc_now()})
                stop.wait(2)

        thread = threading.Thread(target=heartbeat, daemon=True)
        thread.start()
        try:
            options = dict(request['options'])
            publication = options.pop('public_feedback', None)
            defer_cleanup = options.pop('defer_cleanup', False)
            postprocess = options.get('postprocess_admission')
            finalize = publication is not None or not defer_cleanup
            finished = []
            def after_commit(value):
                # Inside the built-in scope-result-commit lease, like feedback-delivery.
                scope_finalization.finish(record, value, publication=publication)
                finished.append(True)
            if completed:
                result = (_read_result(directory, record) if receipt is not None and receipt['ok'] else
                          scope_finalization.completed_scope(record, request['eda_run_id'], defer_cleanup=True))
            else:
                result = scheduler.run_eda_scope(request['work_id'], request['record_id'], Path(request['workspaces_root']),
                    directory / 'deployment.yaml', None, [],
                    scheduler.ExternalOperationWorker(Path(request['worker']['path']), request['worker']['timeout'],
                        admission=request['worker'].get('admission'), postprocess_admission=postprocess),
                    scheduler.ExternalScopeAggregator(Path(request['aggregator']['path']), request['aggregator']['timeout'],
                        postprocess_admission=postprocess),
                    resume_id=request['eda_run_id'], defer_cleanup=True,
                    after_commit=after_commit if finalize else None, **options)
            if finalize and not finished:
                scope_finalization.finish(record, result, publication=publication, postprocess_admission=postprocess)
            process.write(directory / 'owner-result.json', {'ok': True, 'result': result,
                'feedback_sha256': runtime.sha256_file(record.record_dir / result['feedback_path']), 'finished_at': runtime.utc_now()})
        except Exception as exc:
            process.write(directory / 'owner-result.json', {'ok': False,
                'error': f'{type(exc).__name__}: {exc}', 'finished_at': runtime.utc_now()})
        finally:
            stop.set()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('owner', 'query', 'recover', 'cancel'))
    parser.add_argument('directory', type=Path)
    args = parser.parse_args()
    if args.command == 'owner':
        try:
            owner(args.directory)
        except BlockingIOError:
            pass
    elif args.command == 'query':
        print(json.dumps(status(args.directory)))
    else:
        request, _ = _validate(args.directory)
        handle = {key: request[key] for key in ('work_id', 'record_id', 'workspaces_root', 'eda_run_id')}
        if args.command == 'cancel':
            cancel_scope(**handle)
        else:
            print(json.dumps(recover_scope(**handle)))


if __name__ == '__main__':
    main()
