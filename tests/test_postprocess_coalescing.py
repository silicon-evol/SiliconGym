"""CPU-only result-admission regression tests; no EDA/model/qualification.

The small scheduler fixtures use real document validators and host admissions,
with lifecycle commits replaced by observable local writes. The subprocess
fixtures additionally exercise the original durable allocator and receipts.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import copy
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

from veriloggym._runtime import durable_process as process, eda_scheduler as scheduler


def operation_result(**changes):
    value = dict(schema_version=1, execution_id='execution-one', operation='rtl-simulation',
        status='completed', failure_kind=None, score=1, text='CPU fixture result',
        evidence=[], artifacts=[dict(artifact_id='report', artifact_type='report',
                                    path='artifacts/report.txt', retention_key='keep-report')])
    return {**value, **changes}


def scope_result(**changes):
    return {**dict(schema_version=1, eda_run_id='run-one', score=1,
                   text='CPU fixture aggregate'), **changes}


def wait_until(predicate, seconds=10):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(.02)
    raise AssertionError('CPU fixture condition did not become true')


class PostprocessCoalescingTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='vg-result-coalescing-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.record_dir = self.root/'record'
        self.execution_dir = self.record_dir/'executions/rtl-simulation/execution-one'
        (self.execution_dir/'.state').mkdir(parents=True)
        self.configuration = dict(environment={}, produces_artifacts=['report'])
        self.configuration_path = self.execution_dir/'configuration.json'
        self.execution = dict(status='running', eda_run_id='run-one',
                              operation='rtl-simulation', resolved_configuration_path='configuration.json')
        workspace = SimpleNamespace(work_dir=self.root/'work',
            instance_dir=self.root/'design/subdesign/tasks/task/instances/reference',
            task_dir=self.root/'task')
        self.record = SimpleNamespace(record_dir=self.record_dir, workspace=workspace,
                                      metadata={'candidate_state_sha256': 'a'*64})
        self.paths = dict(source_dir=str(self.root), runtime_dir=str(self.root),
            prepared_exports={}, container_image_id=None,
            runtime_environment={k: str(self.root) for k in
                ('HOME', 'XDG_CACHE_HOME', 'XDG_CONFIG_HOME', 'TMPDIR', 'CACHE_ROOT', 'BUILD_ROOT')})
        self.policy = dict(directory=str(self.root/'post-slots'), slots=1)
        self.operation_document = operation_result()
        self.scope_document = scope_result()
        self.child_error = None
        self.child_calls = []
        self.evidence = []
        self.phases = []
        self.active_phases = []
        self.entry_fault = self.release_fault = self.commit_fault = None
        self.operation_commits = []
        self.scope_commits = []
        self.operation_commit_path = self.root/'committed-operation.json'
        self.scope_commit_path = self.root/'committed-scope.json'
        self.has_infrastructure_failure = False
        self.real_host_phase = process.host_phase
        self.real_load_document = scheduler.runtime.load_document
        patches = (
            mock.patch.object(process, 'run', side_effect=self.child_run),
            mock.patch.object(process, 'host_phase', side_effect=self.phase),
            mock.patch.object(scheduler.runtime, 'resolve_record', return_value=self.record),
            mock.patch.object(scheduler.runtime, '_find_execution',
                              side_effect=lambda *_: (self.execution_dir, self.execution)),
            mock.patch.object(scheduler.runtime, 'load_document', side_effect=self.load_document),
            mock.patch.object(scheduler.environment, 'runtime_paths', return_value=self.paths),
            mock.patch.object(scheduler, 'prepare_execution'),
            mock.patch.object(scheduler.runtime, 'start_execution',
                              side_effect=lambda *_: self.execution.update(status='running')),
            mock.patch.object(scheduler, '_write_scheduler_evidence', side_effect=self.write_evidence),
            mock.patch.object(scheduler.runtime, 'finish_execution', side_effect=self.finish_operation),
            mock.patch.object(scheduler.runtime, '_load_resolved_plan', return_value=(
                {'scope_aggregator': {'fixture': True}},
                {'expected_operations': ['rtl-simulation'], 'resolved_plan_path': 'plan.yaml'})),
            mock.patch.object(scheduler.runtime, '_query_eda_run', return_value={
                'executions': [{'operation': 'rtl-simulation', 'execution_id': 'execution-one'}]}),
            mock.patch.object(scheduler, '_terminal_feedback', side_effect=lambda *_: (
                {'failure_kind': 'infrastructure_error' if self.has_infrastructure_failure else None},
                {'score': 0 if self.has_infrastructure_failure else 1})),
            mock.patch.object(scheduler.runtime, 'complete_eda_run', side_effect=self.finish_scope),
        )
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def worker(self, cls=scheduler.ExternalOperationWorker, policy=None):
        return cls(Path(sys.executable), postprocess_admission=policy or self.policy)

    def aggregator(self, cls=scheduler.ExternalScopeAggregator, policy=None):
        return cls(Path(sys.executable), postprocess_admission=policy or self.policy)

    def load_document(self, path, kind):
        if kind == 'resolved-configuration':
            return copy.deepcopy(self.configuration)
        return self.real_load_document(path, kind)

    def write_evidence(self, directory, name, value):
        self.evidence.append((name, copy.deepcopy(value)))
        return dict(id=name, path=f'evidence/{name}.yaml')

    @contextmanager
    def phase(self, policy, directory, phase, **kwargs):
        self.phases.append((phase, copy.deepcopy(policy)))
        if phase == self.entry_fault:
            raise OSError('injected host phase entry fault')
        with self.real_host_phase(policy, directory, phase, **kwargs):
            self.active_phases.append(phase)
            try:
                yield
            finally:
                self.active_phases.pop()
        if phase == self.release_fault:
            raise OSError('injected host phase release fault')

    def child_run(self, job, command, **kwargs):
        # A parent result lease must not already be held while waiting for
        # either original child. Its own admission remains independent.
        self.assertEqual(self.active_phases, [])
        self.child_calls.append((Path(job), kwargs))
        if self.child_error:
            raise self.child_error
        operation = Path(job).name == 'worker-job'
        value = self.operation_document if operation else self.scope_document
        output, = kwargs['outputs']
        output.parent.mkdir(parents=True, exist_ok=True)
        if value is not None:
            output.write_text(value if isinstance(value, str) else json.dumps(value))
        return dict(status='exited', exit_code=0, text='CPU fixture child receipt')

    def finish_operation(self, *args, **kwargs):
        self.assertTrue(self.active_phases)
        if self.commit_fault == 'operation-before':
            self.commit_fault = None
            raise OSError('injected precommit fault')
        value = dict(status=args[4], failure_kind=args[5], score=args[6], text=args[7])
        self.operation_commits.append(value)
        self.execution['status'] = args[4]
        self.operation_commit_path.write_text(json.dumps(value))
        if self.commit_fault == 'operation-after':
            raise OSError('injected committed operation fault')

    def finish_scope(self, *args, **kwargs):
        self.assertTrue(self.active_phases)
        if self.commit_fault == 'scope-before':
            raise OSError('injected precommit fault')
        value = dict(score=args[4], text=args[5], failure_kind=args[6], **kwargs)
        self.scope_commits.append(value)
        self.scope_commit_path.write_text(json.dumps(value))
        if self.commit_fault == 'scope-after':
            raise OSError('injected committed scope fault')

    def run_operation(self, worker=None):
        worker = worker or self.worker()
        if not isinstance(worker, scheduler.ExternalOperationWorker):
            self.execution['status'] = 'queued'
        scheduler._run_operation('work', 'record', self.root, self.root/'deployment',
            'execution-one', worker, [],
            dict(path='candidate.yaml', sha256='b'*64), self.policy)

    def run_scope(self, aggregator=None):
        scheduler._aggregate_and_commit('work', 'record', self.root, 'run-one',
            aggregator or self.aggregator(), self.policy, include_candidate_diff=True)

    def phase_names(self):
        return [phase for phase, _ in self.phases]

    def operation_request(self):
        return dict(work_id='work', record_id='record', eda_run_id='run-one',
            execution_id='execution-one', operation='rtl-simulation', repo_root=str(scheduler.REPO_ROOT),
            work_dir=str(self.root), record_dir=str(self.record_dir), design_dir=str(self.root),
            subdesign_dir=str(self.root), task_dir=str(self.root), instance_dir=str(self.root),
            execution_dir=str(self.execution_dir), resolved_configuration_path=str(self.configuration_path),
            resolved_configuration=self.configuration, runtime_paths=self.paths, input_artifacts=[],
            postprocess_admission=self.policy)

    def aggregate_request(self):
        return dict(work_id='work', record_id='record', eda_run_id='run-one',
            record_dir=str(self.record_dir), resolved_plan_path=str(self.root/'plan.yaml'),
            scope_aggregator={}, operation_feedback=[], postprocess_admission=self.policy)

    def test_builtin_operation_import_validation_and_commit_use_one_lease(self):
        self.run_operation()
        self.assertEqual(self.phase_names(), ['operation-result-commit'])
        self.assertEqual(len(self.operation_commits), 1)
        self.assertEqual(self.operation_commits[0]['score'], 1)
        self.assertEqual([name for name, _ in self.evidence], ['candidate-validation', 'operation-result'])
        self.assertTrue(process.read(self.root/'post-slots/slot-0.json')['released'])
        with process.lock(self.root/'post-slots/slot-0.lock', blocking=False):
            pass  # The pure host lease's flock was dropped.

    def test_builtin_scope_import_validation_and_commit_use_one_lease(self):
        self.run_scope()
        self.assertEqual(self.phase_names(), ['scope-input', 'scope-result-commit'])
        self.assertEqual(len(self.scope_commits), 1)
        self.assertEqual(self.scope_commits[0], dict(score=1, text='CPU fixture aggregate',
            failure_kind=None, include_candidate_diff=True))

    def test_builtin_scope_finalization_runs_inside_the_result_commit_lease(self):
        seen = []
        def finalize():
            seen.append((list(self.active_phases), len(self.scope_commits)))
            return {'eda_run_id': 'run-one', 'finalized': True}
        value = scheduler._aggregate_and_commit('work', 'record', self.root, 'run-one', self.aggregator(),
            self.policy, include_candidate_diff=True, finalize=finalize)
        self.assertEqual(value, {'eda_run_id': 'run-one', 'finalized': True})
        self.assertEqual(self.phase_names(), ['scope-input', 'scope-result-commit'])
        self.assertEqual(seen, [(['scope-result-commit'], 1)])  # After the commit, same lease.

    def test_custom_scope_adapters_leave_finalization_to_their_own_gate(self):
        class Aggregator(scheduler.ExternalScopeAggregator):
            def __call__(self, request):
                return super().__call__(request)
        finalize = mock.Mock()
        for aggregator in (self.aggregator(Aggregator), mock.Mock(return_value=self.scope_document)):
            self.assertIsNone(scheduler._aggregate_and_commit('work', 'record', self.root, 'run-one',
                aggregator, self.policy, finalize=finalize))
        finalize.assert_not_called()
        self.assertEqual(len(self.scope_commits), 2)

    def test_finalization_error_propagates_after_committed_feedback(self):
        def finalize():
            raise OSError('injected finalization fault')
        with self.assertRaisesRegex(OSError, 'injected finalization fault'):
            scheduler._aggregate_and_commit('work', 'record', self.root, 'run-one', self.aggregator(),
                self.policy, finalize=finalize)
        self.assertEqual(len(self.scope_commits), 1)
        self.assertEqual(self.scope_commits[0]['score'], 1)
        self.assertEqual(self.active_phases, [])

    def test_public_call_contracts_still_return_dictionaries_under_import_gates(self):
        self.assertEqual(self.worker()(self.operation_request()), self.operation_document)
        self.assertEqual(self.aggregator()(self.aggregate_request()), self.scope_document)
        self.assertEqual(self.phase_names(), ['worker-import', 'aggregator-import'])
        self.assertEqual(self.operation_commits + self.scope_commits, [])

    def test_request_bound_policy_wins_for_both_children_and_combined_results(self):
        old_policy = dict(directory=str(self.root/'old-pool'), slots=2)
        self.run_operation(self.worker(policy=old_policy))
        self.run_scope(self.aggregator(policy=old_policy))
        self.assertTrue(all(selected == self.policy for _, selected in self.phases))
        self.assertEqual(json.loads(self.child_calls[0][1]['environment']['VG_POSTPROCESS_ADMISSION_JSON']),
                         self.policy)
        self.assertEqual(self.child_calls[1][1]['admission'], self.policy)
        self.assertFalse((self.root/'old-pool').exists())

    def test_different_frozen_policies_still_reject_before_dispatch(self):
        other = dict(directory=str(self.root/'different-pool'), slots=1)
        with self.assertRaisesRegex(scheduler.SchedulerError, 'budgets differ'):
            scheduler.postprocess_policy(self.worker(), self.aggregator(policy=other))
        with self.assertRaisesRegex(scheduler.SchedulerError, 'frozen adapters'):
            scheduler.run_eda_scope('work', 'record', self.root, self.root/'deployment', 'rtl-simulation',
                [], self.worker(), self.aggregator(), postprocess_admission=other)
        self.assertEqual(self.child_calls + self.phases, [])

    def test_operation_subclass_callable_keeps_original_two_result_gates(self):
        calls = []
        class Worker(scheduler.ExternalOperationWorker):
            def __call__(self, request):
                calls.append(request['execution_id'])
                return super().__call__(request)
        self.run_operation(self.worker(Worker))
        self.assertEqual(calls, ['execution-one'])
        self.assertEqual(self.phase_names(), ['worker-import', 'operation-commit'])

    def test_scope_subclass_callable_keeps_original_three_result_gates(self):
        calls = []
        class Aggregator(scheduler.ExternalScopeAggregator):
            def __call__(self, request):
                calls.append(request['eda_run_id'])
                return super().__call__(request)
        self.run_scope(self.aggregator(Aggregator))
        self.assertEqual(calls, ['run-one'])
        self.assertEqual(self.phase_names(), ['scope-input', 'aggregator-import', 'scope-result', 'scope-commit'])

    def test_custom_callables_are_not_bypassed(self):
        operation = mock.Mock(return_value=self.operation_document)
        aggregate = mock.Mock(return_value=self.scope_document)
        self.run_operation(operation)
        self.run_scope(aggregate)
        operation.assert_called_once()
        aggregate.assert_called_once()
        self.assertEqual(self.child_calls, [])
        self.assertEqual(self.phase_names(), ['operation-commit', 'scope-input',
                                             'scope-aggregate', 'scope-result', 'scope-commit'])

    def test_candidate_failure_is_preserved_without_infrastructure_reclassification(self):
        self.operation_document = operation_result(failure_kind='candidate_failure', score=0, artifacts=[])
        self.scope_document['score'] = 0
        self.run_operation()
        self.run_scope()
        self.assertEqual(self.operation_commits[0]['failure_kind'], 'candidate_failure')
        self.assertEqual(self.scope_commits[0]['score'], 0)
        self.assertIsNone(self.scope_commits[0]['failure_kind'])

    def test_worker_infrastructure_result_keeps_its_original_outcome(self):
        self.operation_document = operation_result(status='failed', failure_kind='infrastructure_error',
                                                  score=0, artifacts=[])
        self.run_operation()
        self.assertEqual(self.operation_commits[0]['failure_kind'], 'infrastructure_error')
        self.assertEqual(self.phase_names(), ['operation-result-commit'])

    def test_operation_bad_identity_missing_artifact_and_score_are_still_rejected(self):
        values = [operation_result(execution_id='another'), operation_result(operation='synthesis'),
                  operation_result(artifacts=[]), operation_result(score='one'),
                  operation_result(artifacts=[dict(artifact_id='bad', artifact_type='undeclared',
                      path='artifacts/bad', retention_key='keep-report')])]
        for value in values:
            with self.subTest(value=value):
                self.execution['status'] = 'running'
                self.operation_commits.clear()
                self.phases.clear()
                self.operation_document = value
                self.run_operation()
                self.assertEqual(len(self.operation_commits), 1)
                self.assertEqual(self.operation_commits[0]['failure_kind'], 'infrastructure_error')
                self.assertEqual(self.operation_commits[0]['score'], 0)
                self.assertEqual(self.phase_names(), ['operation-result-commit', 'operation-failure'])

    def test_missing_worker_document_and_child_failure_keep_infrastructure_path(self):
        self.operation_document = None
        self.run_operation()
        self.assertIn('did not publish', self.operation_commits[0]['text'])
        self.execution['status'] = 'running'
        self.operation_commits.clear()
        self.phases.clear()
        self.child_error = process.ProcessError('injected output hash mismatch')
        self.run_operation()
        self.assertEqual(self.phase_names(), ['operation-failure'])
        self.assertIn('output hash mismatch', self.operation_commits[0]['text'])

    def test_operation_commit_and_release_errors_do_not_rewrite_terminal_result(self):
        for fault in ('operation-after', 'release'):
            with self.subTest(fault=fault):
                self.execution['status'] = 'running'
                self.operation_commits.clear()
                self.phases.clear()
                self.commit_fault = fault if fault != 'release' else None
                self.release_fault = 'operation-result-commit' if fault == 'release' else None
                with self.assertRaises(OSError):
                    self.run_operation()
                self.assertEqual(len(self.operation_commits), 1)
                self.assertEqual(json.loads(self.operation_commit_path.read_text())['score'], 1)
                self.assertEqual(self.phase_names(), ['operation-result-commit'])

    def test_operation_precommit_failure_uses_existing_failure_envelope(self):
        self.commit_fault = 'operation-before'
        self.run_operation()
        self.assertEqual(len(self.operation_commits), 1)
        self.assertEqual(self.operation_commits[0]['failure_kind'], 'infrastructure_error')
        self.assertEqual(self.phase_names(), ['operation-result-commit', 'operation-failure'])

    def test_scope_invalid_documents_are_committed_as_infrastructure_inside_same_lease(self):
        for value in ({**scope_result(), 'eda_run_id': 'another'}, {**scope_result(), 'score': 'one'},
                      '{malformed', None):
            with self.subTest(value=value):
                self.phases.clear()
                self.scope_commits.clear()
                self.scope_document = value
                output = self.record_dir/'.state/scope-result-run-one.yaml'
                if output.exists():
                    output.unlink()
                self.run_scope()
                self.assertEqual(self.phase_names(), ['scope-input', 'scope-result-commit'])
                self.assertEqual(len(self.scope_commits), 1)
                self.assertEqual(self.scope_commits[0]['failure_kind'], 'infrastructure_error')
                self.assertEqual(self.scope_commits[0]['score'], 0)

    def test_scope_cannot_return_nonzero_after_operation_infrastructure_failure(self):
        self.has_infrastructure_failure = True
        self.run_scope()
        self.assertEqual(self.scope_commits[0]['score'], 0)
        self.assertEqual(self.scope_commits[0]['failure_kind'], 'infrastructure_error')
        self.assertIn('nonzero score', self.scope_commits[0]['text'])

    def test_scope_child_failure_still_gets_an_independent_commit_gate(self):
        self.child_error = OSError('injected child failure')
        self.run_scope()
        self.assertEqual(self.phase_names(), ['scope-input', 'scope-commit'])
        self.assertEqual(self.scope_commits[0]['failure_kind'], 'infrastructure_error')

    def test_scope_commit_release_and_admission_errors_propagate_without_zero_rewrite(self):
        for fault in ('scope-before', 'scope-after', 'release', 'entry'):
            with self.subTest(fault=fault):
                self.scope_commits.clear()
                self.phases.clear()
                self.commit_fault = fault if fault.startswith('scope-') else None
                self.release_fault = 'scope-result-commit' if fault == 'release' else None
                self.entry_fault = 'scope-result-commit' if fault == 'entry' else None
                with self.assertRaises(OSError):
                    self.run_scope()
                self.assertEqual(len(self.scope_commits), 1 if fault in ('scope-after', 'release') else 0)
                if self.scope_commits:
                    self.assertEqual(json.loads(self.scope_commit_path.read_text())['score'], 1)
                self.assertEqual(self.phase_names(), ['scope-input', 'scope-result-commit'])


class CoalescingDurableBoundaryTests(unittest.TestCase):
    """Real bounded CPU subprocesses: no test calls EDA, Docker or a GPU."""
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='vg-coalescing-durable-')
        self.root = Path(self.temporary.name)
        self.policy = dict(directory=str(self.root/'post-slots'), slots=1)
        self.jobs = []
        self.record_dir = self.root/'record'
        self.execution_dir = self.record_dir/'executions/rtl-simulation/execution-one'
        for path in (self.record_dir/'.state', self.execution_dir/'.state', self.root/'source'):
            path.mkdir(parents=True, exist_ok=True)

    def tearDown(self):
        for job in self.jobs:
            if (job/'request.json').exists():
                process.cancel(job)
                # Modified-output tests restore bytes before returning here.
                process.wait(job)
                wait_until(lambda: process.resources_settled(job))
        self.temporary.cleanup()

    def script(self, name, source):
        path = self.root/name
        path.write_text(f'#!{sys.executable}\n' + source)
        path.chmod(0o700)
        return path

    def request(self):
        return dict(work_id='work', record_id='record', eda_run_id='run-one',
            execution_id='execution-one', operation='rtl-simulation', repo_root=str(scheduler.REPO_ROOT),
            work_dir=str(self.root), record_dir=str(self.record_dir), design_dir=str(self.root),
            subdesign_dir=str(self.root), task_dir=str(self.root), instance_dir=str(self.root),
            execution_dir=str(self.execution_dir), resolved_configuration_path=str(self.root/'configuration'),
            resolved_configuration={'environment': {}}, input_artifacts=[],
            runtime_paths=dict(source_dir=str(self.root/'source'), runtime_dir=str(self.root),
                prepared_exports={}, container_image_id=None,
                runtime_environment={k: str(self.root) for k in
                    ('HOME', 'XDG_CACHE_HOME', 'XDG_CONFIG_HOME', 'TMPDIR', 'CACHE_ROOT', 'BUILD_ROOT')}),
            postprocess_admission=self.policy)

    def test_one_slot_child_can_finish_before_coalesced_operation_admission(self):
        command = self.script('worker', f"""
import json, os, sys
from pathlib import Path
sys.path.insert(0, {str(scheduler.REPO_ROOT)!r})
from veriloggym._runtime import durable_process as process
root = Path({str(self.root)!r})
with process.host_phase(json.loads(os.environ['VG_POSTPROCESS_ADMISSION_JSON']),
                        root/'child-phase', 'operation-postprocess', monitored=True):
    Path(os.environ['VG_OPERATION_RESULT_PATH']).write_text(json.dumps({operation_result()!r}))
""")
        worker = scheduler.ExternalOperationWorker(command, timeout_seconds=10)
        job = self.execution_dir/'.state/worker-job'
        self.jobs.append(job)
        with scheduler._operation_result_context(worker, self.request(), self.policy) as result:
            self.assertEqual(result, operation_result())
            self.assertTrue(process.resources_settled(job))
        events = [json.loads(line) for line in
            (self.execution_dir/'.state/host-phase-events.jsonl').read_text().splitlines()]
        self.assertEqual([row['phase'] for row in events if row['event'] == 'finished'],
                         ['operation-result-commit'])
        self.assertEqual(process.wait(job)['exit_code'], 0)

    def test_one_slot_aggregator_admission_is_outside_parent_result_lease(self):
        command = self.script('aggregator', f"""
import json, os
from pathlib import Path
Path(os.environ['VG_SCOPE_RESULT_PATH']).write_text(json.dumps({scope_result()!r}))
""")
        aggregator = scheduler.ExternalScopeAggregator(command, timeout_seconds=10)
        job = self.record_dir/'executions/.state/run-one/aggregator-job'
        self.jobs.append(job)
        record = SimpleNamespace(record_dir=self.record_dir)
        with mock.patch.object(scheduler.runtime, 'resolve_record', return_value=record), \
             mock.patch.object(scheduler.runtime, '_load_resolved_plan', return_value=(
                 {'scope_aggregator': {}}, {'expected_operations': [], 'resolved_plan_path': 'plan'})), \
             mock.patch.object(scheduler.runtime, '_query_eda_run', return_value={'executions': []}), \
             mock.patch.object(scheduler.runtime, 'complete_eda_run') as commit:
            scheduler._aggregate_and_commit('work', 'record', self.root, 'run-one', aggregator, self.policy)
        commit.assert_called_once()
        self.assertEqual(commit.call_args.args[4], 1, commit.call_args)
        self.assertEqual(process.spec(job)['request']['admission'], self.policy)
        events = [json.loads(line) for line in (job.parent/'host-phase-events.jsonl').read_text().splitlines()]
        self.assertEqual([row['phase'] for row in events if row['event'] == 'finished'],
                         ['scope-input', 'scope-result-commit'])

    def test_durable_output_hash_rejection_is_not_bypassed_or_redispatched(self):
        command = self.script('worker', f"""
import json, os
from pathlib import Path
with Path({str(self.root/'invocations')!r}).open('a') as stream:
    stream.write('one\\n')
Path(os.environ['VG_OPERATION_RESULT_PATH']).write_text(json.dumps({operation_result()!r}))
""")
        worker = scheduler.ExternalOperationWorker(command, timeout_seconds=10)
        self.jobs.append(self.execution_dir/'.state/worker-job')
        request = self.request()
        self.assertEqual(worker(request), operation_result())
        result_path = self.execution_dir/'.state/external-operation-result.yaml'
        original = result_path.read_bytes()
        try:
            result_path.write_text(json.dumps(operation_result(text='changed after receipt')))
            with self.assertRaisesRegex(process.ProcessError, 'output hash mismatch'):
                with scheduler._operation_result_context(worker, request, self.policy):
                    self.fail('tampered output was admitted')
            self.assertEqual((self.root/'invocations').read_text(), 'one\n')
        finally:
            result_path.write_bytes(original)

    def test_real_success_receipt_does_not_reuse_slot_until_nested_monitor_finishes(self):
        nested_code = f"""
import time
from pathlib import Path
root = Path({str(self.root)!r})
(root/'nested-running').touch()
while not (root/'finish-nested').exists(): time.sleep(.01)
"""
        command = self.script('early-result-worker', f"""
import json, os, sys, time
from pathlib import Path
sys.path.insert(0, {str(scheduler.REPO_ROOT)!r})
from veriloggym._runtime import durable_process as process
root = Path({str(self.root)!r})
with process.host_phase(json.loads(os.environ['VG_POSTPROCESS_ADMISSION_JSON']),
                        root/'original-phase', 'operation-postprocess', monitored=True):
    process.submit(root/'nested-job', [sys.executable, '-c', {nested_code!r}], cwd=root,
        environment={{'PATH': os.environ['PATH']}}, stdout=root/'nested.out',
        stderr=root/'nested.err', timeout=15)
    while not (root/'nested-running').exists(): time.sleep(.01)
    Path(os.environ['VG_OPERATION_RESULT_PATH']).write_text(json.dumps({operation_result()!r}))
# Exit successfully without waiting for the nested CPU job. The original
# monitor publishes this receipt, then joins its nested monitor thread.
""")
        worker = scheduler.ExternalOperationWorker(command, timeout_seconds=15)
        original_job = self.execution_dir/'.state/worker-job'
        self.jobs.extend([original_job, self.root/'nested-job'])
        acquired = threading.Event()
        def result_phase():
            with scheduler._operation_result_context(worker, self.request(), self.policy) as result:
                self.assertEqual(result, operation_result())
                self.assertTrue(process.resources_settled(original_job))
                acquired.set()
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(result_phase)
            try:
                wait_until(lambda: (original_job/'receipt.json').is_file())
                self.assertEqual(process.status(original_job)['exit_code'], 0)
                self.assertFalse(process.resources_settled(original_job))
                self.assertTrue(process.alive(process.read(self.root/'nested-job/started.json')['owner']))
                event_path = self.execution_dir/'.state/host-phase-events.jsonl'
                wait_until(lambda: event_path.is_file() and 'requested' in event_path.read_text())
                self.assertFalse(acquired.is_set())
                pointer = process.read(self.root/'post-slots/slot-0.json')
                self.assertFalse(pointer['released'])
                self.assertEqual(pointer['directory'], str(original_job))
                self.assertEqual(pointer['owner'], process.read(original_job/'started.json')['owner'])
                self.assertEqual(pointer['request_sha256'], process.spec(original_job)['sha256'])
            finally:
                (self.root/'finish-nested').touch()
            pending.result(timeout=10)
        self.assertTrue(acquired.is_set())
        self.assertEqual(process.wait(self.root/'nested-job')['exit_code'], 0)

    def test_returned_receipt_cannot_release_an_unsettled_original_monitored_slot(self):
        command = self.script('monitored-child', f"""
import sys, time
from pathlib import Path
sys.path.insert(0, {str(scheduler.REPO_ROOT)!r})
from veriloggym._runtime import durable_process as process
root = Path({str(self.root)!r})
with process.host_phase({self.policy!r}, root/'original-phase', 'operation-postprocess', monitored=True):
    (root/'inside-original').touch()
    while not (root/'leave-original').exists(): time.sleep(.01)
(root/'left-original').touch()
while not (root/'finish-original').exists(): time.sleep(.01)
""")
        original_job = self.root/'original-job'
        self.jobs.append(original_job)
        process.submit(original_job, [str(command)], cwd=self.root,
            environment={'PATH': os.environ['PATH']}, stdout=self.root/'original.out',
            stderr=self.root/'original.err', timeout=15)
        wait_until(lambda: (self.root/'inside-original').exists())
        (self.root/'leave-original').touch()
        wait_until(lambda: (self.root/'left-original').exists())
        pointer_path = self.root/'post-slots/slot-0.json'
        original_pointer = process.read(pointer_path)
        self.assertFalse(original_pointer['released'])
        self.assertFalse(process.resources_settled(original_job))
        result_path = self.execution_dir/'.state/external-operation-result.yaml'
        result_path.write_text(json.dumps(operation_result()))
        worker = scheduler.ExternalOperationWorker(Path(sys.executable))
        acquired = threading.Event()
        # Model the wait API's allowed early terminal-receipt return while an
        # original monitored reservation has not settled. Do not alter/release
        # that pointer, forge its real receipt, or mock resources_settled.
        returned = (self.execution_dir, result_path,
                    dict(status='exited', exit_code=0), self.policy)
        def result_phase():
            with scheduler._operation_result_context(worker, self.request(), self.policy):
                self.assertTrue(process.resources_settled(original_job))
                acquired.set()
        with mock.patch.object(worker, '_wait_result', return_value=returned), ThreadPoolExecutor(1) as pool:
            pending = pool.submit(result_phase)
            try:
                event_path = self.execution_dir/'.state/host-phase-events.jsonl'
                wait_until(lambda: event_path.is_file() and 'requested' in event_path.read_text())
                self.assertFalse(acquired.is_set())
                self.assertEqual(process.read(pointer_path), original_pointer)
                self.assertFalse(process.resources_settled(original_job))
            finally:
                (self.root/'finish-original').touch()
            pending.result(timeout=10)
        self.assertTrue(acquired.is_set())
        self.assertEqual(process.wait(original_job)['exit_code'], 0)


if __name__ == '__main__':
    unittest.main()
