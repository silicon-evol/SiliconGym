"""Event-controlled Relay lifecycle checks; no EDA, GPU or native processes."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from veriloggym._runtime.integrations.remote.bridge import Bridge, write
from veriloggym.remote import encode


class BridgeConcurrencyTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='vg-bridge-concurrency-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        profile = self.root / 'profile.json'
        write(profile, dict(schema_version=1, socket='bridge.sock', workspaces_root='workspaces',
            jobs=2, max_pending=2, max_sessions=4, upload_bytes=4096,
            datasets={'data': {'path': 'dataset.yaml'}}))
        self.select_hook = lambda: None
        self.session_hook = lambda session: None
        self.dataset_hook = lambda: None
        self.created = []
        self.batch = SimpleNamespace(items=[dict(item_index=0, instance_id='demo')])
        self.gym_factory = Mock(side_effect=lambda **kwargs: SimpleNamespace(
            workspaces_root=kwargs['workspaces_root'], _check_storage_budget=Mock()))
        self.dataset_factory = Mock(side_effect=self.dataset)
        self.session_factory = Mock(side_effect=self.session)
        self.session_factory.reopen.side_effect = lambda **kwargs: self.session(
            gym=kwargs['gym'], _request_id=kwargs['request_id'])
        for name, value in (('Gym', self.gym_factory), ('VerilogGymDataset', self.dataset_factory),
                            ('ExternalCompletionSession', self.session_factory)):
            patcher = patch('veriloggym.' + name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.bridge = Bridge(profile)
        self.addCleanup(self.bridge.close)
        self.workers = ThreadPoolExecutor(4)
        self.addCleanup(self.workers.shutdown)

    def dataset(self, **kwargs):
        self.dataset_hook()
        def select(**kwargs):
            self.select_hook()
            return self.batch
        return SimpleNamespace(select=select, sample=select)

    def session(self, **kwargs):
        request = kwargs['_request_id']
        directory = self.bridge.root / '.requests' / request
        (directory / '.remote').mkdir(parents=True, exist_ok=True)
        write(directory / 'external-session.json', dict(request_id=request))
        session = SimpleNamespace(request_id=request, journal=SimpleNamespace(directory=directory),
            export_inputs=lambda **kwargs: dict(request_id=request, items=[]), close=Mock(),
            completion_mode=kwargs.get('completion_mode', 'independent'), records={},
            _item_committed=Mock(return_value=False))
        self.created.append(session)
        self.session_hook(session)
        return session

    @staticmethod
    def args(identity='trial', **changes):
        return dict(open_id=identity, dataset='data', split='train', batch_size=1, seed=0,
            batch_index=0, instance_ids=['demo'], max_rounds=1, candidates_per_round=1,
            completion_mode='independent', model_identity={'kind': 'CPU-fixture'}) | changes

    def test_idle_independent_context_cache_is_bounded_and_reopens_same_request(self):
        first = self.open('first')
        self.open('second')
        self.open('third')
        self.assertLessEqual(len(self.bridge.sessions), self.bridge.max_pending)
        self.created[0].close.assert_called_once()
        self.assertEqual(self.open('first')['request_id'], first['request_id'])
        self.assertEqual(self.created[-1].request_id, first['request_id'])
        self.assertLessEqual(len(self.bridge.sessions), self.bridge.max_pending)

    def test_session_cache_never_closes_a_reference_pinned_by_submit(self):
        self.open('first')
        first = self.created[0]
        self.open('second')
        entered, release = threading.Event(), threading.Event()
        def hold():
            with self.bridge._activity(first.request_id):
                self.assertIs(self.bridge._prepare_session(first.request_id), first)
                entered.set()
                self.assertTrue(release.wait(5))
                first.close.assert_not_called()
        held = self.workers.submit(hold)
        try:
            self.assertTrue(entered.wait(3))
            self.open('third')
            first.close.assert_not_called()
            self.assertIn(first.request_id, self.bridge.sessions)
        finally:
            release.set()
        held.result(5)

    def test_context_finish_removes_active_session_but_preserves_readonly_results(self):
        self.open()
        session = self.created[0]
        session.finish_context = Mock(return_value=dict(request_id=session.request_id, status='closed'))
        self.bridge._check_pending = Mock()
        result = self.bridge.dispatch('finish', dict(request_id=session.request_id, item_index=0,
                                                   terminal_submission_id=None, call_id='default'))
        self.assertEqual(result, dict(request_id=session.request_id, status='closed'))
        self.assertNotIn(session.request_id, self.bridge.sessions)
        session.close.assert_called_once()
        self.assertTrue((session.journal.directory / 'external-session.json').exists())

    def test_capacity_refusal_is_framed_identity_bound_and_unadmitted(self):
        document = dict(schema_version=1, call_id='call-busy', operation='submit',
                        arguments=dict(request_id='request-trial', completion={}))
        with patch.object(self.bridge, 'dispatch', side_effect=AssertionError('unadmitted request ran')):
            result = self.bridge.reply(document, admission=False)
        self.assertFalse(result['ok'])
        self.assertEqual(result['call_id'], document['call_id'])
        self.assertEqual(result['request_sha256'], hashlib.sha256(encode(document)).hexdigest())
        self.assertEqual(result['error']['code'], 'admission-busy')
        self.assertFalse(result['error']['admitted'])
        self.assertNotIn('score', result['error'])

    def test_context_close_checks_accepted_unprepared_candidates_on_all_items(self):
        self.batch.items.append(dict(item_index=1, instance_id='second'))
        self.open()
        session = self.created[0]
        session.finish_context, session.finish_item = Mock(), Mock(return_value={})
        completion = dict(item_index=1, submission_id='unprepared', files={'answer': 'rtl'})
        handle = dict(request_id=session.request_id, submission_id='unprepared',
                      payload_sha256=hashlib.sha256(encode(completion)).hexdigest())
        path = self.bridge._queue_path(session.journal.directory, 'unprepared')
        write(path, dict(handle=handle, completion=completion))
        self.bridge._remember_input(dict(handle=handle, completion=completion))
        with patch.object(self.bridge, '_result', return_value=None):
            with self.assertRaisesRegex(ValueError, 'accepted unfinished'):
                self.bridge.dispatch('finish', dict(request_id=session.request_id,
                    item_index=0, terminal_submission_id=None, call_id='default'))
            session.finish_context.assert_not_called()
            session.close.assert_not_called()
            self.assertIn(session.request_id, self.bridge.sessions)
            # Selected-branch completion remains scoped to its own item.
            self.bridge.dispatch('finish', dict(request_id=session.request_id,
                item_index=0, terminal_submission_id='chosen', call_id='default'))
            session.finish_item.assert_called_once_with(0, 'chosen', call_id='default')

    def open(self, identity='trial', **changes):
        return self.bridge.dispatch('open', self.args(identity, **changes))

    def test_work_is_the_only_active_index_and_transitions_own_capacity(self):
        self.assertFalse(hasattr(self.bridge, 'futures'))
        row = dict(phase='prepare', task=None)
        for changes in (dict(task='prepare'), dict(phase='ready'), dict(task=None),
                        dict(phase='start', task='start'), dict(phase='running'), dict(task=None),
                        dict(task='recover'), dict(task=None), dict(phase='post'),
                        dict(phase='finish', task='finish'), dict(phase='done'), dict(task=None)):
            with self.bridge.lifecycle:
                self.bridge._transition(row, **changes)
                phase, task = row['phase'], row['task']
                expected = dict(running=int(phase in ('start','running')), post=int(phase in ('post','finish')),
                    preparing=int(task=='prepare'), starting=int(task in ('start','recover')),
                    finishing=int(phase=='finish' and task is not None))
                self.assertEqual(dict(self.bridge.work_counts), expected)
        self.assertTrue(all(value == 0 for value in self.bridge.work_counts.values()))

    def barrier(self):
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        def wait(*args):
            entered.set()
            if not release.wait(5):
                raise AssertionError('test barrier was not released')
        return entered, release, wait

    def stage_bridge(self, **changes):
        profile = self.bridge.profile
        config = dict(self.bridge.config, jobs=8, stage_jobs=16, max_pending=64) | changes
        self.bridge.close()
        write(profile, config)
        self.bridge = Bridge(profile)
        self.addCleanup(self.bridge.close)

    def test_stage_jobs_defaults_to_jobs(self):
        self.assertEqual(self.bridge.stage_jobs, self.bridge.jobs)

    def test_independent_stage_cpu_budgets_validate_and_preserve_inflight_bound(self):
        self.stage_bridge(prepare_jobs=2, start_jobs=1, finish_jobs=3)
        self.assertEqual((self.bridge.prepare_jobs, self.bridge.start_jobs, self.bridge.finish_jobs), (2, 1, 3))
        self.assertEqual((self.bridge.executor._max_workers, self.bridge.start_executor._max_workers,
                          self.bridge.finish_executor._max_workers), (2, 1, 3))
        self.assertEqual(self.bridge.postprocess_admission,
                         dict(directory=str(self.bridge.control/'postprocess-slots'), slots=3))
        self.assertFalse(hasattr(self.bridge, 'postprocess_jobs'))
        self.assertEqual(self.bridge.stage_jobs, 16)
        for key in ('prepare_jobs', 'start_jobs', 'finish_jobs'):
            for value in (0, True, None, 1.5):
                with self.subTest(key=key, value=value):
                    profile = self.root / 'invalid-cpu-stage.json'
                    write(profile, dict(self.bridge.config, **{key: value}))
                    with self.assertRaisesRegex(ValueError, 'positive integers'):
                        Bridge(profile)

    def test_removed_postprocess_profile_field_is_not_a_controller_budget(self):
        profile = self.root / 'unsupported-postprocess-policy.json'
        write(profile, dict(self.bridge.config, postprocess_jobs=8))
        with self.assertRaisesRegex(ValueError, 'invalid remote deployment profile'):
            Bridge(profile)

    def test_full_preparation_pool_cannot_block_a_ready_start(self):
        self.stage_bridge(prepare_jobs=1, start_jobs=1, finish_jobs=1)
        calls, submit = self.pipeline(3)
        starting, release_start, hold_start = self.barrier()
        preparing, release_prepare, hold_prepare = self.barrier()
        calls[0].start = hold_start
        original = self.bridge._prepare_evaluation.side_effect
        def prepare(session, value):
            if value['handle']['submission_id'] == 'pipeline-2':
                hold_prepare()
            return original(session, value)
        self.bridge._prepare_evaluation.side_effect = prepare
        submit(0)
        self.assertTrue(starting.wait(5))
        submit(1)
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: any(
                w['value']['handle']['submission_id'] == 'pipeline-1' and w['phase'] == 'ready'
                for w in self.bridge.work.values()), timeout=5))
        submit(2)
        self.assertTrue(preparing.wait(5))
        release_start.set()
        self.assertTrue(calls[1].started.wait(5))
        self.assertFalse(release_prepare.is_set())

    def test_preparation_does_not_block_an_explicit_owner_recovery(self):
        self.stage_bridge(prepare_jobs=1, start_jobs=1)
        calls, submit = self.pipeline(2)
        submit(0)
        self.assertTrue(calls[0].started.wait(5))
        entered, release, hold = self.barrier()
        original = self.bridge._prepare_evaluation.side_effect
        self.bridge._prepare_evaluation.side_effect = lambda session, value: (hold(), original(session, value))[1]
        submit(1)
        self.assertTrue(entered.wait(5))
        with self.bridge.lifecycle:
            calls[0].orphan = True
            self.bridge.lifecycle.notify_all()
        self.assertTrue(calls[0].recovered.wait(5))
        self.assertFalse(release.is_set())

    def test_start_executor_rejection_releases_the_owned_call_once(self):
        calls, submit = self.pipeline(1)
        calls[0].fail = Mock(side_effect=OSError('injected executor rejection'))
        with patch.object(self.bridge.start_executor, 'submit', side_effect=RuntimeError('executor closed')):
            handle = submit(0)
            key = self.bridge._queue_key(handle)
            with self.bridge.lifecycle:
                self.assertTrue(self.bridge.lifecycle.wait_for(lambda: key not in self.bridge.work, timeout=5))
        calls[0].fail.assert_called_once()
        self.assertNotIn(key, self.bridge.work)
        self.assertFalse(calls[0].started.is_set())

    def test_executor_rejection_with_fault_publish_failure_preserves_dispatcher(self):
        for failed_write in ('observation', 'transport-fault'):
            with self.subTest(failed_write=failed_write):
                self.stage_bridge()
                calls, submit = self.pipeline(2)
                session = next(iter(self.bridge.sessions.values()))
                fault_failed = threading.Event()
                original_write = self.bridge._write
                def fail_observation(*args, **kwargs):
                    fault_failed.set()
                    raise OSError('fault observation failed')
                def write(path, value, **kwargs):
                    if path.name.endswith('.fault.json'):
                        fault_failed.set()
                        raise OSError('transport fault write failed')
                    return original_write(path, value, **kwargs)
                if failed_write == 'observation':
                    session.journal.observe_fault.side_effect = fail_observation
                original_submit = self.bridge.start_executor.submit
                rejected = Mock()
                def start(function, key, work, action):
                    if work['value']['handle']['submission_id'] == 'pipeline-0':
                        rejected()
                        raise RuntimeError('start executor rejected')
                    return original_submit(function, key, work, action)
                calls[0].fail = Mock(side_effect=OSError('call failed'))
                calls[1].released.set()
                calls[1].available.set()
                calls[1].finish_gate.set()
                with patch.object(self.bridge.start_executor, 'submit', side_effect=start), \
                        patch.object(self.bridge, '_write', side_effect=write):
                    # Both candidates are accepted before either can dispatch.
                    with self.bridge.guard:
                        first, second = submit(0), submit(1)
                    self.assertTrue(fault_failed.wait(5))
                    self.assertTrue(calls[1].started.wait(5))
                    with self.bridge.lifecycle:
                        self.assertTrue(self.bridge.lifecycle.wait_for(lambda: not self.bridge.work, timeout=5))
                    self.assertTrue(self.bridge.dispatcher.is_alive())
                    rejected.assert_called_once()
                    calls[0].fail.assert_called_once()
                    self.assertEqual(self.bridge.dispatch('status', first)['status'], 'paused')
                    self.assertEqual(self.bridge.dispatch('status', second)['status'], 'completed')
                    path, accepted = self.bridge._input(first)
                    self.assertEqual(accepted['completion'], {})
                    self.assertFalse(path.with_suffix('.fault.json').exists())
                    self.assertFalse(calls[0].started.is_set())
                    self.assertNotIn(self.bridge._queue_key(first), self.bridge.work)
                self.workers.submit(self.bridge.close).result(timeout=5)

    def test_stage_jobs_rejects_non_positive_or_non_integer_values(self):
        for value in (0, -1, True, False, None, 1.5, '16'):
            with self.subTest(value=value):
                profile = self.root / 'invalid-stage.json'
                write(profile, dict(self.bridge.config, stage_jobs=value))
                with self.assertRaisesRegex(ValueError, 'positive integers'):
                    Bridge(profile)

    def test_stage_jobs_limits_are_independent_and_do_not_multiply_threads(self):
        self.stage_bridge()
        self.assertEqual((self.bridge.prepare_jobs, self.bridge.finish_jobs), (4, 4))
        self.assertEqual((self.bridge.executor._max_workers, self.bridge.finish_executor._max_workers), (4, 4))
        self.assertIsNone(self.bridge.tool_admission)
        calls, submit = self.pipeline(33)
        for i in range(33):
            submit(i)
        for call in calls[:16]:
            self.assertTrue(call.started.wait(5))
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: sum(
                w['phase'] == 'ready' for w in self.bridge.work.values()) == 17, timeout=5))
            self.assertEqual(sum(w['phase'] in ('start', 'running') for w in self.bridge.work.values()), 16)
            self.assertEqual(sum(w['phase'] in ('post', 'finish') for w in self.bridge.work.values()), 0)
        self.assertFalse(calls[16].started.is_set())  # Empty post capacity cannot be borrowed.
        for call in calls[:16]:
            call.released.set()
            call.available.set()
        for call in calls[16:32]:
            self.assertTrue(call.started.wait(5))
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: sum(
                w['phase'] in ('post', 'finish') for w in self.bridge.work.values()) == 16, timeout=5))
            self.assertEqual(sum(w['phase'] in ('start', 'running') for w in self.bridge.work.values()), 16)
        self.assertFalse(calls[32].started.is_set())
        for call in calls[16:32]:
            call.released.set()
            call.available.set()
        # Full post stage backpressures released executions until a real commit.
        calls[0].finish_gate.set()
        self.assertTrue(calls[32].started.wait(5))

    def test_stage_jobs_preserves_fault_release_recovery_and_close(self):
        self.stage_bridge()
        calls, submit = self.pipeline(2)
        original = self.bridge._prepare_evaluation.side_effect
        def prepare(session, value):
            if value['handle']['submission_id'] == 'pipeline-0':
                raise OSError('controlled preparation fault')
            return original(session, value)
        self.bridge._prepare_evaluation.side_effect = prepare
        handle = submit(0)
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(
                lambda: self.bridge._queue_key(handle) not in self.bridge.work, timeout=5))
        self.assertNotIn(self.bridge._queue_key(handle), self.bridge.work)
        handle = submit(1)
        self.assertTrue(calls[1].started.wait(5))
        with self.bridge.guard:
            calls[1].orphan = True
            self.assertEqual(self.bridge.dispatch('status', handle)['status'], 'running')
            self.assertFalse(calls[1].recovered.is_set())
        self.assertTrue(calls[1].recovered.wait(5))
        closing = self.workers.submit(self.bridge.close)
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: self.bridge.closing, timeout=5))
        self.assertFalse(closing.done())
        calls[1].released.set()
        calls[1].available.set()
        calls[1].finish_gate.set()
        closing.result(timeout=5)
        self.assertEqual(self.bridge.active_calls, 0)
        self.assertEqual(self.bridge.work, {})

    def pipeline(self, count):
        """Persist accepted inputs and control each existing phase with Events."""
        request = self.open()['request_id']
        session = self.bridge.sessions[request]
        session.journal.observe_fault = Mock(return_value={'persisted': False})
        self.bridge.max_pending = max(count, self.bridge.max_pending)
        calls, results = {}, {}
        patcher = patch.object(self.bridge, '_result', side_effect=lambda path, value: results.get(value['handle']['submission_id']))
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = patch.object(self.bridge, '_prepare_evaluation', side_effect=lambda session, value: calls[value['handle']['submission_id']])
        patcher.start()
        self.addCleanup(patcher.stop)

        class Call:
            def __init__(self, name):
                self.name = name
                self.started, self.released, self.available = threading.Event(), threading.Event(), threading.Event()
                self.finish_gate, self.finishing, self.recovered = threading.Event(), threading.Event(), threading.Event()
                self.orphan = False
            def start(self):
                self.started.set()
            def ready(self):
                return self.available.is_set()
            def execution_released(self):
                return self.released.is_set()
            def needs_recovery(self):
                return self.orphan and not self.recovered.is_set()
            def recover(self):
                self.recovered.set()
            def result(self):
                self.finishing.set()
                if not self.finish_gate.wait(10):
                    raise AssertionError('finish gate was not released')
                results[self.name] = dict(request_id=request, submission_id=self.name, score=0)
            def fail(self, error):
                raise error

        for index in range(count):
            name = 'pipeline-' + str(index)
            calls[name] = Call(name)
            def release(call=calls[name]):
                call.released.set()
                call.available.set()
                call.finish_gate.set()
            self.addCleanup(release)
        def submit(index):
            name = 'pipeline-' + str(index)
            handle = dict(request_id=request, submission_id=name,
                          payload_sha256=hashlib.sha256(encode({})).hexdigest())
            path = self.bridge._queue_path(self.bridge._directory(request), name)
            path.parent.mkdir(parents=True, exist_ok=True)
            value = dict(handle=handle, completion={})
            write(path, value)
            with self.bridge.guard:
                self.bridge._schedule(path, value)
            return handle
        return list(calls.values()), submit

    def test_slow_post_is_bounded_but_does_not_hold_preparation_workers(self):
        calls, submit = self.pipeline(5)
        for i in range(5):
            submit(i)
        for call in calls[:2]:
            self.assertTrue(call.started.wait(5))
            call.released.set()
            call.available.set()
        self.assertTrue(calls[0].finishing.wait(5))
        self.assertTrue(calls[2].started.wait(5))
        self.assertTrue(calls[3].started.wait(5))
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: any(
                w['value']['handle']['submission_id'] == 'pipeline-4' and w['phase'] == 'ready'
                for w in self.bridge.work.values()), timeout=5))
            self.assertEqual(sum(w['phase'] in ('start', 'running') for w in self.bridge.work.values()), 2)
            self.assertEqual(sum(w['phase'] in ('post', 'finish') for w in self.bridge.work.values()), 2)
        self.assertFalse(calls[4].started.is_set())
        calls[2].released.set()
        calls[0].finish_gate.set()
        self.assertTrue(calls[4].started.wait(5))

    def test_existing_pipeline_does_not_duplicate_a_submission_or_recover_on_status(self):
        calls, submit = self.pipeline(1)
        handle = submit(0)
        self.assertTrue(calls[0].started.wait(5))
        original = self.bridge.work[self.bridge._queue_key(handle)]
        submit(0)
        self.assertIs(self.bridge.work[self.bridge._queue_key(handle)], original)
        with self.bridge.guard:
            calls[0].orphan = True
            self.assertEqual(self.bridge.dispatch('status', handle)['status'], 'running')
            self.assertFalse(calls[0].recovered.is_set())
        self.assertTrue(calls[0].recovered.wait(5))  # Explicit accepted-work scheduler progress.

    def test_fault_publication_failure_releases_attempt_without_automatic_replay(self):
        calls, submit = self.pipeline(1)
        self.bridge._prepare_evaluation.side_effect = OSError('prepare failed')
        session = next(iter(self.bridge.sessions.values()))
        session.journal.observe_fault.side_effect = OSError('fault disk failed')
        handle = submit(0)
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: not self.bridge.work, timeout=5))
        self.assertNotIn(self.bridge._queue_key(handle), self.bridge.work)
        self.bridge._prepare_evaluation.assert_called_once()
        self.assertEqual(self.bridge.dispatch('status', handle)['status'], 'paused')

    def test_close_drains_pipeline_and_releases_session_only_after_commit(self):
        calls, submit = self.pipeline(1)
        submit(0)
        call = calls[0]
        self.assertTrue(call.started.wait(5))
        closing = self.workers.submit(self.bridge.close)
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: self.bridge.closing, timeout=5))
        self.assertFalse(closing.done())
        next(iter(self.bridge.sessions.values())).close.assert_not_called()
        call.available.set()
        call.finish_gate.set()
        closing.result(timeout=5)
        next(iter(self.bridge.sessions.values())).close.assert_called_once()

    def test_agent_formal_finish_uses_the_same_sealed_evaluation_handoff(self):
        session, edit = Mock(), Mock()
        candidate = dict(request_id='request-agent', submission_id='agent', payload_sha256='a' * 64)
        session.begin_edit.return_value = edit
        edit.seal.return_value = candidate
        finish = dict(finish_id='final', response='final answer', _reason='resource-limit')
        value = dict(accepted_at='2026-10-21T12:00:00Z',
            completion=dict(agent_edit=dict(options={'submission_id':'agent'}, finish=finish)))
        call = self.bridge._prepare_evaluation(session, value)
        edit.request_seal.assert_called_once_with(**finish, _accepted_at=value['accepted_at'])
        edit.seal.assert_called_once_with(**finish)
        edit.finish.assert_not_called()
        session.begin_evaluation.assert_called_once_with(candidate)
        self.assertIs(call, session.begin_evaluation.return_value)
        session.reset_mock()
        edit.seal.side_effect = ValueError('invalid final seal')
        with self.assertRaisesRegex(ValueError, 'invalid final seal'):
            self.bridge._prepare_evaluation(session, value)
        session.begin_evaluation.assert_not_called()

    def existing_result(self, request_id):
        directory = self.bridge.root / '.requests' / request_id
        handle = dict(request_id=request_id, submission_id='existing',
                      payload_sha256=hashlib.sha256(encode({})).hexdigest())
        path = self.bridge._queue_path(directory, 'existing')
        path.parent.mkdir(parents=True, exist_ok=True)
        write(path, dict(handle=handle, completion=None))
        return handle

    @staticmethod
    def completion(identity='candidate'):
        return dict(submission_id=identity, item_index=0, round_index=0, generation_index=1,
            group_id='group', files={}, prompt=[], response='', model_started_at=None,
            model_finished_at=None, model_elapsed_seconds=None, sample_id='CPU', generation_id=identity)

    def submit(self, request, identity='candidate'):
        return self.bridge.dispatch('submit', dict(request_id=request, completion=self.completion(identity)))

    def schedule_only(self):
        patcher = patch.object(self.bridge, '_schedule', side_effect=lambda path, value: value['handle'])
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_same_open_rendezvous_conflict_and_unrelated_status_progress(self):
        request = self.open('known')['request_id']
        handle = self.existing_result(request)
        entered, release, self.session_hook = self.barrier()
        first = self.workers.submit(self.open)
        self.assertTrue(entered.wait(5))
        duplicate = self.workers.submit(self.open)
        with self.assertRaisesRegex(ValueError, 'different inputs'):
            self.open(model_identity={'kind': 'different'})
        with patch.object(self.bridge, '_result', return_value={'score': 0}):
            status = self.workers.submit(self.bridge.dispatch, 'status', handle)
            self.assertEqual(status.result(timeout=5)['status'], 'completed')
        release.set()
        self.assertEqual(first.result(timeout=5), duplicate.result(timeout=5))
        self.assertEqual(self.session_factory.call_count, 2)  # known + trial
        self.assertEqual(self.bridge.preparing, {})
        self.assertEqual(self.bridge.active_calls, 0)

    def test_active_status_authorizes_input_but_does_not_read_or_publish_result(self):
        request = self.open()['request_id']
        handle = self.existing_result(request)
        self.bridge.work[self.bridge._queue_key(handle)] = {}
        with patch.object(self.bridge, '_result', side_effect=AssertionError('read active result')):
            self.assertEqual(self.bridge.dispatch('status', handle), dict(handle=handle, status='running'))
        self.bridge.work.pop(self.bridge._queue_key(handle))
        self.assertEqual(self.bridge.active_calls, 0)

    def test_active_status_still_rejects_changed_accepted_upload(self):
        request = self.open()['request_id']
        handle = self.existing_result(request)
        self.bridge.work[self.bridge._queue_key(handle)] = {}
        path = self.bridge._queue_path(self.bridge._directory(request), handle['submission_id'])
        write(path, dict(handle=handle, completion={'tampered':True}))
        with self.assertRaisesRegex(ValueError, 'accepted upload hash mismatch'):
            self.bridge.dispatch('status', handle)
        self.bridge.work.pop(self.bridge._queue_key(handle))

    def test_done_and_offline_status_always_verify_persisted_result(self):
        request = self.open()['request_id']
        handle = self.existing_result(request)
        with patch.object(self.bridge, '_result', side_effect=ValueError('changed candidate')) as read:
            with self.assertRaisesRegex(ValueError, 'changed candidate'):
                self.bridge.dispatch('status', handle)
            read.assert_called_once()

    def test_done_without_result_retains_paused_and_fault_states(self):
        request = self.open()['request_id']
        handle = self.existing_result(request)
        self.assertNotIn(self.bridge._queue_key(handle), self.bridge.work)
        with patch.object(self.bridge, '_result', return_value=None):
            self.assertEqual(self.bridge.dispatch('status', handle)['status'], 'paused')
            path = self.bridge._queue_path(self.bridge._directory(request), handle['submission_id'])
            write(path.with_suffix('.fault.json'), {'kind':'existing fault'})
            value = self.bridge.dispatch('status', handle)
            self.assertEqual(value['status'], 'fault')
            self.assertEqual(value['error'], {'kind':'existing fault'})

    def test_preparing_without_intent_consumes_capacity_and_failure_releases_it(self):
        self.bridge.max_sessions = 1
        entered, release, self.dataset_hook = self.barrier()
        first = self.workers.submit(self.open)
        self.assertTrue(entered.wait(5))
        self.assertEqual(list(self.bridge.control.glob('open-*.json')), [])
        with self.assertRaisesRegex(ValueError, 'session admission budget'):
            self.open('second')
        release.set()
        first.result(timeout=5)
        self.assertEqual(len(list(self.bridge.control.glob('open-*.json'))), 1)

    def test_dataset_and_gym_are_published_once_without_holding_bridge_guard(self):
        entered, release, self.dataset_hook = self.barrier()
        first = self.workers.submit(self.open, 'one')
        self.assertTrue(entered.wait(5))
        second = self.workers.submit(self.open, 'two')
        acquired = threading.Event()
        def query_guard():
            with self.bridge.guard:
                acquired.set()
        query = self.workers.submit(query_guard)
        self.assertTrue(acquired.wait(5))
        query.result(timeout=5)
        release.set()
        first.result(timeout=5)
        second.result(timeout=5)
        self.assertEqual(self.dataset_factory.call_count, 1)
        self.assertEqual(self.gym_factory.call_count, 1)

    def test_close_wait_releases_guard_and_does_not_publish_prepared_session(self):
        entered, release, self.session_hook = self.barrier()
        opening = self.workers.submit(self.open)
        self.assertTrue(entered.wait(5))
        closing = self.workers.submit(self.bridge.close)
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: self.bridge.closing, timeout=5))
        with self.assertRaisesRegex(ValueError, 'closing'):
            self.open('after-close')
        self.assertFalse(closing.done())
        release.set()
        with self.assertRaisesRegex(ValueError, 'closing'):
            opening.result(timeout=5)
        closing.result(timeout=5)
        self.created[0].close.assert_called_once()
        self.assertEqual(self.bridge.sessions, {})
        self.assertEqual(self.bridge.preparing, {})
        self.assertEqual(self.bridge.call_threads, {})
        self.assertEqual(self.bridge.active_calls, 0)
        self.assertTrue((self.bridge.control / 'open-trial.json').is_file())

    def test_prepare_failure_before_intent_is_retryable_but_creation_intent_is_not(self):
        self.dataset_hook = Mock(side_effect=ValueError('dataset failed'))
        with self.assertRaisesRegex(ValueError, 'dataset failed'):
            self.open()
        self.assertFalse((self.bridge.control / 'open-trial.json').exists())
        self.assertEqual(self.bridge.preparing, {})
        self.dataset_hook = lambda: None
        self.session_factory.side_effect = ValueError('creation failed')
        with self.assertRaisesRegex(ValueError, 'creation failed'):
            self.open()
        self.assertTrue((self.bridge.control / 'open-trial.json').is_file())
        self.assertEqual(self.bridge.preparing, {})
        with self.assertRaisesRegex(ValueError, 'operator inspection'):
            self.open()
        self.assertEqual(self.session_factory.call_count, 1)

    def test_restore_rendezvous_and_failed_restore_future_are_not_retained(self):
        request = self.open()['request_id']
        self.bridge.sessions.pop(request).close()
        self.session_factory.reopen.side_effect = ValueError('restore failed')
        with self.assertRaisesRegex(ValueError, 'restore failed'):
            self.bridge.dispatch('inputs', {'request_id': request})
        self.assertEqual(self.bridge.session_preparations, {})
        entered, release, self.session_hook = self.barrier()
        self.session_factory.reopen.side_effect = lambda **kwargs: self.session(gym=kwargs['gym'], _request_id=request)
        first = self.workers.submit(self.bridge.dispatch, 'inputs', {'request_id': request})
        self.assertTrue(entered.wait(5))
        second = self.workers.submit(self.bridge.dispatch, 'inputs', {'request_id': request})
        release.set()
        self.assertEqual(first.result(timeout=5), second.result(timeout=5))
        self.assertEqual(self.session_factory.reopen.call_count, 2)  # failure + one owner
        self.assertEqual(self.bridge.session_preparations, {})

    def test_close_from_registered_rpc_fails_fast_without_losing_activity_count(self):
        self.select_hook = self.bridge.close
        with self.assertRaisesRegex(ValueError, 'inside an active RPC'):
            self.open()
        self.assertFalse(self.bridge.closing)
        self.assertEqual(self.bridge.active_calls, 0)
        self.assertEqual(self.bridge.call_threads, {})
        self.assertEqual(self.bridge.preparing, {})

    def test_transport_receipt_write_failure_closes_unpublished_session_and_retry_reopens(self):
        def failing(path, value):
            if path.name == 'session.json':
                raise OSError('transport receipt write failed')
            return write(path, value)
        with patch('veriloggym._runtime.integrations.remote.bridge.write', side_effect=failing):
            with self.assertRaisesRegex(OSError, 'receipt write failed'):
                self.open()
        self.created[0].close.assert_called_once()
        self.assertEqual(self.bridge.sessions, {})
        self.assertEqual(self.bridge.preparing, {})
        self.assertEqual(self.bridge.active_calls, 0)
        self.assertTrue((self.bridge.control / 'open-trial.json').is_file())
        self.assertEqual(self.open()['request_id'], 'request-trial')
        self.assertEqual(self.session_factory.call_count, 1)  # Never recreate deterministic request.
        self.session_factory.reopen.assert_called_once()

    def test_transport_receipt_committed_without_ack_still_closes_only_unpublished_session(self):
        def failing(path, value):
            write(path, value)
            if path.name == 'session.json':
                raise OSError('receipt ack lost')
        with patch('veriloggym._runtime.integrations.remote.bridge.write', side_effect=failing):
            with self.assertRaisesRegex(OSError, 'ack lost'):
                self.open()
        self.created[0].close.assert_called_once()
        self.assertEqual(self.bridge.sessions, {})
        self.assertTrue((self.created[0].journal.directory / '.remote/session.json').is_file())
        self.assertEqual(self.open()['request_id'], 'request-trial')
        self.assertEqual(self.session_factory.call_count, 1)
        self.session_factory.reopen.assert_called_once()

    def test_inputs_failure_after_publication_retries_original_session_without_recreation(self):
        with patch.object(self.bridge, '_inputs', side_effect=ValueError('export failed')):
            with self.assertRaisesRegex(ValueError, 'export failed'):
                self.open()
        session = self.created[0]
        session.close.assert_not_called()
        self.assertIs(self.bridge.sessions['request-trial'], session)
        self.assertEqual(self.open()['request_id'], 'request-trial')
        self.assertEqual(self.session_factory.call_count, 1)
        self.session_factory.reopen.assert_not_called()

    def test_storage_scan_allows_status_and_rechecks_concurrent_upload_budget(self):
        request = self.open()['request_id']
        handle = self.existing_result(request)
        self.schedule_only()
        amount = len(encode(self.completion('one')))
        self.bridge.upload_bytes = 2 * amount - 1
        arrived, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        count, count_lock = [], threading.Lock()
        def scanning():
            with count_lock:
                count.append(1)
                if len(count) == 2:
                    arrived.set()
            if not release.wait(5):
                raise AssertionError('scan barrier was not released')
        self.bridge.gym._check_storage_budget.side_effect = scanning
        first = self.workers.submit(self.submit, request, 'one')
        second = self.workers.submit(self.submit, request, 'two')
        self.assertTrue(arrived.wait(5))
        with patch.object(self.bridge, '_result', return_value={'score': 0}):
            query = self.workers.submit(self.bridge.dispatch, 'status', handle)
            self.assertEqual(query.result(timeout=5)['status'], 'completed')
        release.set()
        outcomes = []
        for future in (first, second):
            try:
                outcomes.append(future.result(timeout=5))
            except ValueError as exc:
                self.assertIn('upload/pending budget', str(exc))
        self.assertEqual(len(outcomes), 1)
        self.assertEqual(len(self.bridge.pending_inputs), 1)
        self.assertLessEqual(self.bridge.pending_bytes, self.bridge.upload_bytes)

    def test_pending_limit_is_rechecked_when_another_submit_wins_the_scan(self):
        request = self.open()['request_id']
        self.schedule_only()
        self.bridge.max_pending = 1
        entered, release, wait = self.barrier()
        self.bridge.gym._check_storage_budget.side_effect = wait
        first = self.workers.submit(self.submit, request, 'slow')
        self.assertTrue(entered.wait(5))
        self.bridge.gym._check_storage_budget.side_effect = None
        self.submit(request, 'winner')
        release.set()
        with self.assertRaisesRegex(ValueError, 'upload/pending budget'):
            first.result(timeout=5)
        self.assertEqual(len(self.bridge.pending_inputs), 1)
        self.assertFalse(self.bridge._queue_path(self.created[0].journal.directory, 'slow').exists())

    def test_finish_during_storage_scan_rejects_only_the_new_submission(self):
        request = self.open()['request_id']
        self.schedule_only()
        entered, release, wait = self.barrier()
        self.bridge.gym._check_storage_budget.side_effect = wait
        submitting = self.workers.submit(self.submit, request)
        self.assertTrue(entered.wait(5))
        with self.bridge.guard:
            self.created[0]._item_committed.return_value = True
        release.set()
        with self.assertRaisesRegex(ValueError, 'item already finished'):
            submitting.result(timeout=5)
        self.assertEqual(self.bridge.pending_bytes, 0)
        self.assertEqual(self.bridge.pending_inputs, set())

    def test_compaction_during_scan_releases_old_upload_once_and_new_accounting_is_atomic(self):
        request = self.open()['request_id']
        self.schedule_only()
        old = self.submit(request, 'old')
        entered, release, wait = self.barrier()
        self.bridge.gym._check_storage_budget.side_effect = wait
        submitting = self.workers.submit(self.submit, request, 'new')
        self.assertTrue(entered.wait(5))
        with self.bridge.guard:
            self.bridge._compact(*self.bridge._input(old))
            self.bridge._compact(*self.bridge._input(old))
        self.assertEqual(self.bridge.pending_bytes, 0)
        release.set()
        new = submitting.result(timeout=5)
        self.assertEqual(self.bridge.pending_inputs, {self.bridge._queue_key(new)})
        self.assertEqual(self.bridge.pending_bytes, len(encode(self.completion('new'))))

    def test_completed_retry_and_status_stay_offline_when_storage_and_reopen_fail(self):
        request = self.open()['request_id']
        self.schedule_only()
        handle = self.submit(request)
        self.bridge.gym._check_storage_budget.side_effect = OSError('storage unavailable')
        self.bridge.sessions.pop(request).close()
        self.session_factory.reopen.side_effect = AssertionError('terminal read reopened a Session')
        with patch.object(self.bridge, '_result', return_value={'score': 0}):
            self.assertEqual(self.submit(request), handle)
            self.assertEqual(self.bridge.dispatch('status', handle)['status'], 'completed')
            self.assertEqual(self.bridge.dispatch('resume', handle), handle)
        self.assertEqual(self.bridge.pending_inputs, set())
        self.session_factory.reopen.assert_not_called()

    def test_storage_unlock_does_not_preserve_stale_transport_authorization(self):
        request = self.open()['request_id']
        self.schedule_only()
        entered, release, wait = self.barrier()
        self.bridge.gym._check_storage_budget.side_effect = wait
        submitting = self.workers.submit(self.submit, request)
        self.assertTrue(entered.wait(5))
        directory = self.created[0].journal.directory
        write(directory / '.remote/session.json', dict(request_id='different-request'))
        release.set()
        with self.assertRaisesRegex(ValueError, 'session identity mismatch'):
            submitting.result(timeout=5)
        self.assertFalse(self.bridge._queue_path(directory, 'candidate').exists())

    def test_close_during_restore_waits_for_and_closes_only_unpublished_restore(self):
        request = self.open()['request_id']
        original = self.bridge.sessions.pop(request)
        original.close()
        entered, release, self.session_hook = self.barrier()
        restoring = self.workers.submit(self.bridge.dispatch, 'inputs', {'request_id': request})
        self.assertTrue(entered.wait(5))
        closing = self.workers.submit(self.bridge.close)
        with self.bridge.lifecycle:
            self.assertTrue(self.bridge.lifecycle.wait_for(lambda: self.bridge.closing, timeout=5))
        release.set()
        with self.assertRaisesRegex(ValueError, 'closing'):
            restoring.result(timeout=5)
        closing.result(timeout=5)
        original.close.assert_called_once()
        self.created[1].close.assert_called_once()
        self.assertEqual(self.bridge.session_preparations, {})
        self.assertEqual(self.bridge.active_calls, 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
