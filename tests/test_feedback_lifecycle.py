"""Filesystem fault boundaries for completion commits and public file reads."""
import copy
import hashlib
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from veriloggym import DatasetBatch, GymError
from veriloggym.completions import ExternalCompletionSession
from veriloggym.request_store import RequestJournal, read_request
from veriloggym import feedback_packages as packages
from veriloggym import request_store


def session(root, mode):
    batch = DatasetBatch({'schema_version': 1, 'batch_id': 'batch-fixture',
        'dataset': {'id': 'fixture', 'sha256': 'a' * 64}, 'dataset_usage': 'training',
        'split': 'train', 'batch_index': 0, 'sampling_seed': 1, 'requested_batch_size': 1,
        'replacement': False, 'eda_scope': ['rtl-simulation'], 'items': [
            {'item_index': 0, 'instance_id': 'demo--subdesigns--core--tasks--rtl--instances--case',
             'definition_sha256': 'b' * 64}]})
    value = ExternalCompletionSession.__new__(ExternalCompletionSession)
    value.lock, value.state = threading.RLock(), SimpleNamespace(closed=False)
    value.batch, value.completion_mode, value.finished = batch, mode, {}
    value.max_rounds = value.candidates_per_round = 1
    value.include_diff = False
    value.workspaces = {0: SimpleNamespace(work_id='work-fixture', metadata={},
        **{key: batch.items[0][key] for key in ('instance_id', 'definition_sha256')})}
    # This fixture isolates publication commits; candidate/EDA verification is
    # exercised through real Records in test_workspace_interaction.
    value._check_item_idle = lambda _: None
    value.journal = RequestJournal(root, batch.document, 'fixture', {
        'max_rounds': 1, 'stop_score': None, 'jobs': 1, 'operation_jobs': 1,
        'model_timeout_seconds': None, 'feedback_options': {'include_candidate_diff': False}})
    value.request_id = value.journal.request_id
    if mode == 'independent':
        value.journal.document['completion_mode'] = mode
    value.journal.start_item(0)
    trajectory = {'schema_version': 1, 'work_id': 'work-fixture', 'terminal_record_id': 'submission-fixture',
                  **{k: batch.items[0][k] for k in ('instance_id', 'definition_sha256')}}
    round_result = {'round_index': 0, 'step_index': 0, 'call_id': 'default',
        'record_id': 'submission-fixture', 'parent_record_id': None,
        'candidate_state_sha256': 'c' * 64, 'model_adapter_id': 'fixture', 'model_exit_code': 0,
        'model_timed_out': False, 'eda_run_id': 'run-fixture', 'score': 1, 'text': 'fixture',
        'failure_kind': None, 'executions': [{'operation': 'rtl-simulation', 'execution_id': 'execution-fixture',
            'status': 'completed', 'score': 1, 'failure_kind': None}]}
    result = {'submission_id': 'submission-fixture', 'item_index': 0, 'round_index': 0,
        'group_id': 'group-fixture', 'generation_index': 1, 'score': 1, 'text': 'fixture',
        'failure_kind': None, 'trajectory': trajectory, 'eda_run_id': 'run-fixture',
        'feedback_id': 'feedback-fixture', 'score_range': {'minimum': 0, 'maximum': 1},
        'request_id': value.journal.request_id, 'round': round_result, 'parent_submission_id': None}
    value.results = {'submission-fixture': ('payload-sha', result)}
    value._item_records = lambda _: {'submission-fixture': (SimpleNamespace(record_id='submission-fixture',
        metadata=dict(step_index=0, created_at='fixture', parent_record_id=None)), None)}
    value._completed_result = lambda *args: result
    return value


class CompletionCommitTests(unittest.TestCase):
    def test_retry_each_commit_boundary_without_changing_feedback(self):
        for boundary in ('item-index', 'feedback', 'batch-index'):
            with self.subTest(boundary=boundary), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                value = session(root, 'selected-branch')
                finish = lambda: value.finish_item(0, 'submission-fixture')
                write = request_store.atomic_write_yaml
                def interrupted(path, document, kind):
                    matches = (boundary == 'feedback' and path.name == 'feedback.yaml' or
                        boundary == 'batch-index' and path.name == 'request.yaml' and document['status'] == 'completed' or
                        boundary == 'item-index' and path.name == 'request.yaml')
                    if matches:
                        raise OSError('injected commit interruption')
                    return write(path, document, kind)
                with patch.object(value, '_check_result'), patch.object(request_store, 'atomic_write_yaml', side_effect=interrupted):
                    with self.assertRaises(OSError):
                        finish()
                self.assertEqual(read_request(value.journal.request_id, root)['status'], 'running')
                target = value.journal.directory / 'feedback.yaml'
                saved = target.read_bytes() if target.exists() else None
                with patch.object(value, '_check_result'):
                    result = finish()
                    self.assertEqual(finish(), result)
                published = read_request(value.journal.request_id, root)
                self.assertEqual(published['status'], 'completed')
                self.assertEqual(published['feedback']['items'][0], result)
                if saved is not None:
                    self.assertEqual(target.read_bytes(), saved)
                with self.assertRaises(GymError):
                    value.finish_item(0, 'different-submission')

    def test_independent_close_retries_before_and_after_ack_without_aggregate_feedback(self):
        for committed in (False, True):
            with self.subTest(committed=committed), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                value = session(root, 'independent')
                original_results = copy.deepcopy(value.results)
                write = request_store.atomic_write_yaml
                def interrupted(path, document, kind):
                    if document.get('status') == 'closed':
                        if committed:
                            write(path, document, kind)
                        raise OSError('injected context-close interruption')
                    return write(path, document, kind)
                with patch.object(request_store, 'atomic_write_yaml', side_effect=interrupted):
                    with self.assertRaises(OSError):
                        value.finish_context()
                visible = read_request(value.journal.request_id, root)
                self.assertEqual(visible['status'], 'closed' if committed else 'running')
                expected_timing = copy.deepcopy(value.journal.document['timing'])
                result = value.finish_context()
                self.assertEqual(value.finish_context(), result)
                self.assertEqual(result, dict(request_id=value.request_id, status='closed'))
                published = read_request(value.request_id, root)
                self.assertEqual(published['status'], 'closed')
                self.assertEqual(published['timing'], expected_timing)
                self.assertIsNone(published['feedback'])
                self.assertNotIn('selection', published['items'][0])
                self.assertNotIn('score', published['items'][0])
                self.assertFalse((value.journal.directory / 'feedback.yaml').exists())
                self.assertEqual(value.results, original_results)
                with self.assertRaises(GymError):
                    value.finish_item(0, 'submission-fixture')

    def test_independent_close_accepts_sparse_results_but_rejects_active_work(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            value = session(root, 'independent')
            value.max_rounds, value.candidates_per_round = 2, 16
            before = copy.deepcopy(value.results)  # Only one independently committed candidate.
            with patch.object(value, '_check_item_idle', side_effect=GymError('active candidate')):
                with self.assertRaisesRegex(GymError, 'active candidate'):
                    value.finish_context()
            self.assertEqual(read_request(value.request_id, root)['status'], 'running')
            value.finish_context()
            view = read_request(value.request_id, root)
            self.assertEqual(view['status'], 'closed')
            self.assertIsNone(view['feedback'])
            self.assertEqual(value.results, before)
            self.assertEqual(value.finished, {})


class FeedbackReadTests(unittest.TestCase):
    def test_single_read_does_not_touch_unrelated_attachments_and_rejects_tampering(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'files').mkdir()
            data = b'hello'
            target = root / 'files/note.txt'
            target.write_bytes(data)
            row = {'path': 'note.txt', 'media_type': 'text/plain', 'availability': 'available',
                   'sha256': hashlib.sha256(data).hexdigest(), 'size_bytes': len(data)}
            unrelated = {**row, 'path': 'large.bin'}
            (root / 'files/large.bin').write_bytes(b'x' * 1024 * 1024)
            manifest = {'files': [row, unrelated]}
            with patch.object(packages, '_request_bundle', return_value=(root, manifest)), \
                    patch.object(packages, 'sha256_file', side_effect=AssertionError('unrelated or duplicate hash')):
                self.assertEqual(packages.read_feedback_file('request-fixture', 'note.txt')['content'], 'hello')
                target.write_bytes(b'wrong')
                self.assertEqual(packages.read_feedback_file('request-fixture', 'note.txt')['status'], 'corrupt')
                target.unlink()
                target.symlink_to(root / 'files/large.bin')
                self.assertEqual(packages.read_feedback_file('request-fixture', 'note.txt')['status'], 'corrupt')
                target.unlink()
                self.assertEqual(packages.read_feedback_file('request-fixture', 'note.txt')['status'], 'unavailable')
                self.assertEqual(packages.read_feedback_file('request-fixture', '../secret')['status'], 'denied')

    def test_collection_reads_request_once_for_multiple_bundles(self):
        with tempfile.TemporaryDirectory() as tmp:
            request = {'request_id': 'request-fixture', 'status': 'completed', 'feedback': {'items': [
                {'rounds': [{'feedback_bundle': {}} for _ in range(8)]}]}}
            manifest = {'keep_files': True, 'expires_at': None}
            with patch('veriloggym.request_store.read_request', return_value=copy.deepcopy(request)) as read, \
                    patch.object(packages, '_bundle_from_request', return_value=(Path(tmp), manifest)) as bundle:
                self.assertEqual(packages.collect_feedback_files('request-fixture', workspaces_root=tmp)['errors'], [])
                read.assert_called_once()
                self.assertEqual(bundle.call_count, 8)


if __name__ == '__main__':
    unittest.main()
