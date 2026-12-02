"""Bounded public exports for trainers with no private Instance/Registry copy."""
import hashlib
from contextlib import nullcontext
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from veriloggym._runtime import file_io
from veriloggym._runtime import protocol_runtime as runtime
from veriloggym import ExternalCompletionSession, GymError


class CompletionInputTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='vg-public-inputs-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.instance = self.root / 'data/designs/unit/subdesigns/core/tasks/rtl/instances/reference'
        self.public = self.instance / 'agent-files'
        self.public.mkdir(parents=True)
        self.task = self.public / 'task.md'
        self.task.write_text('Public specification\n', encoding='utf-8')
        self.definition = dict(agent_files=[dict(path=self.logical(self.task), sha256=self.sha(self.task))],
                               candidate_contract=dict(files=['result.sv']))
        self.item = dict(item_index=0, instance_id='unit--core', definition_sha256='a' * 64)
        self.session = ExternalCompletionSession.__new__(ExternalCompletionSession)
        self.session.request_id = 'public-request'
        self.session.batch = SimpleNamespace(items=[self.item], document=dict(items=[self.item],
            eda_config=dict(private_configuration='do-not-export')))
        self.session.workspaces = {0: SimpleNamespace(instance_dir=self.instance)}
        self.session.max_rounds = 2
        self.session.candidates_per_round = 1
        self.rows = []
        for target in (patch.object(runtime, 'REPO_ROOT', self.root),
                       patch.object(runtime, 'load_document', return_value=self.definition),
                       patch.object(runtime, '_agent_access_rows', side_effect=lambda _workspace, _instance: self.rows),
                       patch.object(runtime.score_policy, 'fields', return_value={})):
            target.start()
            self.addCleanup(target.stop)

    def logical(self, path):
        return path.relative_to(self.root / 'data').as_posix()

    @staticmethod
    def sha(path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def source(self, directory=False):
        path = self.root / 'data/designs/unit/assets/public-source'
        path.parent.mkdir(parents=True, exist_ok=True)
        if directory:
            path.mkdir()
        else:
            path.write_text('module public_top; endmodule\n')
        self.rows.append(('/source/design', 'data', self.logical(path), 'read-only', 'source-context'))
        return path

    def test_export_only_authorized_text_and_no_eda_config(self):
        source = self.source()
        (self.instance / 'oracle').mkdir()
        (self.instance / 'oracle/answer.sv').write_text('PRIVATE-ANSWER')
        result = self.session.export_inputs()
        self.assertNotIn('eda_config', result['batch'])
        self.assertIn('eda_config', self.session.batch.document)
        self.assertEqual([row['path'] for row in result['items'][0]['files']],
                         ['/task/task.md', '/source/design'])
        self.assertEqual(result['items'][0]['files'][1]['sha256'], self.sha(source))
        self.assertEqual(result['items'][0]['candidate_contract'], self.definition['candidate_contract'])
        self.assertNotIn('PRIVATE-ANSWER', str(result))
        self.assertNotIn(str(self.root), str(result))

    def test_content_and_digest_come_from_one_read(self):
        original = file_io.read_document_bytes
        def replace_after_read(path, **options):
            result = original(path, **options)
            path.write_text('Replaced after the successful read')
            return result
        with patch.object(file_io, 'read_document_bytes', side_effect=replace_after_read) as read:
            result = self.session.export_inputs()['items'][0]['files'][0]
        self.assertEqual(read.call_count, 1)
        self.assertEqual(result['content'], 'Public specification\n')
        self.assertEqual(hashlib.sha256(result['content'].encode()).hexdigest(), result['sha256'])

    def test_agent_export_lists_ranges_without_reading_source_bytes(self):
        path = self.source(directory=True)
        (path / 'binary.bin').write_bytes(b'\xff' * 1024)
        original = file_io.read_document_bytes
        with patch.object(file_io, 'read_document_bytes', wraps=original) as read:
            result = self.session.export_inputs(include_source_contents=False, max_bytes=64, max_files=1)
        self.assertEqual(read.call_count, 1)
        item = result['items'][0]
        self.assertEqual([row['path'] for row in item['files']], ['/task/task.md'])
        self.assertEqual(item['source_ranges'], [dict(path='/source/design', access='read-only', purpose='source-context')])
        self.assertNotIn(str(self.root), str(result))

    def test_capture_uses_accepted_mapping_not_later_caller_mutation(self):
        self.session.state = SimpleNamespace(closed=False)
        self.session.batch.batch_id = 'input-fixture'
        self.session.batch.document['batch_index'] = 0
        workspace = self.session.workspaces[0]
        workspace.instance_id = 'unit--core'
        workspace.definition_sha256 = 'a' * 64
        workspace.work_id = 'input-work'
        workspace.records_dir = self.root / 'records'
        self.session.gym = SimpleNamespace(_storage_writer=lambda *args, **kwargs: nullcontext())
        record = SimpleNamespace(record_id='candidate', workspace=workspace)
        self.session.journal = SimpleNamespace(attach=lambda *args: None, document={'status': 'running'})
        self.session.controls = {0: SimpleNamespace(edit=lambda *_: nullcontext(), complete=lambda *_: None)}
        files = {'result.sv': 'original accepted candidate'}
        def reserve(*args, **kwargs):
            files['result.sv'] = 'changed by caller after admission'
            return workspace, None, None
        with patch.object(self.session, '_reserve_completion', side_effect=reserve), \
             patch.object(self.session, '_prepare_completion_record', return_value=record), \
             patch.object(self.session, '_capture_files_and_seal', return_value=('b' * 64, None)) as capture, \
             patch.object(self.session, '_save_model_completion') as save:
            self.session.submit_candidate(submission_id='candidate', item_index=0, round_index=0,
                generation_index=1, group_id='group', files=files, prompt=[], response='',
                model_started_at=None, model_finished_at=None, model_elapsed_seconds=None,
                sample_id='sample', generation_id='generation')
        accepted = {'result.sv': 'original accepted candidate'}
        self.assertEqual(capture.call_args.args[1], accepted)
        self.assertEqual(save.call_args.args[2]['files'], accepted)

    def test_modified_public_definition_is_rejected(self):
        self.task.write_text('Changed specification')
        with self.assertRaisesRegex(ValueError, 'hash mismatch'):
            self.session.export_inputs()

    def test_utf8_byte_budget_preserves_crlf_and_exact_hash(self):
        data = '公开题目\r\n'.encode('utf-8')
        self.task.write_bytes(data)
        self.definition['agent_files'][0]['sha256'] = hashlib.sha256(data).hexdigest()
        result = self.session.export_inputs(max_bytes=len(data))['items'][0]['files'][0]
        self.assertEqual(result['content'].encode('utf-8'), data)
        self.assertEqual(result['sha256'], hashlib.sha256(data).hexdigest())
        with self.assertRaises(ValueError):
            self.session.export_inputs(max_bytes=len(data) - 1)

    def test_file_and_total_byte_limits_include_utf8_across_items(self):
        source = self.source()
        size = self.task.stat().st_size + source.stat().st_size
        self.session.export_inputs(max_bytes=size, max_files=2)
        with self.assertRaises(ValueError):
            self.session.export_inputs(max_bytes=size - 1)
        with self.assertRaisesRegex(GymError, 'file count'):
            self.session.export_inputs(max_files=1)
        self.session.batch.items.append(self.item | {'item_index': 1})
        self.session.workspaces[1] = self.session.workspaces[0]
        with self.assertRaises(ValueError):
            self.session.export_inputs(max_bytes=size)

    def test_limits_reject_boolean_zero_negative_and_non_integer(self):
        for value in (True, 0, -1, 1.5, '100'):
            for name in ('max_bytes', 'max_files'):
                with self.subTest(name=name, value=value), self.assertRaises(GymError):
                    self.session.export_inputs(**{name: value})

    def test_symbolic_public_file_or_ancestor_is_rejected(self):
        self.task.rename(self.instance / 'private-task.md')
        self.task.symlink_to(self.instance / 'private-task.md')
        with self.assertRaisesRegex(ValueError, 'symbolic'):
            self.session.export_inputs()
        self.task.unlink()
        self.task.write_text('Public specification\n')
        self.public.rename(self.instance / 'real-public')
        self.public.symlink_to(self.instance / 'real-public', target_is_directory=True)
        with self.assertRaisesRegex(ValueError, 'symbolic'):
            self.session.export_inputs()

    def test_source_directory_is_bounded_and_deterministic(self):
        source = self.source(directory=True)
        for name in ('z.sv', 'a.sv'):
            (source / name).write_text(name)
        result = self.session.export_inputs(max_files=3)
        self.assertEqual([row['path'] for row in result['items'][0]['files']],
                         ['/task/task.md', '/source/design/a.sv', '/source/design/z.sv'])
        with self.assertRaisesRegex(GymError, 'file count'):
            self.session.export_inputs(max_files=2)

    def test_symbolic_source_root_and_descendant_are_rejected(self):
        source = self.source(directory=True)
        target = self.instance / 'private'
        target.mkdir()
        (target / 'hidden.sv').write_text('PRIVATE-ANSWER')
        (source / 'link').symlink_to(target, target_is_directory=True)
        with self.assertRaisesRegex(GymError, 'symlinks'):
            self.session.export_inputs()
        (source / 'link').unlink()
        source.rmdir()
        source.symlink_to(target, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, 'symbolic'):
            self.session.export_inputs()

    def test_public_source_rejects_special_and_non_text_files(self):
        import os
        source = self.source(directory=True)
        special = source / 'pipe'
        os.mkfifo(special)
        with self.assertRaisesRegex(ValueError, 'non-regular'):
            self.session.export_inputs()
        special.unlink()
        (source / 'binary').write_bytes(b'\xff')
        with self.assertRaises(UnicodeDecodeError):
            self.session.export_inputs()


if __name__ == '__main__':
    unittest.main()
