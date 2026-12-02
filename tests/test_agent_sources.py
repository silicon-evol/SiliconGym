"""Public source copies are Instance-selected ranges, never private asset mounts."""
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from veriloggym._runtime import protocol_runtime as runtime
from veriloggym._runtime import validate_protocol_schema as protocol
from veriloggym.agent import BubblewrapAgentExecutor


class AgentSourceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix='vg-public-copy-')
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.assets = self.root / 'data/designs/unit/assets'
        self.source = self.assets / 'public'
        self.source.mkdir(parents=True)
        (self.source / 'public.sv').write_text('public-rtl')
        (self.assets / 'answer.sv').write_text('hidden-answer')
        self.record = self.root / 'record'
        for name in ('agent/files', 'agent/scratch', 'runfiles', 'feedback'):
            (self.record / name).mkdir(parents=True, exist_ok=True)
        self.workspace = SimpleNamespace(assets_dir=self.assets, subdesign_dir=self.root / 'subdesign',
            task_dir=self.root / 'task', instance_dir=self.root / 'instance')
        self.binding = dict(guest_path='/source/ip', scope='design', relative_path='public',
                            access='read-only', purpose='source-context')
        # The checked Definition's joined Instance view, as initialize_record passes it.
        self.manifest = {'agent_interface_document': {'sources': [self.binding]}}
        mocking = patch.object(runtime, 'REPO_ROOT', self.root)
        mocking.start()
        self.addCleanup(mocking.stop)

    def copy(self):
        rows = runtime._copy_agent_sources(self.record, runtime._agent_access_rows(self.workspace, self.manifest))
        runtime._write_agent_access(self.record, rows)
        return rows

    def test_range_copy_is_independent_and_only_record_paths_are_mounted(self):
        (self.source / 'local-link').symlink_to('public.sv')
        rows = self.copy()
        copied = self.record / 'agent/source/ip/public.sv'
        self.assertEqual(copied.read_text(), 'public-rtl')
        self.assertNotEqual(copied.stat().st_ino, (self.source / 'public.sv').stat().st_ino)
        (self.source / 'public.sv').write_text('original-changed')
        self.assertEqual((copied.parent / 'local-link').read_text(), 'public-rtl')
        self.assertFalse((copied.parent / 'answer.sv').exists())
        self.assertTrue(all(row[1] == 'record' for row in rows))
        executor = object.__new__(BubblewrapAgentExecutor)
        context = SimpleNamespace(record_dir=self.record, runfiles_dir=self.record / 'runfiles', record_id='unit')
        self.assertTrue(all(path.is_relative_to(self.record) for _, path, _ in executor._mounts(context)))
        rows[-1] = ('/source/ip', 'record', 'agent/files', 'read-only', 'forged')
        runtime._write_agent_access(self.record, rows)
        with self.assertRaises(ValueError):
            executor._mounts(context)

    def test_source_root_and_single_file_bindings(self):
        self.binding.update(guest_path='/source', relative_path='public/public.sv')
        self.copy()
        self.assertEqual((self.record / 'agent/source').read_text(), 'public-rtl')

    def test_links_into_undeclared_sibling_absolute_and_dangling_are_rejected(self):
        for target in ('../answer.sv', str(self.source / 'public.sv'), 'missing'):
            with self.subTest(target=target):
                link = self.source / 'link'
                link.symlink_to(target)
                try:
                    with self.assertRaises((ValueError, OSError)):
                        self.copy()
                finally:
                    link.unlink()

    def test_symbolic_range_root_and_special_files_are_rejected(self):
        (self.assets / 'redirect').symlink_to('public')
        self.binding['relative_path'] = 'redirect/public.sv'
        with self.assertRaises(ValueError):
            self.copy()
        self.binding['relative_path'] = 'public'
        os.mkfifo(self.source / 'pipe')
        with self.assertRaises(ValueError):
            self.copy()

    def test_overlapping_guest_ranges_are_rejected(self):
        document = dict(files=[], candidate={'files': []}, sources=[dict(guest_path=path)
            for path in ('/source/a', '/source/a-x', '/source/a/b')])
        with self.assertRaises(protocol.ProtocolValidationError):
            protocol._validate_agent_interface(document)


if __name__ == '__main__':
    unittest.main()
