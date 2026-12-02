"""Cold-process guards for library identity and lower-level dependency boundaries."""
from __future__ import annotations

import ast
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[1]


class ArchitectureImportTests(unittest.TestCase):
    def test_standalone_commands_do_not_import_an_installed_scripts_package(self):
        # Direct-file launch puts ROOT/scripts, not ROOT, on sys.path. A real
        # training image contains an unrelated site-packages/scripts package.
        with tempfile.TemporaryDirectory(prefix='vg-foreign-scripts-') as temporary:
            directory = Path(temporary)
            package = directory / 'scripts'
            package.mkdir()
            marker = directory / 'foreign-imported'
            (package / '__init__.py').write_text(
                f'from pathlib import Path\nPath({str(marker)!r}).touch()\n')
            environment = dict(os.environ, PYTHONPATH=str(directory), PYTHONDONTWRITEBYTECODE='1')
            for script, code, message in (
                    ('host_process.py', 1, 'Expected serve DIRECTORY'),
                    ('durable_process.py', 0, 'usage:'),
                    ('validate_protocol_schema.py', 0, 'usage:')):
                with self.subTest(script=script):
                    result = subprocess.run([sys.executable, str(ROOT / 'scripts' / script), '--help'],
                        cwd=directory, env=environment, text=True, capture_output=True, timeout=30)
                    self.assertEqual(result.returncode, code, result.stderr)
                    self.assertIn(message, result.stdout + result.stderr)
                    self.assertFalse(marker.exists(), 'imported an unrelated scripts package')

    def fresh(self, source, *arguments):
        environment = dict(os.environ)
        environment.pop('PYTHONPATH', None)
        environment.pop('VG_REPO_ROOT', None)
        environment['PYTHONDONTWRITEBYTECODE'] = '1'
        result = subprocess.run(
            [sys.executable, '-c', textwrap.dedent(source), *arguments],
            cwd=ROOT, env=environment, text=True, capture_output=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_contracts_and_public_package_import_without_runtime_or_schema_io(self):
        self.fresh('''
            import sys
            import veriloggym
            from veriloggym import contracts
            contracts.validate_relative_path('rtl/main.sv', 'path')
            assert 'Gym' in dir(veriloggym)
            assert {'Gym', 'ExternalCompletionSession', 'RemoteGymClient'} <= set(veriloggym.__all__)
            assert not any(name in sys.modules for name in (
                'veriloggym.api', 'veriloggym._backend', 'yaml', 'jsonschema',
                'veriloggym._runtime.protocol_runtime', 'veriloggym._runtime.validate_protocol_schema'))
        ''')

    def test_lazy_exports_preserve_all_public_objects(self):
        self.fresh('''
            import importlib
            import veriloggym
            for name in veriloggym.__all__:
                owner = importlib.import_module('veriloggym.' + veriloggym._EXPORT_MODULES[name])
                assert getattr(veriloggym, name) is getattr(owner, name), name
            try:
                veriloggym.unknown_export
            except AttributeError:
                pass
            else:
                raise AssertionError('unknown export was accepted')
        ''')

    def test_both_script_import_orders_have_one_module_and_exception_identity(self):
        for name in ('protocol_runtime', 'validate_protocol_schema', 'build_dataset',
                     'eda_scheduler', 'configuration_resolver'):
            for first, second in ((name, 'veriloggym._runtime.' + name), ('veriloggym._runtime.' + name, name)):
                with self.subTest(first=first):
                    self.fresh('''
                        import importlib, sys
                        sys.path.insert(0, 'scripts')
                        a = importlib.import_module(sys.argv[1])
                        b = importlib.import_module(sys.argv[2])
                        assert a is b
                        if hasattr(a, 'ProtocolValidationError'):
                            try:
                                raise a.ProtocolValidationError('probe')
                            except b.ProtocolValidationError:
                                pass
                    ''', first, second)

    def test_isolated_validator_can_be_first_import_without_registering_an_alias(self):
        self.fresh('''
            import importlib.util, sys
            spec = importlib.util.spec_from_file_location('isolated_protocol', 'scripts/validate_protocol_schema.py')
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            module.validate_document('feedback-composition', {'schema_version': 1, 'files': [
                {'path': 'note.txt', 'kind': 'text', 'media_type': 'text/plain', 'text': 'ok'}]})
            assert 'veriloggym._runtime.validate_protocol_schema' not in sys.modules
            assert 'veriloggym.api' not in sys.modules
        ''')

    def test_feedback_composition_and_bundle_validation_do_not_load_publisher(self):
        self.fresh('''
            import copy, sys
            from veriloggym._runtime import validate_protocol_schema as protocol
            composition = {'schema_version': 1, 'files': [
                {'path': 'note.txt', 'kind': 'text', 'media_type': 'text/plain', 'text': 'ok'}]}
            bundle = dict(schema_version=1, feedback_id='feedback-'+'a'*24,
                request_id='request', work_id='work', record_id='record', eda_run_id='eda', round_index=0,
                created_at='2026-09-23T00:00:00Z',
                instance_id='demo--subdesigns--unit--tasks--rtl--instances--one',
                definition_sha256='a'*64, candidate_state_sha256='b'*64, composition_sha256='c'*64,
                keep_files=True, expires_at=None, files=[dict(path='note.txt', media_type='text/plain',
                availability='available', reason=None, size_bytes=2, sha256='d'*64, source={}, waveform=None)])
            protocol.validate_document('feedback-composition', composition)
            protocol.validate_document('feedback-bundle', bundle)
            invalid = copy.deepcopy(bundle)
            invalid['files'][0]['sha256'] = None
            try:
                protocol.validate_document('feedback-bundle', invalid)
            except protocol.ProtocolValidationError as exc:
                assert 'availability differs' in str(exc)
            else:
                raise AssertionError('inconsistent available file accepted')
            assert not any(name in sys.modules for name in (
                'veriloggym.api', 'veriloggym._backend', 'veriloggym.feedback_packages',
                'veriloggym._runtime.protocol_runtime', 'protocol_runtime', 'veriloggym._runtime.eda_scheduler', 'eda_scheduler'))
        ''')

    def test_runtime_path_guards_are_independent_of_schema_engine(self):
        self.fresh('''
            import sys
            from veriloggym import contracts
            contracts.require_relative_path('candidate', 'rtl/main.sv')
            for path in ('../oracle', '/absolute', 'a//b', 'a/./b', 'a\\\\b', 'a\\tb'):
                try:
                    contracts.require_relative_path('candidate', path)
                except contracts.RuntimeProtocolError:
                    pass
                else:
                    raise AssertionError(path)
            assert 'veriloggym._runtime.validate_protocol_schema' not in sys.modules
            assert 'veriloggym.api' not in sys.modules
        ''')

    def test_registry_reader_and_builder_do_not_load_dataset_policy(self):
        self.fresh('''
            import sys, tempfile
            from pathlib import Path
            from veriloggym import registry
            assert not any(name in sys.modules for name in (
                'veriloggym._runtime.build_dataset', 'veriloggym._runtime.validate_protocol_schema', 'veriloggym.api'))
            from veriloggym._runtime import instance_definition as builder
            row = ['1', 'demo--subdesigns--unit--tasks--rtl--instances--one', 'a'*64,
                   'designs/demo/subdesigns/unit/tasks/rtl/instances/one', 'true',
                   'rtl-generation', 'rtl-simulation', 'rtl-simulation']
            data = '\\t'.join(registry.REGISTRY_HEADER)+'\\n'+'\\t'.join(row)+'\\n'
            with tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                path = directory/'instances.tsv'
                path.write_text(data)
                entry = registry.load_registry(path)[row[1]]
                assert entry.subdesign_key == ('demo', 'unit')
                path.write_text(data+'\\t'.join(row)+'\\n')
                try:
                    builder.check_instance_entry(directory, directory, row[1])
                except builder.RegistryError as exc:
                    assert 'duplicate ID' in str(exc)
                else:
                    raise AssertionError('duplicate Registry was accepted')
            assert 'veriloggym._runtime.build_dataset' not in sys.modules
            assert 'build_dataset' not in sys.modules
        ''')

    def test_dataset_reader_preserves_dataset_errors_and_shared_entry_type(self):
        self.fresh('''
            import tempfile
            from pathlib import Path
            from veriloggym._runtime import build_dataset
            from veriloggym import registry, dataset_registry
            assert build_dataset.RegistryInstance is registry.RegistryInstance
            with tempfile.TemporaryDirectory() as temporary:
                try:
                    dataset_registry.load_registry(Path(temporary)/'missing.tsv')
                except build_dataset.DatasetError as exc:
                    assert 'source release contains no Instance data' in str(exc)
                else:
                    raise AssertionError('missing Registry was accepted')
        ''')

    def test_dataset_and_model_types_do_not_load_execution_or_dataset_cli(self):
        self.fresh("""
            import sys
            from veriloggym import Dataset, DatasetBatch, CommandModelAdapter, GymRun, GymError
            from veriloggym.types import ModelContext
            assert not any(name in sys.modules for name in (
                'veriloggym.api', 'veriloggym._backend', 'veriloggym._runtime.build_dataset',
                'veriloggym._runtime.protocol_runtime', 'veriloggym._runtime.eda_scheduler',
                'veriloggym._runtime.environment_runtime', 'veriloggym._runtime.durable_runtime'))
        """)

    def test_readonly_functions_are_owned_by_their_query_modules(self):
        self.fresh("""
            import sys
            from veriloggym import load_request, load_trajectory
            from veriloggym.completion_state import read_completion_result
            from veriloggym.trajectory import read_agent_edit
            assert load_request.__module__ == 'veriloggym.request_store'
            assert load_trajectory.__module__ == 'veriloggym.trajectory'
            assert not any(name in sys.modules for name in (
                'veriloggym.api', 'veriloggym._backend', 'veriloggym._runtime.build_dataset',
                'veriloggym._runtime.protocol_runtime', 'veriloggym._runtime.eda_scheduler', 'veriloggym._runtime.environment_runtime',
                'veriloggym._runtime.durable_runtime', 'veriloggym.registry', 'veriloggym.dataset_registry'))
        """)

    def test_core_source_uses_qualified_backend_imports(self):
        names = [line for line in (ROOT/'release/public-files.txt').read_text().splitlines()
                 if line.endswith('.py') and not line.startswith('#')]
        backends = {Path(name).stem for name in names if Path(name).parent == Path('scripts')}
        backends.discard('_bootstrap')  # Direct-file compatibility fallback only.
        for name in names:
            with self.subTest(path=name):
                for node in ast.walk(ast.parse((ROOT/name).read_text())):
                    if isinstance(node, ast.ImportFrom):
                        self.assertNotIn(node.module, ('_backend', 'veriloggym._backend'))
                    if isinstance(node, ast.Import):
                        self.assertFalse({a.name for a in node.names} & backends)
                    elif isinstance(node, ast.ImportFrom) and not node.level:
                        self.assertNotIn(node.module, backends)


if __name__ == '__main__':
    unittest.main()
