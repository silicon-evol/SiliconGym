"""Host Python identity is independent of cwd/PATH and doesn't leak credentials."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from veriloggym import Gym
from veriloggym._runtime import eda_scheduler
from veriloggym._runtime.trusted_host_environment import minimal_environment


class HostEnvironmentTests(unittest.TestCase):
    def binding_request(self, binding):
        root=eda_scheduler.REPO_ROOT
        return dict(execution_dir=str(root/'build/unit-execution'), record_dir=str(root/'build/unit-record'),
            resolved_configuration={'environment':{'VG_TOOL_RUNTIME_BINDING_JSON':'untrusted-config'}},
            runtime_paths=dict(tool_runtime_binding=binding,source_dir=str(root),runtime_dir='/tmp/private-test',prepared_exports={},
                container_image_id=None,runtime_environment={key:'/tmp/private-test' for key in
                    ('HOME','XDG_CACHE_HOME','XDG_CONFIG_HOME','TMPDIR','CACHE_ROOT','BUILD_ROOT')}),
            **{key:key for key in ('work_id','record_id','eda_run_id','execution_id','operation','work_dir',
                'design_dir','subdesign_dir','task_dir','instance_dir','resolved_configuration_path')},
            repo_root=str(root),input_artifacts=[])

    def test_runtime_binding_is_reserved_after_configuration_env_merge(self):
        reference={'path':'build/pool/pool.json','sha256':'a'*64}
        worker=eda_scheduler.ExternalOperationWorker(eda_scheduler.REPO_ROOT/'scripts/operation_worker.py')
        for binding in (None,reference):
            with self.subTest(binding=binding),patch.dict(os.environ,VG_TOOL_RUNTIME_BINDING_JSON='ambient-spoof'), \
                    patch.object(eda_scheduler.durable_process,'run',side_effect=RuntimeError('probe-stop')) as run:
                with self.assertRaisesRegex(RuntimeError,'probe-stop'):
                    worker(self.binding_request(binding))
                actual=run.call_args.kwargs['environment']
                if binding is None:self.assertNotIn('VG_TOOL_RUNTIME_BINDING_JSON',actual)
                else:self.assertEqual(json.loads(actual['VG_TOOL_RUNTIME_BINDING_JSON']),reference)

    def test_binding_worker_rejects_a_different_deployment_root_before_dispatch(self):
        worker=eda_scheduler.ExternalOperationWorker(eda_scheduler.REPO_ROOT/'scripts/operation_worker.py')
        request=self.binding_request({'path':'build/pool/pool.json','sha256':'a'*64})
        request['repo_root']='/tmp/different-deployment'
        with patch.object(eda_scheduler.durable_process,'run',side_effect=AssertionError('No dispatch')):
            with self.assertRaisesRegex(ValueError,'deployment roots differ'):worker(request)

    def test_minimal_environment_does_not_inherit_secrets_or_python_overrides(self):
        variables = {'PATH': '/usr/bin:/bin', 'LANG': 'C', 'LC_ALL': 'C', 'TZ': 'UTC',
                     'TOKEN': 'must-not-leak', 'PYTHONPATH': '/untrusted', 'PYTHONHOME': '/untrusted'}
        with patch.dict(os.environ, variables, clear=True):
            environment = minimal_environment()
            self.assertEqual(set(environment), {'PATH', 'LANG', 'LC_ALL', 'TZ', 'PYTHONDONTWRITEBYTECODE'})
            self.assertEqual(environment['PYTHONDONTWRITEBYTECODE'], '1')
            self.assertEqual(environment, eda_scheduler._minimal_subprocess_environment())
            self.assertEqual(os.environ, variables)

    def test_wrong_path_python_does_not_replace_host_interpreter(self):
        with tempfile.TemporaryDirectory() as temporary:
            wrong = Path(temporary) / 'python3'
            wrong.write_text('#!/bin/sh\nexit 99\n')
            wrong.chmod(0o755)
            with patch.dict(os.environ, {'PATH': temporary + ':/usr/bin:/bin'}):
                result = subprocess.run(['/usr/bin/env', 'python3', '-c',
                    'import json,sys;print(json.dumps([sys.executable,sys.prefix,sys.dont_write_bytecode]))'],
                    env=minimal_environment(), capture_output=True, text=True, check=True)
            executable, prefix, no_bytecode = json.loads(result.stdout)
            self.assertEqual(Path(executable).parent, Path(sys.executable).parent)
            self.assertEqual(prefix, sys.prefix)
            self.assertTrue(no_bytecode)

    def test_virtualenv_parent_is_not_resolved_to_base_install(self):
        with patch('sys.executable', '/tmp/selected-venv/bin/python'):
            self.assertEqual(minimal_environment()['PATH'].split(os.pathsep)[0], '/tmp/selected-venv/bin')

    def test_agent_audit_setup_uses_the_same_selected_host_python(self):
        from veriloggym._runtime.audit_agent_view import _run_checked
        code = 'import json,os,sys;print(json.dumps([sys.prefix,os.getenv("CALLER_TOKEN")]))'
        with patch.dict(os.environ, {'PATH': '/usr/bin:/bin', 'CALLER_TOKEN': 'not-public'}):
            prefix, token = json.loads(_run_checked(['/usr/bin/env', 'python3', '-c', code]))
        self.assertEqual(prefix, sys.prefix)
        self.assertIsNone(token)

    def test_workspace_record_creation_does_not_spawn_a_cli(self):
        from veriloggym._runtime import protocol_runtime as runtime
        gym = Gym(workspaces_root=Path('/tmp/host-python-test'), registry=SimpleNamespace())
        context = SimpleNamespace(work_id='work')
        with patch('subprocess.run', side_effect=AssertionError('metadata must use library calls')), \
                patch.object(runtime, '_initialize_workspace', return_value=context) as workspace, \
                patch.object(runtime, 'initialize_record', return_value='record') as record:
            self.assertIs(gym._create_workspace(SimpleNamespace(directory='designs/d/subdesigns/s/tasks/t/instances/i')), context)
            workspace.assert_called_once_with('d', 's', 't', 'i', gym.workspaces_root,
                                             requested_work_id=None, retention_overrides=())
            self.assertEqual(gym._create_record('w', 'parent'), 'record')
            record.assert_called_once_with('w', gym.workspaces_root, parent_record_id='parent',
                requested_trajectory_id=None, new_trajectory=False, generation_group_id=None,
                generation_index=None, requested_record_id=None, inherit_candidate=True)


if __name__ == '__main__':
    unittest.main()
