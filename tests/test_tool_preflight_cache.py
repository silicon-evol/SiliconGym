"""Fixed-image probe reuse: fresh identity checks, process safety and evidence."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
import multiprocessing
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from veriloggym._runtime import protocol_runtime as runtime
from veriloggym._runtime import environment_runtime as env
from veriloggym._runtime import tool_preflight_cache as cache


def _validate_empty(value):
    if value != []:
        raise ValueError('expected empty version list')


def _process_probe(root, counter, output, entered=None):
    def probe():
        with counter.get_lock():
            counter.value += 1
        if entered is not None:
            entered.set()
            time.sleep(30)
        else:
            time.sleep(.05)
        return []
    _, receipt = cache.resolve(Path(root), {'fixture': 1}, probe, _validate_empty, still_current=lambda: True)
    output.put(receipt['mode'])


class ToolPreflightTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='vg-tool-preflight-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / 'cache'
        self.tool = {'id': 'fixed-fixture', 'sha256': 'a' * 64, 'kind': 'container',
                     'runtime_command': 'docker', 'image_reference': 'fixture:tag',
                     'image_id': 'sha256:' + 'a' * 64, 'execution_platform': 'linux/amd64',
                     'executables': ['python3', 'iverilog'],
                     'version_checks': [
                         {'tool_id': 'python', 'executable': 'python3', 'arguments': ['--version'], 'expected_contains': '3.12'},
                         {'tool_id': 'iverilog', 'executable': 'iverilog', 'arguments': ['-V'], 'expected_contains': '13.0'}]}
        self.backend = {'daemon': [10, 0, 0, 123], 'boot_id': 'fixture-boot'}
        self.actual_id = self.tool['image_id']
        self.platform = 'linux/amd64'
        self.inspect_code = self.probe_code = 0
        self.calls = []
        self.addCleanup(patch.stopall)
        patch.object(env.shutil, 'which', return_value='/usr/bin/docker').start()
        patch.object(env, '_probe_command', side_effect=self.command).start()
        patch.object(cache, 'local_docker_identity', side_effect=lambda _command: deepcopy(self.backend)).start()

    def command(self, args, **kwargs):
        self.calls.append(args)
        if args[1:3] == ['image', 'inspect']:
            return subprocess.CompletedProcess(args, self.inspect_code, self.actual_id + '\t' + self.platform, '')
        self.assertEqual(args[1], 'run')
        value = next((c['expected_contains'] for c in self.tool['version_checks'] if c['executable'] == args[-2]), '')
        return subprocess.CompletedProcess(args, self.probe_code, value, '')

    def run_preflight(self):
        audit = {}
        identity, versions = env._tool_preflight(self.tool, cache_dir=self.root, audit=audit)
        self.assertEqual(identity, self.tool['image_id'])
        return versions, audit

    def count(self, value):
        return sum(args[1] == value for args in self.calls)

    def test_cache_reuses_versions_but_inspects_every_image(self):
        first, a = self.run_preflight()
        second, b = self.run_preflight()
        self.assertEqual(first, second)
        self.assertEqual((a['mode'], b['mode']), ('executed', 'reused'))
        self.assertEqual(a['verified_at'], b['verified_at'])
        self.assertEqual(a['verification_sha256'], b['verification_sha256'])
        self.assertEqual(b['identity_check'], 'fresh')
        self.assertEqual((self.count('run'), self.count('image')), (3, 2))
        self.assertNotIn('fixture:tag', json.dumps(b))

    def test_unobservable_backend_is_uncached(self):
        self.backend = None
        for _ in range(2):
            _, result = self.run_preflight()
            self.assertEqual(result['mode'], 'executed')
            self.assertIsNone(result['cache_key_sha256'])
        self.assertEqual(self.count('run'), 6)
        self.assertFalse(self.root.exists())

    def test_local_tool_is_never_cached(self):
        tool = {**self.tool, 'kind': 'local'}
        with patch.object(env, '_probe_command', return_value=subprocess.CompletedProcess([], 0, '3.12 13.0', '')) as run:
            self.assertIsNone(env._tool_preflight(tool, cache_dir=self.root)[0])
            self.assertIsNone(env._tool_preflight(tool, cache_dir=self.root)[0])
            self.assertEqual(run.call_count, 4)
        self.assertFalse(self.root.exists())

    def test_missing_or_changed_image_cannot_hit(self):
        self.run_preflight()
        self.inspect_code = 1
        with self.assertRaises(env.EnvironmentPreflightError):
            self.run_preflight()
        self.inspect_code, self.actual_id = 0, 'sha256:' + 'b' * 64
        with self.assertRaises(env.EnvironmentPreflightError):
            self.run_preflight()
        self.assertEqual(self.count('run'), 3)

    def test_platform_mismatch_cannot_hit(self):
        self.run_preflight()
        self.platform = 'linux/arm64'
        with self.assertRaises(env.EnvironmentPreflightError):
            self.run_preflight()

    def test_config_image_and_daemon_changes_each_reprobe(self):
        self.run_preflight()
        self.tool['version_checks'][0]['expected_contains'] = '3.13'
        self.assertEqual(self.run_preflight()[1]['mode'], 'executed')
        self.actual_id = self.tool['image_id'] = 'sha256:' + 'b' * 64
        self.tool['sha256'] = 'b' * 64
        self.assertEqual(self.run_preflight()[1]['mode'], 'executed')
        self.backend['daemon'][-1] += 1
        self.assertEqual(self.run_preflight()[1]['mode'], 'executed')
        self.assertEqual(self.count('run'), 12)

    def test_failure_is_not_published_as_success(self):
        self.probe_code = 1
        with self.assertRaises(env.EnvironmentPreflightError):
            self.run_preflight()
        self.assertEqual(list(self.root.glob('*.json')), [])
        self.probe_code = 0
        self.assertEqual(self.run_preflight()[1]['mode'], 'executed')

    def test_concurrent_threads_probe_only_once(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            values = list(pool.map(lambda _: self.run_preflight()[1]['mode'], range(16)))
        self.assertEqual(values.count('executed'), 1)
        self.assertEqual((self.count('run'), self.count('image')), (3, 16))

    def test_corrupt_cache_is_not_a_match(self):
        self.run_preflight()
        path = next(self.root.glob('*.json'))
        value = json.loads(path.read_bytes())
        value['result']['verified_versions'][0]['observed_output'] = 'altered'
        path.write_text(json.dumps(value))
        with self.assertRaises(env.EnvironmentPreflightError):
            self.run_preflight()

    def test_semantically_wrong_cache_is_rejected_even_with_new_checksum(self):
        self.run_preflight()
        path = next(self.root.glob('*.json'))
        value = json.loads(path.read_bytes())
        value['result']['verified_versions'] = []
        value['result_sha256'] = runtime.sha256_bytes(cache.encode(value['result']))
        path.write_text(json.dumps(value))
        with self.assertRaises(env.EnvironmentPreflightError):
            self.run_preflight()

    def test_private_root_and_regular_receipt_required(self):
        other = self.root.parent / 'other'
        other.mkdir()
        self.root.symlink_to(other, target_is_directory=True)
        with self.assertRaises(env.EnvironmentPreflightError):
            self.run_preflight()
        self.assertEqual(list(other.iterdir()), [])

    def test_receipt_hardlink_rejected(self):
        self.run_preflight()
        path = next(self.root.glob('*.json'))
        os.link(path, self.root.parent / 'alias')
        with self.assertRaises(env.EnvironmentPreflightError):
            self.run_preflight()

    def test_saved_audit_binds_full_version_output(self):
        versions, receipt = self.run_preflight()
        tool = {'id': self.tool['id'], 'sha256': self.tool['sha256'], 'backend': 'container',
                'immutable_runtime_id': self.tool['image_id'], 'verified_versions': versions, 'preflight': receipt}
        env.verify_saved_image_manifest(self.root, {'tool_environment': tool})
        tool['verified_versions'][0]['observed_output'] = 'modified'
        with self.assertRaises(env.EnvironmentRuntimeError):
            env.verify_saved_image_manifest(self.root, {'tool_environment': tool})


class CacheProcessTests(unittest.TestCase):
    def test_receipt_hits_check_current_backend_without_serializing(self):
        with tempfile.TemporaryDirectory(prefix='vg-probe-parallel-hits-') as temp:
            root = Path(temp) / 'cache'
            cache.resolve(root, {}, lambda: [], _validate_empty, still_current=lambda: True)
            barrier = threading.Barrier(8, timeout=5)

            def current():
                barrier.wait()
                return True

            def hit(_):
                return cache.resolve(root, {}, self.fail, _validate_empty,
                                     still_current=current)[1]['mode']

            with ThreadPoolExecutor(max_workers=8) as pool:
                self.assertEqual(list(pool.map(hit, range(8))), ['reused'] * 8)

    def test_receipt_hit_still_rejects_backend_change(self):
        with tempfile.TemporaryDirectory(prefix='vg-probe-hit-changed-') as temp:
            root = Path(temp) / 'cache'
            cache.resolve(root, {}, lambda: [], _validate_empty, still_current=lambda: True)
            with self.assertRaisesRegex(cache.CacheError, 'backend changed'):
                cache.resolve(root, {}, self.fail, _validate_empty, still_current=lambda: False)

    def test_processes_share_one_successful_probe(self):
        with tempfile.TemporaryDirectory(prefix='vg-probe-processes-') as temp:
            ctx = multiprocessing.get_context('spawn')
            count, output = ctx.Value('i', 0), ctx.Queue()
            processes = [ctx.Process(target=_process_probe, args=(str(Path(temp) / 'cache'), count, output)) for _ in range(4)]
            for process in processes:
                process.start()
            for process in processes:
                process.join(20)
                if process.is_alive():
                    process.kill()
                    process.join()
                self.assertEqual(process.exitcode, 0)
            modes = [output.get(timeout=1) for _ in processes]
            self.assertEqual(count.value, 1)
            self.assertEqual(modes.count('executed'), 1)
            output.close()

    def test_crashed_owner_does_not_publish_success_or_leave_lock(self):
        with tempfile.TemporaryDirectory(prefix='vg-probe-crash-') as temp:
            root = Path(temp) / 'cache'
            ctx = multiprocessing.get_context('spawn')
            count, output, entered = ctx.Value('i', 0), ctx.Queue(), ctx.Event()
            process = ctx.Process(target=_process_probe, args=(str(root), count, output, entered))
            process.start()
            try:
                self.assertTrue(entered.wait(10))
            finally:
                process.terminate()
                process.join(10)
            self.assertFalse(list(root.glob('*.json')))
            _, receipt = cache.resolve(root, {'fixture': 1}, lambda: [], _validate_empty, still_current=lambda: True)
            self.assertEqual(receipt['mode'], 'executed')
            output.close()

    def test_backend_change_during_probe_is_not_cached(self):
        with tempfile.TemporaryDirectory(prefix='vg-probe-race-') as temp:
            root = Path(temp) / 'cache'
            results = iter((True, False))
            with self.assertRaises(cache.CacheError):
                cache.resolve(root, {}, lambda: [], _validate_empty, still_current=lambda: next(results))
            self.assertEqual(list(root.glob('*.json')), [])


@unittest.skipUnless(hasattr(socket, 'SO_PEERCRED') and Path('/proc/self/stat').exists(), 'Linux peer credentials required')
class BackendIdentityTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix='vg-docker-peer-')
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.cli = self.root / 'docker'
        self.cli.touch()
        self.path = self.root / 'docker.sock'
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.server.bind(str(self.path))
        self.server.listen(16)
        self.addCleanup(self.server.close)
        self.comm = 'dockerd'
        original = Path.read_text
        def read(path, *args, **kwargs):
            if str(path) == f'/proc/{os.getpid()}/comm':
                return self.comm
            return original(path, *args, **kwargs)
        self.addCleanup(patch.stopall)
        patch.object(cache.shutil, 'which', return_value=str(self.cli)).start()
        patch.object(Path, 'read_text', read).start()
        patch.dict(os.environ, {'DOCKER_HOST': 'unix://' + str(self.path), 'DOCKER_CONTEXT': ''}).start()

    def test_real_unix_peer_has_process_and_boot_binding(self):
        result = cache.local_docker_identity('docker')
        self.assertEqual(result['daemon'][0], os.getpid())
        self.assertEqual(result['peer'][1], os.getuid())
        self.assertGreater(result['daemon'][1], 0)
        self.assertTrue(result['boot_id'])
        self.assertEqual(result, cache.local_docker_identity('docker'))

    def test_remote_endpoint_is_not_cached(self):
        with patch.dict(os.environ, {'DOCKER_HOST': 'tcp://remote:2376'}):
            self.assertIsNone(cache.local_docker_identity('docker'))

    def test_proxy_cannot_hide_a_backend_restart(self):
        self.comm = 'socket-proxy'
        self.assertIsNone(cache.local_docker_identity('docker'))

    def test_context_overrides_host_and_is_queried_fresh(self):
        with patch.dict(os.environ, {'DOCKER_CONTEXT': 'selected', 'DOCKER_HOST': 'tcp://ignored:2376'}):
            with patch.object(cache.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0,
                    json.dumps('unix://' + str(self.path)), '')) as run:
                self.assertEqual(cache.local_docker_identity('docker')['context'], 'selected')
                self.assertEqual(cache.local_docker_identity('docker')['context'], 'selected')
                self.assertEqual(run.call_count, 2)
                self.assertEqual(run.call_args.args[0][-1], 'selected')

    def test_bad_context_or_missing_socket_falls_back(self):
        with patch.dict(os.environ, {'DOCKER_CONTEXT': 'selected'}):
            with patch.object(cache.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, 'invalid', '')):
                self.assertIsNone(cache.local_docker_identity('docker'))
        with patch.dict(os.environ, {'DOCKER_HOST': 'unix://' + str(self.root / 'missing')}):
            self.assertIsNone(cache.local_docker_identity('docker'))

    def test_runtime_wrapper_is_not_assumed_to_be_docker(self):
        wrapper = self.root / 'custom-runtime'
        wrapper.touch()
        with patch.object(cache.shutil, 'which', return_value=str(wrapper)):
            self.assertIsNone(cache.local_docker_identity('docker'))

    def test_systemd_activation_requires_exact_socket_and_live_invocation(self):
        text = (f'Id=docker.socket\nActiveState=active\nListen={self.path} (Stream)\nTriggers=docker.service\n\n'
                f'Id=docker.service\nActiveState=active\nMainPID={os.getpid()}\nInvocationID=first\n')
        with patch.object(cache.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, text, '')) as run:
            self.assertEqual(cache._socket_activated_daemon(self.path), (os.getpid(), 'first'))
            run.return_value.stdout = text.replace('InvocationID=first', 'InvocationID=second')
            self.assertEqual(cache._socket_activated_daemon(self.path), (os.getpid(), 'second'))
            run.return_value.stdout = text.replace(str(self.path), str(self.root / 'other'))
            self.assertIsNone(cache._socket_activated_daemon(self.path))
            run.return_value.stdout = text.replace('ActiveState=active', 'ActiveState=inactive')
            self.assertIsNone(cache._socket_activated_daemon(self.path))


if __name__ == '__main__':
    unittest.main()
