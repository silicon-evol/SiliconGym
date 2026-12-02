"""Reusable deployment tools: no remote host, EDA, Docker or model required."""
import base64
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from veriloggym._runtime.deployment import relay_service, rpc, ssh_access
from veriloggym._runtime import durable_process
from veriloggym.remote import RemoteGymClient, RemoteGymError


class TemporaryTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='gym-deploy-')
        self.root = Path(self.temporary.name)
        self.addCleanup(self.temporary.cleanup)

    def document(self, name, value):
        path = self.root / name
        path.write_text(json.dumps(value))
        return path


class SSHAccessTests(TemporaryTests):
    def setUp(self):
        super().setUp()
        self.identity = self.root / 'identity'
        self.identity.write_text('test private key placeholder')
        self.identity.chmod(0o600)
        self.known_hosts = self.root / 'known_hosts'
        self.known_hosts.write_text('test pinned key placeholder')
        wire = struct.pack('!I', 11) + b'ssh-ed25519' + struct.pack('!I', 32) + b'x' * 32
        self.public_key = self.root / 'identity.pub'
        self.public_key.write_text('ssh-ed25519 ' + base64.b64encode(wire).decode() + ' ignored comment\n')
        self.profile = self.document('profile.json', {})
        self.expiry = (datetime.now(timezone.utc) + timedelta(days=2)).strftime('%Y%m%d%H%M%SZ')

    def render(self, **options):
        args = dict(host='192.0.2.10', user='eda', identity=self.identity,
                    known_hosts=self.known_hosts, output=self.root / 'access', socks_port=1055)
        ssh_access.client(**{**args, **options})
        return args['output']

    def test_client_files_are_private_and_strict(self):
        output = self.render()
        config = (output / 'ssh_config').read_text()
        self.assertIn('StrictHostKeyChecking yes', config)
        self.assertIn('IdentitiesOnly yes', config)
        self.assertIn('ClearAllForwardings yes', config)
        self.assertIn('ControlMaster no', config)
        self.assertIn('ControlPath none', config)
        self.assertIn('ProxyCommand /usr/bin/nc -X 5 -x 127.0.0.1:1055 %h %p', config)
        self.assertEqual(json.loads((output / 'command.json').read_text()),
                         ['ssh', '-F', str(output / 'ssh_config'), '-T', 'gym-eda'])
        self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o700)
        for name in ('ssh_config', 'command.json'):
            self.assertEqual(stat.S_IMODE((output / name).stat().st_mode), 0o600)
        with self.assertRaises(FileExistsError):
            self.render()

    @unittest.skipUnless(shutil.which('ssh'), 'OpenSSH client required')
    def test_openssh_accepts_generated_config_without_connecting(self):
        output = self.render()
        result = subprocess.run(['ssh', '-G', '-F', str(output / 'ssh_config'), 'gym-eda'],
                                capture_output=True, text=True, check=True)
        self.assertIn('hostname 192.0.2.10\n', result.stdout)
        self.assertIn('stricthostkeychecking true\n', result.stdout)
        self.assertIn('proxycommand /usr/bin/nc -X 5 -x 127.0.0.1:1055 %h %p', result.stdout)

    def test_rejects_unsafe_permissions_and_path_injection(self):
        self.identity.chmod(0o644)
        with self.assertRaisesRegex(ValueError, '600'):
            self.render()
        for value in ('key\nHost other', 'key%h', '$SECRET', 'key"', 'key\\name'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                ssh_access.ssh_path(Path(value))
        self.assertFalse((self.root / 'access').exists())

    @unittest.skipUnless(shutil.which('ssh'), 'OpenSSH client required')
    def test_optional_connection_reuse_has_a_private_trial_socket(self):
        output = self.render(control_persist_seconds=300)
        result = subprocess.run(['ssh', '-G', '-F', str(output / 'ssh_config'), 'gym-eda'],
                                capture_output=True, text=True, check=True)
        self.assertIn('controlmaster auto\n', result.stdout)
        self.assertIn('controlpersist 300\n', result.stdout)
        self.assertIn('controlpath ' + str(output / 'cm') + '\n', result.stdout)
        self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o700)

    def test_reuse_rejects_invalid_lifetime_and_long_socket_before_writing(self):
        for lifetime in (0, -1, True, 1.5):
            with self.subTest(lifetime=lifetime), self.assertRaises(ValueError):
                self.render(control_persist_seconds=lifetime)
        with self.assertRaisesRegex(ValueError, 'shorter output path'):
            self.render(control_persist_seconds=300, output=self.root / ('x' * 90))
        self.assertFalse((self.root / 'access').exists())

    def test_rejects_nonliteral_host_invalid_port_and_symlink(self):
        for options in ({'host': 'server\nProxyCommand bad'}, {'port': 0}, {'socks_port': 65536}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.render(**options)
        link = self.root / 'key-link'
        link.symlink_to(self.identity)
        with self.assertRaises(ValueError):
            self.render(identity=link)

    def authorized(self, **options):
        args = dict(public_key=self.public_key, source='192.0.2.20', expires=self.expiry,
                    profile=self.profile, output=self.root / 'authorized-entry.txt')
        ssh_access.authorized_key(**{**args, **options})
        return args['output']

    def test_forced_command_is_render_only_source_bound_and_expiring(self):
        output = self.authorized()
        text = output.read_text()
        self.assertTrue(text.startswith('restrict,from="192.0.2.20",expiry-time="'))
        self.assertIn('bridge.py call --profile ', text)
        self.assertIn(sys.executable, text)
        self.assertNotIn('ignored comment', text)
        self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)
        with self.assertRaises(FileExistsError):
            self.authorized()
        with self.assertRaises(ValueError):
            self.authorized(output=self.root / 'authorized_keys')

    def test_invalid_or_overbroad_authorization_is_refused(self):
        for options in ({'source': '192.0.2.0/24'}, {'source': '*'}, {'expires': '20000101000000Z'}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.authorized(**options)
        self.public_key.write_text('command="sh" ssh-ed25519 fake\n')
        with self.assertRaises(ValueError):
            self.authorized()
        self.assertFalse((self.root / 'authorized-entry.txt').exists())


class RPCTests(TemporaryTests):
    def setUp(self):
        super().setUp()
        self.command = self.document('command.json', ['ssh', 'gym-eda'])
        self.request = self.document('request.json', {'method': 'inputs', 'arguments': {'request_id': 'request-test'}})
        self.result = self.root / 'result.json'

    def test_one_dispatch_and_private_transcript(self):
        with mock.patch.object(rpc, 'RemoteGymClient') as factory:
            factory.return_value.inputs.return_value = {'items': []}
            self.assertEqual(rpc.call(self.command, self.request, self.result), {'items': []})
            factory.return_value.inputs.assert_called_once_with(request_id='request-test')
            with self.assertRaises(FileExistsError):
                rpc.call(self.command, self.request, self.result)
            factory.return_value.inputs.assert_called_once()
        saved = json.loads(self.result.read_text())
        self.assertEqual(saved['status'], 'completed')
        self.assertEqual(len(saved['request_sha256']), 64)
        self.assertGreaterEqual(saved['wall_seconds'], 0)
        self.assertEqual(stat.S_IMODE(self.result.stat().st_mode), 0o600)

    def test_error_is_preserved_without_fabricated_score_or_retry(self):
        with mock.patch.object(rpc, 'RemoteGymClient') as factory:
            factory.return_value.inputs.side_effect = RemoteGymError('unknown outcome')
            with self.assertRaises(RemoteGymError):
                rpc.call(self.command, self.request, self.result)
            factory.return_value.inputs.assert_called_once()
        saved = json.loads(self.result.read_text())
        self.assertEqual(saved['status'], 'error')
        self.assertEqual(saved['error']['text'], 'unknown outcome')
        self.assertNotIn('score', saved)

    def test_only_public_method_objects_are_accepted(self):
        for method in ('_call', [], None):
            self.request.write_text(json.dumps({'method': method, 'arguments': {}}))
            with self.subTest(method=method), mock.patch.object(rpc, 'RemoteGymClient') as factory:
                with self.assertRaises(ValueError):
                    rpc.call(self.command, self.request, self.result)
                factory.assert_not_called()
        self.assertFalse(self.result.exists())


@unittest.skipUnless(sys.platform == 'linux', 'Linux process identities and SO_PEERCRED required')
class RelayLifecycleTests(TemporaryTests):
    def setUp(self):
        super().setUp()
        self.profile = self.document('profile.json', dict(schema_version=1, socket='relay.sock',
                                                         workspaces_root='workspaces', datasets={}))
        self.jobs = []
        self.addCleanup(self.stop_jobs)

    def stop_jobs(self):
        for job in self.jobs:
            if (job / 'request.json').exists():
                durable_process.cancel(job)
                durable_process.wait(job)

    def start(self, name):
        job = self.root / name
        self.jobs.append(job)
        state = relay_service.start(self.profile, job, seconds=60)
        self.assertTrue(state['ready'])
        return job

    def test_real_start_call_stop_restart_with_stale_socket(self):
        first = self.start('first')
        request = durable_process.spec(first)['request']
        self.assertNotEqual(request['stdout'], request['stderr'])
        self.assertEqual(request['command'][0], str(Path(sys.executable).absolute()))
        command = [sys.executable, '-I', '-B', str(relay_service.BRIDGE), 'call', '--profile', str(self.profile)]
        client = RemoteGymClient(command)
        # Real framed call to a real relay, but deliberately no Dataset/model/EDA.
        with self.assertRaises(RemoteGymError):
            client.inputs('request-not-opened')
        receipt = relay_service.stop(first)
        self.assertIn(receipt['status'], relay_service.TERMINAL)
        self.assertFalse(relay_service.ready(self.root / 'relay.sock', durable_process.status(first)))
        second = self.start('second')
        self.assertTrue(relay_service.ready(self.root / 'relay.sock', durable_process.status(second)))
        relay_service.stop(second)

    def test_existing_foreign_socket_is_not_ready_or_removed(self):
        path = self.root / 'relay.sock'
        with socket.socket(socket.AF_UNIX) as foreign:
            foreign.bind(str(path))
            foreign.listen(4)
            # Even an owned socket is not the supervised relay process.
            with mock.patch.object(durable_process, 'alive', return_value=True):
                self.assertFalse(relay_service.ready(path, {'heartbeat': {'child': {'pid': os.getpid() + 1}}}))
            job = self.root / 'blocked'
            self.jobs.append(job)
            with self.assertRaisesRegex(RuntimeError, 'exited before readiness'):
                relay_service.start(self.profile, job, seconds=20)
            self.assertTrue(path.exists())

    def test_stop_does_not_accept_other_durable_jobs(self):
        request = dict(command=[sys.executable, '-c', 'pass'], cwd=str(relay_service.ROOT))
        with mock.patch.object(durable_process, 'spec', return_value={'request': request}), \
                mock.patch.object(durable_process, 'cancel') as cancel:
            with self.assertRaisesRegex(ValueError, 'not a relay job'):
                relay_service.stop(self.root / 'other')
            cancel.assert_not_called()


if __name__ == '__main__':
    unittest.main()
