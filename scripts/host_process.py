"""Preload only Gym orchestration, then fork an independent owner/monitor.

This is a process launcher, not a scheduler or job store. Existing lifetime
locks, dispatch intents, receipts and recovery remain authoritative. No Agent,
Task adapter, trainer __main__, or candidate is imported into the template.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module

import json
import os
from pathlib import Path
import resource
import signal
import socket
import stat
import struct
import subprocess
import sys
import threading
import time
import traceback

from veriloggym._runtime import durable_process as jobs

_ROOT = Path(__file__).resolve().parents[1]
_SNAPSHOT = None
_PRELOADED = False


def _snapshot():
    global _SNAPSHOT
    paths = sorted([*_ROOT.glob('scripts/*.py'), *_ROOT.glob('veriloggym/*.py'),
                    *_ROOT.glob('protocol/**/*.json'), *_ROOT.glob('protocol/**/*.yaml')])
    signature = tuple((str(p), info.st_mtime_ns, info.st_ctime_ns, info.st_size)
                      for p in paths for info in [p.stat()])
    if _SNAPSHOT is None or _SNAPSHOT[0] != signature:
        if _PRELOADED:
            raise jobs.ProcessError('Preloaded host code changed; restart the Runtime')
        digests = {str(p): jobs.sha256_file(p) for p in paths}
        # Python normalizes '..' in the child executable path. Match that
        # spelling without resolving symlinks, which would discard a venv.
        key = jobs.sha256_bytes(jobs.encode([os.path.abspath(sys.executable), str(_ROOT), digests]))
        _SNAPSHOT = signature, key, digests
    return _SNAPSHOT


def _directory(source_key):
    # A shared template must not move another caller's jobs into its resource
    # budget. Fork preserves the template's cgroup, affinity, limits and umask.
    mask = next(line for line in Path('/proc/self/status').read_text().splitlines() if line.startswith('Umask:'))
    limits = {key: resource.getrlimit(value) for key, value in vars(resource).items()
              if key.startswith('RLIMIT_') and isinstance(value, int)}
    namespace = jobs.sha256_bytes(jobs.encode([source_key, Path('/proc/self/cgroup').read_text(),
                                              sorted(os.sched_getaffinity(0)), limits, mask]))
    root = Path('/tmp') / f'vg-host-{os.getuid()}-{namespace[:24]}'
    root.mkdir(mode=0o700, exist_ok=True)
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise jobs.ProcessError('Unsafe host preload directory')
    return root


def _receive(connection):
    message = connection.recv(65537)
    if not message or len(message) > 65536:
        raise jobs.ProcessError('Missing or oversized host launch reply')
    return json.loads(message)


def _connect(directory):
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    connection.settimeout(15)
    try:
        connection.connect(str(directory / 'socket'))
        pid, uid, _ = struct.unpack('3i', connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        if uid != os.getuid() or jobs.process_identity(pid) != jobs.read(directory / 'template.json')['identity']:
            raise jobs.ProcessError('Host preload process identity mismatch')
        return connection
    except BaseException:
        connection.close()
        raise


def launch(kind, directory):
    """Return a detached child's Linux identity; never replace a job receipt."""
    if kind not in ('owner', 'monitor'):
        raise ValueError('Unknown host launch kind')
    source_key = _snapshot()[1]
    root = _directory(source_key)
    with jobs.lock(root / 'launch.lock'):
        try:
            connection = _connect(root)
        except (FileNotFoundError, ConnectionRefusedError):
            saved = root / 'template.json'
            if saved.exists() and jobs.alive(jobs.read(saved)['identity']):
                raise jobs.ProcessError('Live host template has no control socket')
            (root / 'socket').unlink(missing_ok=True)
            with (root / 'template.log').open('ab', buffering=0) as log:
                process = subprocess.Popen([os.path.abspath(sys.executable), str(Path(__file__)), 'serve', str(root)],
                    stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
                    close_fds=True, env={'PATH': os.environ.get('PATH', '/usr/bin:/bin'),
                                         'PYTHONDONTWRITEBYTECODE': '1'})
            threading.Thread(target=process.wait, daemon=True).start()
            deadline = time.monotonic() + 15
            while True:
                try:
                    connection = _connect(root)
                    break
                except (FileNotFoundError, ConnectionRefusedError):
                    if process.poll() is not None or time.monotonic() >= deadline:
                        raise jobs.ProcessError('Host template failed to initialize')
                    time.sleep(.01)
        with connection:
            connection.sendall(jobs.encode({'kind': kind, 'directory': str(directory.absolute()),
                'source_sha256': source_key, 'path': os.environ.get('PATH', '/usr/bin:/bin')}))
            reply = _receive(connection)
        if 'error' in reply:
            raise jobs.ProcessError(reply['error'])
        return reply['child']


def _reset(environment, cwd, stdout, stderr, pass_fds=()):
    if os.getsid(0) != os.getpid():
        os.setsid()
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    with open('/dev/null', 'rb') as source:
        os.dup2(source.fileno(), 0)
    os.dup2(stdout, 1)
    os.dup2(stderr, 2)
    for name in os.listdir('/proc/self/fd'):
        if int(name) > 2 and int(name) not in pass_fds:
            try:
                os.close(int(name))
            except OSError:
                pass
    os.environ.clear()
    os.environ.update(environment)
    os.chdir(cwd)
    sys.stdin = sys.__stdin__ = open(0, encoding='utf-8', closefd=False)
    sys.stdout = sys.__stdout__ = open(1, 'w', encoding='utf-8', buffering=1, closefd=False)
    sys.stderr = sys.__stderr__ = open(2, 'w', encoding='utf-8', buffering=1, closefd=False)


def _exit(function):
    code = 0
    try:
        code = function() or 0
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else (0 if exc.code is None else 1)
    except BlockingIOError:
        pass  # Existing owner/monitor lifetime lock won by another launch.
    except BaseException:
        traceback.print_exc()
        code = 1
    finally:
        try:
            sys.stdout.flush()
            sys.stderr.flush()
        finally:
            os._exit(code)


def _fork():
    """Capture the child's identity before a short job can exit and be reaped."""
    reader, writer = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(reader)
        try:
            os.setsid()
            os.write(writer, jobs.encode(jobs.process_identity(os.getpid())))
        except BaseException:
            os._exit(1)
        finally:
            os.close(writer)
    else:
        os.close(writer)
        try:
            data = os.read(reader, 4096)
            if not data:
                raise jobs.ProcessError('Forked host child failed to create its session')
            identity = json.loads(data)
            if not isinstance(identity, dict) or identity.get('pid') != pid:
                raise jobs.ProcessError('Forked host child identity mismatch')
        finally:
            os.close(reader)
    return pid, None if pid == 0 else identity


class _Child:
    """Small waitpid adapter for a direct fork, with Popen's poll/wait contract."""
    def __init__(self, pid):
        self.pid, self.returncode = pid, None

    def poll(self):
        if self.returncode is None:
            pid, status = os.waitpid(self.pid, os.WNOHANG)
            if pid:
                self.returncode = os.waitstatus_to_exitcode(status)
        return self.returncode

    def wait(self, timeout=None):
        if self.poll() is None:
            deadline = None if timeout is None else time.monotonic() + timeout
            while timeout is not None and self.poll() is None:
                if time.monotonic() >= deadline:
                    raise subprocess.TimeoutExpired('preloaded host child', timeout)
                time.sleep(max(0, min(.005, deadline-time.monotonic())))
            if self.returncode is None:
                _, status = os.waitpid(self.pid, 0)
                self.returncode = os.waitstatus_to_exitcode(status)
        return self.returncode


def start(command, *, cwd, env, stdin, stdout, stderr, start_new_session, close_fds, pass_fds=()):
    """Only built-in host phases can use inherited trusted imports."""
    worker = command == [str(_ROOT / 'scripts/operation_worker.py')]
    probe = len(command) == 3 and command[:2] == [str(_ROOT / 'scripts/environment_runtime.py'), 'probe-tool']
    if (_PRELOADED and (worker or probe)
            and threading.active_count() == 1 and len(os.listdir('/proc/self/task')) == 1):
        from veriloggym._runtime import operation_worker, environment_runtime
        _snapshot()
        pid, _ = _fork()
        if pid == 0:
            def run():
                _reset(env, cwd, stdout.fileno(), stderr.fileno(), pass_fds)
                sys.argv = command
                return operation_worker.main() if worker else environment_runtime.main(command[1:])
            _exit(run)
        return _Child(pid)
    return subprocess.Popen(command, cwd=cwd, env=env, stdin=stdin, stdout=stdout,
        stderr=stderr, start_new_session=start_new_session, close_fds=close_fds, pass_fds=pass_fds)


def serve(root):
    global _PRELOADED
    before = _snapshot()
    from veriloggym._runtime import durable_runtime, operation_worker
    # Only core schemas are preloaded. Admission/definitions stay in each
    # consumer; generic process monitors need no installed data pack.
    for kind in ('record', 'workspace', 'execution', 'resolved-configuration', 'resolved-evaluation-plan',
                 'environment-resolution', 'operation-result', 'evidence-identity'):
        operation_worker.protocol._schema_validator(kind)
    if _snapshot() != before or threading.active_count() != 1 or len(os.listdir('/proc/self/task')) != 1:
        raise jobs.ProcessError('Host preload changed code or started threads')
    _PRELOADED = True
    if root != _directory(_snapshot()[1]):
        raise jobs.ProcessError('Host preload source identity mismatch')
    signal.signal(signal.SIGCHLD, signal.SIG_IGN)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
        listener.bind(str(root / 'socket'))
        listener.settimeout(60)
        jobs.write(root / 'template.json', {'identity': jobs.process_identity(os.getpid()),
                                          'source_sha256': before[1]})
        listener.listen(128)
        while True:
            try:
                connection, _ = listener.accept()
            except socket.timeout:
                return  # Children own their receipts and survive template exit.
            with connection:
                _, uid, _ = struct.unpack('3i', connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
                if uid != os.getuid():
                    continue
                connection.settimeout(5)
                try:
                    request = _receive(connection)
                    if (set(request) != {'kind', 'directory', 'source_sha256', 'path'}
                            or request['kind'] not in ('owner', 'monitor')
                            or request['source_sha256'] != _snapshot()[1]):
                        raise jobs.ProcessError('Invalid host launch request')
                    directory = Path(request['directory'])
                    if not directory.is_absolute() or directory.is_symlink() or not directory.is_dir():
                        raise jobs.ProcessError('Invalid host job directory')
                    kind = request['kind']
                    with (directory / ('owner.log' if kind == 'owner' else 'monitor.log')).open('ab', buffering=0) as log:
                        pid, identity = _fork()
                        if pid == 0:
                            def run():
                                _reset({'PATH': request['path'], 'PYTHONDONTWRITEBYTECODE': '1'}, _ROOT,
                                       log.fileno(), log.fileno())
                                return durable_runtime.owner(directory) if kind == 'owner' else jobs._monitor_entry(directory)
                            _exit(run)
                    connection.sendall(jobs.encode({'child': identity}))
                except Exception as exc:
                    try:
                        connection.sendall(jobs.encode({'error': f'{type(exc).__name__}: {exc}'}))
                    except OSError:
                        pass  # A disconnected launcher cannot stop other jobs.


# Publish aliases only after initialization: concurrent package imports must
# wait on Python's import lock, not observe a launcher without its functions.
register_script_module(__name__, __file__)

if __name__ == '__main__':
    if len(sys.argv) != 3 or sys.argv[1] != 'serve':
        raise SystemExit('Expected serve DIRECTORY')
    serve(Path(sys.argv[2]))
