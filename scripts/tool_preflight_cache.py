"""Host-private success receipts for fixed preflight inputs, not candidate results.

Only a local Docker Unix socket is eligible. Its peer/daemon PID, process start
time and host boot ID bind entries to one daemon lifetime. Docker's standard
systemd socket activation is resolved through the live socket/service units;
arbitrary proxies, remote endpoints and unobservable peers fall back to
uncached probes. Image identity must still be inspected by the caller on
EVERY use. No bind-mounted source, executable or candidate is certified here.

The receipt store also serves protocol Schema self-checks. Callers bind all
inputs and validate their own result; Docker-specific identity is kept above
the shared store, not mixed into its locking or publication logic.

The cache is owned by the trusted host runtime, never mounted into an Agent or
EDA container. Checksums detect incomplete/corrupt state, not a hostile host
owner capable of replacing both the cache and the runtime itself.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

from datetime import datetime, timezone
from contextlib import nullcontext
import fcntl
import json
import os
from pathlib import Path
import shutil
import socket
import stat
import struct
import subprocess

from veriloggym._runtime.file_io import atomic_write_bytes, sha256_bytes
from veriloggym._runtime import storage_accounting as storage


class CacheError(ValueError):
    pass


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')


def _socket_activated_daemon(path):
    """Resolve only the standard rootful docker.socket -> docker.service pair.

    SO_PEERCRED identifies systemd when it created a listening socket and then
    passed that fd to dockerd. A boot ID alone would miss daemon restarts here.
    Require the exact listening path and active service InvocationID instead.
    """
    result = subprocess.run(['systemctl', 'show', 'docker.socket', 'docker.service',
        '--property=Id,ActiveState,Listen,Triggers,MainPID,InvocationID'],
        capture_output=True, text=True, check=False, timeout=5)
    if result.returncode:
        return None
    units = {}
    for block in result.stdout.strip().split('\n\n'):
        fields = dict(line.split('=', 1) for line in block.splitlines() if '=' in line)
        units[fields.get('Id')] = fields
    service, listener = units.get('docker.service', {}), units.get('docker.socket', {})
    if (service.get('ActiveState') != 'active' or listener.get('ActiveState') != 'active'
            or listener.get('Triggers') != 'docker.service' or not service.get('InvocationID')):
        return None
    address = listener.get('Listen', '')
    if not address.endswith(' (Stream)') or Path(address[:-9]).resolve() != path:
        return None
    pid = int(service.get('MainPID', '0'))
    return (pid, service['InvocationID']) if pid > 0 else None


def local_docker_identity(command):
    """Return a private backend binding, or None to require ordinary probes."""
    try:
        if not hasattr(socket, 'SO_PEERCRED'):
            return None
        executable = Path(shutil.which(command) or '').resolve(strict=True)
        # Do not infer Docker CLI semantics for arbitrary runtime wrappers.
        if executable.name != 'docker':
            return None
        context = os.environ.get('DOCKER_CONTEXT')
        endpoint = os.environ.get('DOCKER_HOST') if not context else None
        if not endpoint:
            args = [command, 'context', 'inspect', '--format', '{{json .Endpoints.docker.Host}}']
            if context:
                args.append(context)
            result = subprocess.run(args, capture_output=True, text=True, timeout=10, check=False)
            if result.returncode:
                return None
            endpoint = json.loads(result.stdout)
        if not isinstance(endpoint, str) or not endpoint.startswith('unix:///'):
            return None
        path = Path(endpoint[len('unix://'):]).resolve(strict=True)
        before = path.stat()
        if not stat.S_ISSOCK(before.st_mode):
            return None
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.settimeout(2)
            connection.connect(str(path))
            pid, uid, gid = struct.unpack('3i', connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        if pid <= 0:
            return None
        comm = Path(f'/proc/{pid}/comm').read_text().strip()
        daemon, activation = pid, None
        if pid == 1 and uid == 0 and comm == 'systemd':
            activated = _socket_activated_daemon(path)
            if activated is None:
                return None
            daemon, activation = activated
        # Refuse persistent arbitrary proxies, which can hide restarts.
        if Path(f'/proc/{daemon}/comm').read_text().strip() != 'dockerd':
            return None
        fields = Path(f'/proc/{daemon}/stat').read_text().rsplit(')', 1)[1].split()
        after = path.stat()
        if (before.st_dev, before.st_ino, before.st_ctime_ns) != (after.st_dev, after.st_ino, after.st_ctime_ns):
            return None
        cli = executable.stat()
        return {'endpoint': str(path), 'socket': [after.st_dev, after.st_ino, after.st_ctime_ns],
                'peer': [pid, uid, gid], 'daemon': [daemon, int(fields[19])], 'activation': activation,
                'boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                'cli': [str(executable), cli.st_dev, cli.st_ino, cli.st_size, cli.st_mtime_ns, cli.st_ctime_ns],
                'context': context, 'docker_config': os.environ.get('DOCKER_CONFIG')}
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return None


def _private_directory(root):
    root = root.absolute()
    if any(parent.is_symlink() for parent in (root, *root.parents)):
        raise CacheError('Tool preflight cache has symbolic ancestry')
    with storage.path_mutation(root.parent, root, kind='directory') if not root.exists() else nullcontext():
        root.mkdir(mode=0o700, parents=False, exist_ok=True)
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
        raise CacheError('Tool preflight cache must be a private host-owned directory')
    return root


def _open_private(path, flags):
    descriptor = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    info = os.fstat(descriptor)
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) & 0o077 or info.st_size > 1024 * 1024):
        os.close(descriptor)
        raise CacheError('Unsafe tool preflight cache file')
    return descriptor


def resolve(root, binding, probe, validate, *, still_current, result_key='verified_versions'):
    """Serialize first use across threads/processes; publish only success.

    A lost owner releases flock automatically and cannot publish a successful
    receipt. Malformed or altered receipts fail closed; they never authorize
    skipping probes. A new image/configuration/daemon creates another key.
    """
    root = _private_directory(root)
    key = sha256_bytes(encode(binding))
    path = root / (key + '.json')
    lock_path = root / (key + '.lock')
    with (storage.path_mutation(root.parent, lock_path) if not lock_path.exists() else nullcontext()), \
            os.fdopen(_open_private(lock_path, os.O_RDWR | os.O_CREAT), 'r+b') as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            descriptor = _open_private(path, os.O_RDONLY)
        except FileNotFoundError:
            saved = None
        else:
            try:
                with os.fdopen(descriptor, 'rb') as stream:
                    saved = json.load(stream)
                result = saved['result']
                if (set(saved) != {'schema_version', 'binding_sha256', 'result', 'result_sha256'}
                        or saved['schema_version'] != 1 or saved['binding_sha256'] != key
                        or saved['result_sha256'] != sha256_bytes(encode(result))
                        or set(result) != {'verified_at', result_key}):
                    raise ValueError('receipt identity mismatch')
                when = datetime.fromisoformat(result['verified_at'].replace('Z', '+00:00'))
                if when.tzinfo is None or when > datetime.now(timezone.utc):
                    raise ValueError('invalid verification timestamp')
                validate(result[result_key])
            except (ValueError, KeyError, TypeError, AttributeError) as exc:
                raise CacheError('Invalid tool preflight cache receipt') from exc
        if saved is not None:
            # The immutable receipt is already read and verified. Fresh backend
            # checks must not serialize every cached caller behind Docker I/O.
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        if not still_current():
            raise CacheError('Docker backend changed during tool preflight')
        reused = saved is not None
        if saved is None:
            value = probe()
            validate(value)
            if not still_current():
                raise CacheError('Docker backend changed during tool preflight')
            result = {'verified_at': timestamp(), result_key: value}
            saved = {'schema_version': 1, 'binding_sha256': key,
                     'result': result, 'result_sha256': sha256_bytes(encode(result))}
            data = encode(saved)
            with storage.path_mutation(root.parent, path):
                atomic_write_bytes(path, data, mode=0o600, sync_directory=True)
        return saved['result'][result_key], {
            'mode': 'reused' if reused else 'executed', 'cache_key_sha256': key,
            'verification_sha256': saved['result_sha256'],
            'verified_at': saved['result']['verified_at'], 'checked_at': timestamp()}
