#!/usr/bin/env python3
"""Local, at-most-once subprocess dispatch with durable receipts.

Private job files contain deployment paths/environment, never Agent inputs.
A detached monitor owns each process group. Nested jobs share that monitor's
interpreter, not the command's process or state. Reconnection waits for the exact
job; monitor loss is an uncertain failure, NEVER a fresh tool invocation.
Linux namespace/boot/start identities protect against PID and monitoring-thread
reuse, including after a manager container is replaced.
"""
from __future__ import annotations

try:
    from _bootstrap import register_script_module
except ModuleNotFoundError:
    from veriloggym._runtime._bootstrap import register_script_module
register_script_module(__name__, __file__)

import argparse
from contextlib import contextmanager, ExitStack, nullcontext
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import shutil
import stat
import subprocess
import threading
import time
from typing import Any

from veriloggym._runtime.file_io import atomic_write_bytes, fsync_directory, sha256_bytes, sha256_file
from veriloggym._runtime import resource_limits as budgets


class ProcessError(ValueError):
    pass


class ContainerLeaseQuarantined(ProcessError):
    """Container lifecycle is uncertain; automatic cleanup/reuse is forbidden."""


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def encode(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()


def read(path: Path) -> dict:
    if path.is_symlink() or not path.is_file():
        raise ProcessError(f'Not a regular job document: {path.name}')
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise ProcessError('Invalid job document')
    return value


def write(path: Path, value: dict) -> None:
    if path.is_symlink():
        raise ProcessError('Symbolic job document')
    # Preserve mapping order: some receipts contain YAML publication intents
    # whose exact bytes (including key order) were already fingerprinted.
    # Request identity still uses the canonical, sorted encode() above.
    data = json.dumps(value, ensure_ascii=False, allow_nan=False).encode()
    atomic_write_bytes(path, data, mode=0o600, sync_directory=True)


@contextmanager
def lock(path: Path, *, blocking: bool = True):
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        yield
    finally:
        os.close(fd)


def process_identity(pid: int) -> dict | None:
    try:
        stat = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        if stat[0] in ('Z', 'X'):
            return None
        return {'pid': pid, 'pid_namespace': os.readlink('/proc/self/ns/pid'),
                'boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                'start_ticks': int(stat[19])}
    except (FileNotFoundError, ProcessLookupError):
        return None


def alive(identity: dict | None) -> bool:
    return isinstance(identity, dict) and process_identity(identity['pid']) == identity


def _group_owned(identity: dict | None, token: str | None) -> bool:
    # PID/group numbers are meaningful only in their original namespace. A
    # replacement container must not signal a same-numbered, unrelated group.
    if not isinstance(identity, dict) or identity.get('pid_namespace') != os.readlink('/proc/self/ns/pid'):
        return False
    if alive(identity):
        return True
    if not token or identity['boot_id'] != Path('/proc/sys/kernel/random/boot_id').read_text().strip():
        return False
    # Signal 0 only tests existence, never ownership. A missing group cannot
    # have descendants; an existing or inaccessible group still needs proof.
    try:
        os.killpg(identity['pid'], 0)
    except ProcessLookupError:
        return False
    except OSError:
        pass
    # The shell can exit before descendants. Check only its own session/group,
    # then the inherited private token; do not signal a reused process group.
    for path in Path('/proc').glob('[0-9]*/stat'):
        try:
            fields = path.read_text().rsplit(')', 1)[1].split()
            if (int(fields[2]) == identity['pid'] and int(fields[3]) == identity['pid']
                    and int(fields[19]) >= identity['start_ticks']
                    and ('VG_DURABLE_PROCESS_ID=' + token).encode() in (path.parent / 'environ').read_bytes().split(b'\0')):
                return True
        except (OSError, ValueError, IndexError):
            continue
    return False


def _stop(identity: dict | None, token: str | None = None) -> None:
    if not _group_owned(identity, token):
        return
    # This group was created by us with start_new_session=True. No caller PID
    # or glob is ever accepted as a cancellation target.
    try:
        os.killpg(identity['pid'], signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + 2
    while _group_owned(identity, token) and time.monotonic() < deadline:
        time.sleep(.05)
    if _group_owned(identity, token):
        try:
            os.killpg(identity['pid'], signal.SIGKILL)
        except ProcessLookupError:
            pass


def admission_policy(value: dict | None) -> dict | None:
    """Optional host policy, not an Instance setting or a filesystem quota."""
    if value is None:
        return None
    if (not isinstance(value, dict) or set(value) - {'directory', 'slots', 'memory_bytes', 'pids'}
            or not {'directory', 'slots'} <= set(value)):
        raise ProcessError('Invalid tool admission policy')
    directory = Path(value['directory'])
    if not directory.is_absolute() or directory.resolve() != directory:
        raise ProcessError('Tool admission requires a canonical private directory')
    if any(type(v) is not int or v < 1 for k, v in value.items() if k != 'directory'):
        raise ProcessError('Tool admission budgets must be positive integers')
    return {**value, 'directory': str(directory)}


def resources_settled(directory: Path) -> bool:
    """The original monitor's cleanup receipts, including nested commands."""
    if not (directory / 'receipt.json').exists():
        return False
    resource_path = directory / 'resources.json'
    if not resource_path.exists():
        return True
    resources = read(resource_path)
    cleanup_path = directory / 'resource-cleanup.json'
    if not cleanup_path.exists():
        return False
    cleanup = read(cleanup_path)
    if (len(cleanup['containers']) != len(resources.get('containers', []))
            or any(row['status'] not in ('removed', 'already-absent') for row in cleanup['containers'])
            or len(cleanup['container_leases']) != len(resources.get('container_leases', []))
            or any(row['status'] not in ('retired', 'lease-already-returned-or-replaced',
                                         'slot-owned-by-another-borrower')
                   for row in cleanup['container_leases'])):
        return False
    return all(resources_settled(Path(row['directory'])) for row in resources.get('process_jobs', []))


def _reap_admission(pointer: dict) -> bool:
    """A dead slot owner is not proof that its registered tools stopped."""
    if pointer.get('kind') == 'host-phase':
        # Inline leases cover trusted file work only. All durable children
        # acquire their own leaf slot, outside their parent's inline lease.
        # Called only after the scanner acquired this slot's flock. That
        # lifetime lock proves the pure-host with has ended, even if writing
        # released=True failed in a still-live manager thread.
        return True
    previous = Path(pointer['directory'])
    if spec(previous)['sha256'] != pointer['request_sha256']:
        raise ProcessError('Tool admission job identity mismatch')
    if resources_settled(previous):
        return True
    if alive(pointer['owner']):
        return False  # Release/receipt publication can still be in progress.
    if not (previous / 'started.json').exists():
        return True  # No dispatch intent: no command could have started.
    # Recover only this monitor. started.json prohibits command redispatch.
    wait(previous)
    pending, visited = [(previous, pointer['request_sha256'])], set()
    while pending:
        parent, token = pending.pop()
        if parent in visited:
            raise ProcessError('Cyclic nested admission cleanup')
        visited.add(parent)
        resources = read(parent / 'resources.json') if (parent / 'resources.json').exists() else {}
        for child in resources.get('process_jobs', []):
            child_dir = Path(child['directory'])
            if child['token'] != token or spec(child_dir)['sha256'] != child['request_sha256']:
                raise ProcessError('Nested admission cleanup identity mismatch')
            cancel(child_dir)
            wait(child_dir)
            pending.append((child_dir, child['request_sha256']))
        _cleanup_resources(parent, token)
    if not resources_settled(previous):
        raise ProcessError('Tool admission cleanup is incomplete')
    return True


WAKE_FIFO = 'wake.fifo'
WAIT_FALLBACK_SECONDS = .05


def _staged_slot(root: Path, value: dict) -> Path:
    """Durable pointer bytes, renamed later under admission.lock.

    The content is index independent, so the fsync happens before the global
    allocator lock is taken; the critical section only performs the rename.
    """
    import tempfile
    descriptor, name = tempfile.mkstemp(prefix='.slot-', suffix='.json', dir=root)
    try:
        with os.fdopen(descriptor, 'wb') as stream:
            stream.write(json.dumps(value, ensure_ascii=False, allow_nan=False).encode())
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise
    return Path(name)


def _doorbell(root: Path):
    """Private FIFO used only to wake waiters; the slot locks stay authoritative."""
    try:
        descriptor = os.open(root / WAKE_FIFO, os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW)
    except OSError:
        return None
    if not stat.S_ISFIFO(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        return None
    return descriptor


def _ring(root: Path) -> None:
    descriptor = _doorbell(root)
    if descriptor is None:
        return
    try:
        os.write(descriptor, b'.')
    except OSError:
        pass  # A full or absent bell is only a lost hint; waiters still poll.
    finally:
        os.close(descriptor)


def _wait_for_release(bell, seconds):
    """Return after one release hint or the unchanged fallback interval."""
    if bell is None:
        time.sleep(seconds)
        return
    deadline = time.monotonic() + seconds
    while (remaining := deadline - time.monotonic()) > 0:
        if not select.select([bell], [], [], remaining)[0]:
            return
        try:
            if os.read(bell, 1):
                return
        except BlockingIOError:
            continue  # Another waiter consumed this hint.


@contextmanager
def _admission_slots(selected, lease, charges, cancelled, timeout, settled, *, durable=True):
    """One fixed-slot allocator for monitored children and inline host work.

    A durable lease (tool child or monitored Worker) publishes its pointer
    before admission and keeps it until settled(). A pure host lease is proven
    only by its live slot flock (the same rule _reap_admission already applies
    to host-phase pointers), so it never rewrites the durable slot pointer.
    """
    root = Path(selected['directory'])
    for key in ('memory_bytes', 'pids'):
        if key in selected and (not charges[key] or charges[key] > selected[key]):
            raise ProcessError('Tool resource declaration cannot fit admission budget: ' + key)
    began = time.monotonic()
    slot = details = path = staged = bell = None
    released = False
    try:
        with ExitStack() as held:
            # This directory contains only the fixed admission slots/policy, not
            # per-job history. Count its own monitor-held metadata lifecycle.
            from veriloggym._runtime import storage_accounting as storage
            storage_root = storage.owning_root(root)
            if storage_root is not None:
                held.enter_context(storage.path_mutation(storage_root, root))
            root.mkdir(parents=True, exist_ok=True, mode=0o700)
            wanted = dict(lease, owner=lease.get('owner') or process_identity(threading.get_native_id()),
                          charges=charges, released=False)
            if durable:
                staged = _staged_slot(root, wanted)
            while slot is None:
                if cancelled():
                    raise InterruptedError('Cancelled while waiting for tool admission')
                if timeout is not None and time.monotonic() - began >= timeout:
                    raise TimeoutError('Tool admission exceeded the command wall-time budget')
                with lock(root / 'admission.lock'):
                    policy_path = root / 'policy.json'
                    if policy_path.exists():
                        if read(policy_path) != selected:
                            raise ProcessError('Active tool admission policy cannot be replaced')
                    else:
                        write(policy_path, selected)
                    if not (root / WAKE_FIFO).exists():
                        os.mkfifo(root / WAKE_FIFO, 0o600)
                    total = dict(memory_bytes=0, pids=0)
                    available = []
                    with ExitStack() as scanning:
                        for index in range(selected['slots']):
                            candidate = root / f'slot-{index}.json'
                            pointer = read(candidate) if candidate.exists() else None
                            try:
                                scanning.enter_context(lock(root / f'slot-{index}.lock', blocking=False))
                            except BlockingIOError:
                                if pointer is None:
                                    raise ProcessError('Occupied tool slot has no job identity')
                            else:
                                if pointer is None:
                                    # Durable once per slot: an occupied slot always has a
                                    # pointer, even while a pure host lease holds its lock.
                                    pointer = dict(kind='vacant', charges=dict(memory_bytes=0, pids=0),
                                                   released=True)
                                    write(candidate, pointer)
                                elif not pointer['released'] and _reap_admission(pointer):
                                    pointer = {**pointer, 'released': True}
                                    write(candidate, pointer)
                                if pointer['released']:
                                    available.append((index, candidate))
                            if pointer and not pointer['released']:
                                for key in total:
                                    total[key] += pointer['charges'][key]
                        fits = all(key not in selected or total[key] + charges[key] <= selected[key] for key in total)
                        if available and fits:
                            index, path = available[0]
                            # Drop scan locks, then hold only the selected slot.
                            # admission.lock still excludes every other allocator.
                            scanning.close()
                            held.enter_context(lock(root / f'slot-{index}.lock', blocking=False))
                            slot = wanted
                            if durable:
                                os.replace(staged, path)
                                staged = None
                            details = dict(slot=index, admitted_at=now(), wait_seconds=time.monotonic() - began,
                                           admitted_monotonic_ns=time.monotonic_ns())
                if slot is None:
                    if bell is None:
                        bell = _doorbell(root)
                    _wait_for_release(bell, WAIT_FALLBACK_SECONDS)
            if bell is not None:
                os.close(bell)
                bell = None
            if durable:
                fsync_directory(root)  # The reservation is durable before admitted work starts.
            try:
                yield details
            finally:
                # In monitor(), this runs AFTER nested monitor threads have joined.
                # Cleanup failure keeps the reservation for explicit/safe recovery.
                if settled():
                    if durable:
                        release = _staged_slot(root, {**slot, 'released': True})
                        try:
                            with lock(root / 'admission.lock'):
                                if read(path) != slot:
                                    raise ProcessError('Tool admission pointer changed before release')
                                os.replace(release, path)
                        finally:
                            release.unlink(missing_ok=True)
                        fsync_directory(root)
                    released = True
    finally:
        if bell is not None:
            os.close(bell)
        if staged is not None:
            staged.unlink(missing_ok=True)
        if released:
            _ring(root)  # After the slot flock is dropped by the ExitStack.


@contextmanager
def tool_admission(directory: Path, document: dict, cancelled):
    """Monitor-held admission, retained until registered child resources settle."""
    selected = document['request'].get('admission')
    if selected is None:
        yield None
        return
    limits = document['request']['resource_limits']
    pointer = dict(directory=str(directory.absolute()), request_sha256=document['sha256'])
    with _admission_slots(selected, pointer, {key:limits.get(key, 0) for key in ('memory_bytes', 'pids')},
            cancelled, document['request']['timeout_seconds'], lambda: resources_settled(directory)) as details:
        yield details


@contextmanager
def host_phase(policy, directory: Path, phase: str, *, cancel_file=None, monitored=False):
    """Bound inline CPU work, or one authenticated Worker's postprocessing.

    Pure host leases never contain child jobs. A monitored Worker instead pins
    its original job/monitor and retains the reservation until those registered
    children settle. Timing events describe work/flock, not deferred recovery.
    """
    selected = admission_policy(policy)
    if selected is None:
        yield None
        return
    if set(selected) != {'directory', 'slots'}:
        raise ProcessError('Inline host admission accepts a CPU slot budget only')
    if not phase or len(phase) > 64 or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in phase):
        raise ProcessError('Invalid inline host phase')
    directory = Path(directory).absolute()
    pointer = dict(kind='host-phase', directory=str(directory), phase=phase)
    settled = lambda: True
    if monitored:
        parent = _monitored_parent()
        if parent is None:
            raise ProcessError('Monitored host admission requires the actual monitored child')
        parent, token, started = parent
        pointer = dict(directory=str(parent.absolute()), request_sha256=token,
                       owner=started['owner'], phase=phase)
        settled = lambda: resources_settled(parent)
    timing = dict(phase=phase, requested_monotonic_ns=time.monotonic_ns(), requested_at=now())
    if monitored:
        timing['monitored_job'] = dict(directory=pointer['directory'], request_sha256=token,
                                       owner=started['owner'])
        timing['reservation_release'] = 'original-job-resources-settled'
    timing['phase_id'] = f"{timing['requested_monotonic_ns']:x}-{threading.get_native_id():x}"
    def event(name, **fields):
        try:
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
            path = directory / 'host-phase-events.jsonl'
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, 'ab', buffering=0) as stream:
                stream.write(encode(dict(timing, event=name, **fields)) + b'\n')
        except (OSError, ValueError):
            pass  # Missing diagnostics are not zero time and cannot erase a result.
    event('requested')
    cancelled = lambda: cancel_file is not None and Path(cancel_file).exists()
    admitted = False
    status = 'completed'
    try:
        with _admission_slots(selected, pointer, dict(memory_bytes=0, pids=0), cancelled, None,
                              settled, durable=monitored) as details:
            timing.update(details)
            admitted = True
            event('admitted')
            try:
                yield details
            finally:
                timing['finished_monotonic_ns'] = time.monotonic_ns()
                timing['work_seconds'] = (timing['finished_monotonic_ns']-timing['admitted_monotonic_ns'])/1e9
    except BaseException as exc:
        status = 'cancelled' if isinstance(exc, InterruptedError) else 'failed'
        raise
    finally:
        if admitted:
            timing.update(finished_at=now(), released_monotonic_ns=time.monotonic_ns())
        event('finished', status=status, admitted=admitted)


def spec(directory: Path) -> dict:
    document = read(directory / 'request.json')
    if document.get('sha256') != sha256_bytes(encode(document.get('request'))):
        raise ProcessError('Process request hash mismatch')
    return document


def status(directory: Path) -> dict:
    document = spec(directory)
    receipt = directory / 'receipt.json'
    if receipt.exists():
        result = read(receipt)
        if result['request_sha256'] != document['sha256']:
            raise ProcessError('Process receipt request mismatch')
        for output in result.get('outputs', []):
            path = Path(output['path'])
            if path.is_symlink() or sha256_file(path) != output['sha256']:
                raise ProcessError('Process output hash mismatch')
        return result
    started = read(directory / 'started.json') if (directory / 'started.json').exists() else None
    launch = read(directory / 'launch.json') if (directory / 'launch.json').exists() else None
    owner = started.get('owner') if started else launch
    return {'status': 'running' if alive(owner) else ('orphaned' if started else 'queued'),
            'owner': owner, 'request_sha256': document['sha256'],
            'started_at': started.get('started_at') if started else None,
            'heartbeat': read(directory / 'heartbeat.json') if (directory / 'heartbeat.json').exists() else None}


def submit(directory: Path, command: list[str], *, cwd: Path, environment: dict[str, str],
           stdout: Path, stderr: Path, timeout: float | None = None,
           outputs: tuple[Path, ...] = (), cancel_file: Path | None = None,
           resource_limits: dict | None = None, watch_paths: tuple[Path, ...] = (),
           discard_output: bool = False, admission: dict | None = None,
           log_paths: tuple[Path, ...] = ()) -> None:
    directory = directory.absolute()
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    if directory.is_symlink():
        raise ProcessError('Symbolic process job directory')
    if timeout is not None and (isinstance(timeout, bool) or timeout <= 0):
        raise ProcessError('Process timeout must be positive')
    executable = Path(command[0]).resolve()
    environment = {key: value for key, value in environment.items()
                   if key not in ('VG_DURABLE_PROCESS_ID', 'VG_DURABLE_JOB_DIR', 'VG_DURABLE_NOTIFY_FD')}
    request = {'command': command, 'executable_sha256': sha256_file(executable),
               'cwd': str(cwd), 'environment': environment, 'stdout': str(stdout), 'stderr': str(stderr),
               'timeout_seconds': timeout, 'outputs': [str(path) for path in outputs],
               'cancel_file': str(cancel_file) if cancel_file else None,
               'resource_limits': budgets.resolve(resource_limits),
               'watch_paths': [str(path.absolute()) for path in watch_paths],
               'discard_output': discard_output}
    if admission is not None:
        request['admission'] = admission_policy(admission)
    if log_paths:
        request['log_paths'] = [str(path.absolute()) for path in log_paths]
    document = {'schema_version': 1, 'request': request, 'sha256': sha256_bytes(encode(request))}
    with lock(directory / 'submit.lock'):
        path = directory / 'request.json'
        if path.exists():
            if spec(directory) != document:
                raise ProcessError('An existing process job has different inputs; create a new Execution')
        else:
            write(path, document)
    ensure_started(directory)


def ensure_started(directory: Path) -> None:
    """Start/reconnect only the monitor; a dispatch intent prohibits EDA replay."""
    with lock(directory / 'launch.lock'):
        observed = status(directory)
        if observed['status'] not in ('queued', 'orphaned'):
            return
        # Recovery preserves the old dispatch intent. Its live launch receipt,
        # not that dead intent's owner, prevents a new monitor on every poll.
        launch = directory / 'launch.json'
        if launch.exists() and alive(read(launch)):
            return
        if observed['status'] == 'queued' and _delegate(directory, observed['request_sha256']):
            return
        from veriloggym._runtime import host_process
        identity = host_process.launch('monitor', directory)
        write(directory / 'launch.json', identity)


def _monitored_parent():
    """Authenticate the existing monitor environment against this exact child."""
    raw, token = os.environ.get('VG_DURABLE_JOB_DIR'), os.environ.get('VG_DURABLE_PROCESS_ID')
    if not raw or not token:
        return None
    parent = Path(raw)
    if spec(parent)['sha256'] != token:
        raise ProcessError('Nested process parent identity mismatch')
    started = read(parent / 'started.json')
    if started['child'] != process_identity(os.getpid()) or not alive(started['owner']):
        return None
    return parent, token, started


def _delegate(directory: Path, request_sha256: str) -> bool:
    """Only the actual monitored child may enlist its parent's supervisor.

    This routing is not part of the command identity: a recovered Worker may
    reconnect the same phase from a different parent job, without redispatch.
    """
    parent = _monitored_parent()
    if parent is None:
        return False
    parent, token, _ = parent
    with lock(parent / 'resources.lock'):
        if (parent / 'receipt.json').exists():
            return False
        resources_path = parent / 'resources.json'
        resources = read(resources_path) if resources_path.exists() else {'containers': []}
        entry = {'token': token, 'directory': str(directory.absolute()), 'request_sha256': request_sha256}
        if entry not in resources.setdefault('process_jobs', []):
            resources['process_jobs'].append(entry)
            write(resources_path, resources)
    # Notification only: durable registration above remains authoritative.
    # A missing/closed descriptor falls back to the monitor's bounded poll.
    try:
        os.eventfd_write(int(os.environ['VG_DURABLE_NOTIFY_FD']), 1)
    except (KeyError, ValueError, OSError):
        pass
    return True


def wait(directory: Path) -> dict:
    while True:
        result = status(directory)
        if result['status'] in ('queued', 'orphaned'):
            ensure_started(directory)
        elif result['status'] != 'running':
            return result
        elif result['started_at'] is not None:
            # started.json is published while the monitor holds this lock.
            # Completion OR monitor death releases it; re-read the receipt
            # and ownership afterwards, retaining the same recovery checks.
            with lock(directory / 'owner.lock'):
                pass
            continue
        # Only startup is polled; a running job waits on its lifetime lock.
        # Avoid imposing a 100 ms floor on each short runner/collector phase.
        time.sleep(.01)


def run(directory: Path, command: list[str], **kwargs) -> dict:
    submit(directory, command, **kwargs)
    return wait(directory)


def cancel(directory: Path) -> None:
    spec(directory)
    write(directory / 'cancel.json', {'requested_at': now()})
    ensure_started(directory)


def register_container(name: str, *, executable: str | None = None, context: str | None = None) -> str | None:
    """Trusted runners register BEFORE docker run; return the ownership label.

    This is not an Agent API. Unmanaged/legacy calls retain their own teardown.
    The intent survives runner SIGKILL and even a docker-create/import race.
    """
    raw, token = os.environ.get('VG_DURABLE_JOB_DIR'), os.environ.get('VG_DURABLE_PROCESS_ID')
    if not raw or not token:
        return None
    directory = Path(raw)
    if spec(directory)['sha256'] != token:
        raise ProcessError('Container registration job identity mismatch')
    if not name.startswith('vg-') or not all(c.isalnum() or c == '-' for c in name):
        raise ProcessError('Invalid owned container name')
    executable = shutil.which(executable or 'docker')
    if executable is None:
        raise ProcessError('Docker is unavailable')
    with lock(directory / 'resources.lock'):
        path = directory / 'resources.json'
        resources = read(path) if path.exists() else {'containers': []}
        entry = {'name': name, 'executable': executable, 'token': token}
        if context is not None:
            entry['context'] = context
        if entry not in resources['containers']:
            resources['containers'].append(entry)
        write(path, resources)
    return 'org.veriloggym.process=' + token


def register_container_lease(state_path: Path, lease_id: str) -> None:
    """Watch a borrowed container, without taking ownership of its pool.

    The candidate cannot see this host-only lease file. A successful borrower
    returns the slot before exiting. A killed borrower leaves its lease active;
    the existing process monitor then retires exactly that container. A later
    lease must never be cancelled by an earlier process monitor.
    """
    raw, token = os.environ.get('VG_DURABLE_JOB_DIR'), os.environ.get('VG_DURABLE_PROCESS_ID')
    if not raw or not token:
        return
    directory = Path(raw)
    if spec(directory)['sha256'] != token:
        raise ProcessError('Container lease registration job identity mismatch')
    state = read(state_path)
    if state.get('lease_id') != lease_id or state.get('status') != 'leased':
        raise ProcessError('Container lease is not active')
    with lock(directory / 'resources.lock'):
        path = directory / 'resources.json'
        resources = read(path) if path.exists() else {'containers': []}
        entry = {'token': token, 'state_path': str(state_path.absolute()), 'lease_id': lease_id}
        if entry not in resources.setdefault('container_leases', []):
            resources['container_leases'].append(entry)
        write(path, resources)


def retire_leased_container(state_path: Path, expected_lease: str | None = None) -> dict:
    """One retirement attempt per generation, under the caller's slot lock.

    Intent is durable BEFORE Docker. A timeout or interrupted monitor cannot
    prove that the daemon stopped working, so neither a borrower nor a recovery
    monitor may automatically repeat that attempt. Reconciliation is explicit.
    """
    state = read(state_path)
    if expected_lease is not None and state.get('lease_id') != expected_lease:
        return {'status': 'lease-already-returned-or-replaced'}
    if container_lease_uncertain(state):
        raise ContainerLeaseQuarantined('Pool slot ' + state['slot_id'] +
            ' needs explicit lifecycle reconciliation; no automatic retirement')
    if state.get('status') == 'retired':
        return {'status': 'retired', 'lease_id': state.get('lease_id'),
                'container': state.get('container_id') or state.get('container_name')}
    if expected_lease is not None and state.get('status') != 'leased':
        return {'status': 'lease-already-returned-or-replaced'}
    name = state.get('container_id') or state.get('container_name')
    state.update(status='retiring', retirement=dict(started_at=now(), phase='inspect',
        lease_id=state.get('lease_id'), generation=state.get('generation'), container=name))
    write(state_path, state)
    try:
        if name:
            command = [shutil.which('docker') or 'docker', 'inspect', '--type', 'container', name]
            inspected = subprocess.run(command, capture_output=True, text=True, timeout=15)
            if inspected.returncode == 0:
                container = json.loads(inspected.stdout)[0]
                labels = container.get('Config', {}).get('Labels', {})
                expected = {'org.veriloggym.pool': state['pool_id'],
                            'org.veriloggym.slot': state['slot_id'],
                            'org.veriloggym.generation': state['generation']}
                identifier = container['Id']
                if (any(labels.get(k) != v for k, v in expected.items()) or len(identifier) != 64
                        or any(c not in '0123456789abcdef' for c in identifier)
                        or state.get('container_id') and state['container_id'] != identifier):
                    raise ProcessError('Refusing to retire a pooled container without exact ownership labels and ID')
                state['retirement'].update(phase='remove', container_id=identifier)
                write(state_path, state)
                subprocess.run([command[0], 'rm', '-f', identifier], capture_output=True, text=True,
                               timeout=20, check=True)
            elif 'no such' not in inspected.stderr.casefold():
                raise subprocess.CalledProcessError(inspected.returncode, command,
                    output=inspected.stdout, stderr=inspected.stderr)
        state.update(status='retired', retired_at=now())
        state['retirement']['phase'] = 'complete'
        write(state_path, state)
    except BaseException as error:
        quarantine_container_lease(state_path, state.get('lease_id'), error, phase='retire')
        raise
    return {'status': 'retired', 'lease_id': state.get('lease_id'), 'container': name}


def container_lease_uncertain(state: dict) -> bool:
    """Also recognize write-ahead intent left by SIGKILL/old ambiguous starts."""
    return (state.get('status') in ('quarantined', 'retiring')
        or state.get('status') != 'retired' and (
            state.get('container_start', {}).get('phase') == 'dispatching'
            or bool(state.get('container_name')) and not state.get('container_id')))


def record_container_lease_failure(state_path: Path, lease_id, error, *, phase, quarantine=False):
    """Host-only CodeV lease evidence. Never replace a newer lease or first error.

    Diagnostic publication must not mask the original exception. If quarantine
    publication fails, the earlier retiring/start intent still blocks reuse.
    """
    from data.shared.codev_r1.lib import result_protocol as results
    try:
        state = read(state_path)
        if state.get('lease_id') != lease_id:
            raise ProcessError('Lease changed before recording container failure')
        details = dict(phase=phase, **results.error_details(error))
        state.setdefault('first_failure', details)
        if quarantine:
            state.update(status='quarantined', quarantined_at=now())
            state['quarantine_error'] = details
        write(state_path, state)
    except BaseException as diagnostic_error:
        # An older result_protocol without the helper must not turn this
        # diagnostic into a new exception that masks the original failure.
        add = getattr(results, 'add_secondary_error', None)
        if add is not None:
            add(error, diagnostic_error, 'lease-failure-publication')
        else:
            error.add_note('lease-failure-publication: ' + repr(diagnostic_error))


def quarantine_container_lease(state_path: Path, lease_id, error, *, phase):
    # Also fence the current unwinding caller if publishing the quarantine fails.
    error.pool_lifecycle_uncertain = True
    record_container_lease_failure(state_path, lease_id, error, phase=phase, quarantine=True)


def _cleanup_container_lease(item: dict, token: str) -> dict:
    if item['token'] != token:
        raise ProcessError('Container lease cleanup ownership mismatch')
    path = Path(item['state_path'])
    try:
        with lock(path.parent / 'lease.lock', blocking=False):
            return retire_leased_container(path, item['lease_id'])
    except BlockingIOError:
        # The dead command cannot still hold this flock. Another borrower now
        # owns the slot; it is responsible for retiring the preceding dirty one.
        return {'status': 'slot-owned-by-another-borrower'}


def _cleanup_resources(directory: Path, token: str) -> list[dict]:
    path = directory / 'resources.json'
    if not path.exists():
        return []
    results = []
    resources = read(path)
    for item in resources.get('containers', []):
        if item['token'] != token:
            raise ProcessError('Container cleanup ownership mismatch')
        runtime_command = [item['executable'], *(['--context', item['context']] if 'context' in item else [])]
        command = [*runtime_command, 'inspect', '--type', 'container', item['name']]
        observed = subprocess.run(command, capture_output=True, text=True, timeout=15)
        if observed.returncode != 0:
            if 'No such' not in observed.stderr:
                raise ProcessError('Cannot inspect registered container for teardown')
            results.append({'name': item['name'], 'status': 'already-absent'})
            continue
        container = json.loads(observed.stdout)[0]
        identifier = container['Id']
        if (container.get('Config', {}).get('Labels', {}).get('org.veriloggym.process') != token
                or len(identifier) != 64 or any(c not in '0123456789abcdef' for c in identifier)):
            raise ProcessError('Refusing to remove a container without the exact ownership label')
        # Full inspected ID, not a user name/glob or potentially reused name.
        subprocess.run([*runtime_command, 'rm', '-f', identifier],
                       capture_output=True, text=True, timeout=20, check=True)
        results.append({'name': item['name'], 'id': identifier, 'status': 'removed'})
    leases = [_cleanup_container_lease(item, token) for item in resources.get('container_leases', [])]
    write(directory / 'resource-cleanup.json', {'containers': results, 'container_leases': leases, 'finished_at': now()})
    return results


def monitor(directory: Path) -> None:
    from veriloggym._runtime import storage_accounting as storage
    root = storage.owning_root(directory)
    with (storage.path_mutation(root, directory, guard=directory.relative_to(root).as_posix())
          if root is not None else nullcontext()):
        _monitor_jobs(directory)


def _monitor_jobs(directory: Path) -> None:
    """Reuse this detached interpreter for jobs submitted by its command.

    Each thread runs the SAME monitor and owns a separate lifetime lock,
    process group, receipt and resource cleanup. Its kernel thread identity
    lets a waiter detect a failed thread even while other jobs remain alive.
    """
    token = spec(directory)['sha256']
    children = {}

    def supervise(*, cancel=False):
        path = directory / 'resources.json'
        for item in read(path).get('process_jobs', []) if path.exists() else []:
            child = Path(item['directory'])
            if item['token'] != token or child == directory:
                raise ProcessError('Nested process ownership mismatch')
            if child not in children or (
                    not children[child].is_alive() and not (child / 'receipt.json').exists()
                    and status(child)['status'] in ('queued', 'orphaned')):
                if spec(child)['sha256'] != item['request_sha256']:
                    raise ProcessError('Nested process request changed')
                thread = threading.Thread(target=_monitor_entry, args=(child,))
                thread.start()
                children[child] = thread
            if cancel:
                write(child / 'cancel.json', {'requested_at': now()})
        if cancel:
            for child in children:
                wait(child)

    with ExitStack() as admissions:
        try:
            _monitor(directory, supervise, admissions)
        except BlockingIOError:
            # Another owner holds the job. Losing this lock never authorizes
            # cancelling its commands or nested jobs.
            raise
        except BaseException:
            supervise(cancel=True)
            raise
        finally:
            # Publish the command's receipt before waiting for nested jobs: when
            # a Worker dies, its replacement reconnects the live EDA. Its tool
            # reservation stays held until those nested monitors stop as well.
            for thread in children.values():
                thread.join()


def _monitor_entry(directory):
    try:
        monitor(directory)
    except BlockingIOError:
        pass


def _monitor(directory: Path, supervise, admissions: ExitStack) -> None:
    with lock(directory / 'owner.lock', blocking=False):
        document = spec(directory)
        request = document['request']
        if (directory / 'receipt.json').exists():
            return
        started_path = directory / 'started.json'
        if started_path.exists():
            previous = read(started_path)
            _stop(previous.get('child'), document['sha256'])
            try:
                supervise(cancel=True)
                _cleanup_resources(directory, document['sha256'])
                cleanup_error = ''
            except Exception as exc:
                cleanup_error = f' Resource cleanup needs attention: {exc}'
            write(directory / 'receipt.json', {'schema_version': 1, 'request_sha256': document['sha256'],
                'status': 'lost', 'exit_code': None, 'started_at': previous['started_at'], 'finished_at': now(),
                'text': 'Process monitor was lost. Tool outcome is uncertain; no automatic redispatch.' + cleanup_error,
                'outputs': []})
            return
        started = {'owner': process_identity(threading.get_native_id()), 'child': None, 'started_at': now()}
        # Write-ahead intent: a crash between Popen and child identity may leave
        # an unidentified child, but cannot silently run this command twice.
        write(started_path, started)
        process = None
        notification = child_descriptor = None
        outcome, code, message = 'failed', None, ''
        resource_failure = None
        limits = request['resource_limits']
        from veriloggym._runtime import storage_accounting as storage
        storage_root = storage.owning_root(directory)
        storage_checked_at = 0.
        storage_stopped = False
        def cancelled(fresh=False):
            nonlocal storage_checked_at, storage_stopped
            if storage_root is not None:
                # Waits poll at most every 2 s; the last check before a
                # dispatch is always fresh, so a storage stop issued while
                # this job queued can never be missed by a cached result.
                if fresh or time.monotonic() - storage_checked_at >= 2:
                    storage_checked_at = time.monotonic()
                    try:
                        storage.check(storage_root, free_space=False)
                    except (storage.MonitorError, budgets.ResourceLimitError):
                        storage_stopped = True
                if storage_stopped:
                    return True
            return ((directory / 'cancel.json').exists()
                    or request['cancel_file'] is not None and Path(request['cancel_file']).exists())
        try:
            if cancelled():
                outcome, message = 'cancelled', 'Cancelled before process dispatch'
            else:
                if sha256_file(Path(request['command'][0]).resolve()) != request['executable_sha256']:
                    raise ProcessError('Executable changed after submission')
                stdout, stderr = Path(request['stdout']), Path(request['stderr'])
                stdout.parent.mkdir(parents=True, exist_ok=True)
                stderr.parent.mkdir(parents=True, exist_ok=True)
                with (open(os.devnull, 'wb', buffering=0) if request['discard_output'] else stdout.open('xb', buffering=0)) as out, \
                     (open(os.devnull, 'wb', buffering=0) if request['discard_output'] else stderr.open('xb', buffering=0)) as err:
                    def resource_check():
                        if storage_root is not None:
                            try:
                                storage.check(storage_root, free_space=False)
                            except budgets.ResourceLimitError as error:
                                return error.resource_failure
                        if not limits:
                            return None
                        used = os.fstat(out.fileno()).st_size + os.fstat(err.fileno()).st_size
                        for name in request.get('log_paths', ()):
                            try:
                                used += Path(name).lstat().st_size
                            except FileNotFoundError:
                                pass
                        if 'log_bytes' in limits and used > limits['log_bytes']:
                            return budgets.violation('log_bytes', limits['log_bytes'], used)
                        failure = budgets.free_space_violation(directory, limits)
                        if failure:
                            return failure
                        for root in request['watch_paths']:
                            failure = budgets.tree_violation(Path(root), limits)
                            if failure:
                                return failure
                        return None

                    initial_failure = budgets.free_space_violation(directory, limits)
                    if initial_failure:
                        resource_failure = initial_failure
                        raise ProcessError('Resource safety reserve is unavailable before dispatch')
                    admitted = admissions.enter_context(tool_admission(directory, document, cancelled))
                    if admitted is not None:
                        started['admission'] = admitted
                        write(started_path, started)
                    # Waiting for a slow recovery/allocator lock can consume
                    # the deadline. Never launch a tool after that wait expires.
                    if cancelled(fresh=True):
                        raise InterruptedError('Cancelled before admitted tool dispatch')
                    if admitted is not None and request['timeout_seconds'] is not None and admitted['wait_seconds'] >= request['timeout_seconds']:
                        raise TimeoutError('Tool admission exceeded the command wall-time budget')
                    notification = os.eventfd(0, os.EFD_CLOEXEC | os.EFD_NONBLOCK)
                    child_environment = {**request['environment'], 'VG_DURABLE_PROCESS_ID': document['sha256'],
                                         'VG_DURABLE_JOB_DIR': str(directory),
                                         'VG_DURABLE_NOTIFY_FD': str(notification)}
                    from veriloggym._runtime import host_process
                    process = host_process.start(request['command'], cwd=request['cwd'], env=child_environment,
                        stdin=subprocess.DEVNULL, stdout=out, stderr=err, start_new_session=True,
                        close_fds=True, pass_fds=(notification,))
                    started['child'] = process_identity(process.pid)
                    write(started_path, started)
                    if hasattr(os, 'pidfd_open'):
                        child_descriptor = os.pidfd_open(process.pid)
                    tick, beat = time.monotonic() - (admitted['wait_seconds'] if admitted else 0), 0.
                    while process.poll() is None:
                        supervise()
                        current = time.monotonic()
                        if current - beat >= 2:
                            write(directory / 'heartbeat.json', {'observed_at': now(), 'owner': started['owner'],
                                                                 'child': started['child']})
                            beat = current
                            resource_failure = resource_check()
                            if resource_failure:
                                outcome, message = 'failed', f"Resource limit exceeded: {resource_failure['key']} (soft guard); output is interrupted, not complete."
                                _stop(started['child'], document['sha256'])
                                break
                        if cancelled():
                            outcome, message = 'cancelled', 'Process cancellation requested'
                            _stop(started['child'], document['sha256'])
                            break
                        if request['timeout_seconds'] is not None and current - tick >= request['timeout_seconds']:
                            outcome, message = 'timed-out', 'Process exceeded its wall-time budget'
                            _stop(started['child'], document['sha256'])
                            break
                        descriptors = [notification] + ([child_descriptor] if child_descriptor is not None else [])
                        ready, _, _ = select.select(descriptors, [], [], .05)
                        if notification in ready:
                            os.eventfd_read(notification)
                    code = process.wait()
                    _stop(started['child'], document['sha256'])
                    if not resource_failure:
                        resource_failure = resource_check()
                        if resource_failure:
                            outcome, message = 'failed', f"Resource limit exceeded: {resource_failure['key']} (soft guard)."
                    if not message:
                        outcome = 'exited'
        except (InterruptedError, TimeoutError) as exc:
            if process is not None:
                _stop(started.get('child'), document['sha256'])
                code = process.wait()
            outcome = 'cancelled' if isinstance(exc, InterruptedError) else 'timed-out'
            message = str(exc)
        except Exception as exc:
            message = f'{type(exc).__name__}: {exc}'
            if process is not None:
                _stop(started.get('child'), document['sha256'])
                code = process.wait()
        finally:
            for descriptor in (notification, child_descriptor):
                if descriptor is not None:
                    os.close(descriptor)
        outputs = []
        storage_reason = None
        if storage_root is not None:
            storage_reason = storage.stop_reason(storage_root)
            if storage_reason is not None:
                resource_failure = resource_failure or storage_reason['failure']
                message = message or 'Storage monitor requested cancellation'
        try:
            supervise(cancel=outcome != 'exited')
            _cleanup_resources(directory, document['sha256'])
        except Exception as exc:
            outcome, message = 'failed', f'{message} Resource cleanup needs attention: {exc}'
        if outcome == 'exited' and code == 0:
            for raw in request['outputs']:
                path = Path(raw)
                if path.is_symlink() or not path.is_file():
                    outcome, message = 'failed', 'Expected process output is absent or symbolic'
                    break
                outputs.append({'path': raw, 'sha256': sha256_file(path)})
        write(directory / 'receipt.json', {'schema_version': 1, 'request_sha256': document['sha256'],
            'status': outcome, 'exit_code': code, 'started_at': started['started_at'], 'finished_at': now(),
            'text': message, 'outputs': outputs,
            **({'resource_failure': resource_failure} if resource_failure else {}),
            **({'storage_stop': storage_reason} if storage_reason is not None else {})})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('monitor', 'status', 'cancel'))
    parser.add_argument('directory', type=Path)
    args = parser.parse_args()
    if args.command == 'monitor':
        _monitor_entry(args.directory)
    elif args.command == 'cancel':
        cancel(args.directory)
    else:
        print(json.dumps(status(args.directory)))


if __name__ == '__main__':
    main()
