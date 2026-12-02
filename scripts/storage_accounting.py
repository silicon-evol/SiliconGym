"""Root-local asynchronous logical-size snapshots and a soft stop.

Writers publish dirty/active notices, not usage transactions. One independent
monitor measures dirty/active units and updates a derived in-memory total.
Complete receipt audits run on startup and every fifteen seconds.
This is approximate logical usage, not a hard quota or a task scheduler.
"""
from __future__ import annotations
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from veriloggym._runtime import file_io, resource_limits as budgets

DIRECTORY = '.storage-monitor'
INTERVAL_SECONDS, HEARTBEAT_SECONDS, LOST_SECONDS = 1.0, 2.0, 15.0
AUDIT_SECONDS = 15.0


class MonitorError(ValueError):
    pass


def _now():
    return datetime.now(timezone.utc).isoformat()


_SCOPE = threading.local()


@contextmanager
def _pass_scope():
    """Remember directories proven non-symbolic during ONE monitor pass.

    The leaf of every path is still checked on every call; only ancestors
    already verified in this same pass, on this thread, are not re-stat'ed.
    Nothing is retained across passes, threads or processes.
    """
    if getattr(_SCOPE, 'directories', None) is not None:
        yield
        return
    _SCOPE.directories = set()
    try:
        yield
    finally:
        _SCOPE.directories = None


def _safe(root, relative=''):
    root, relative = Path(root).absolute(), Path(relative)
    if relative.is_absolute() or '..' in relative.parts:
        raise MonitorError('unsafe storage unit path')
    path = root / relative
    verified = getattr(_SCOPE, 'directories', None)
    if verified is None:
        if any(item.is_symlink() for item in (path, *path.parents)):
            raise MonitorError('symbolic storage monitor path')
        return path
    if path.is_symlink():
        raise MonitorError('symbolic storage monitor path')
    for item in path.parents:
        if item in verified:
            break  # Its own ancestors were verified together with it.
        if item.is_symlink():
            raise MonitorError('symbolic storage monitor path')
    for item in path.parents:
        if item in verified:
            break
        verified.add(item)
    return path


def _identity(root):
    value = _safe(root).stat()
    return dict(dev=value.st_dev, ino=value.st_ino)


def _read(path):
    return file_io.read_document(_safe(path.parent, path.name))[0]


def _write(path, document):
    _safe(path.parent, path.name)
    file_io.atomic_write_bytes(path, json.dumps(document, sort_keys=True).encode(), mode=0o600)


def _once(path, document, *, compare=True):
    descriptor, name = tempfile.mkstemp(prefix='.publish-', dir=path.parent)
    try:
        with os.fdopen(descriptor, 'wb') as stream:
            stream.write(json.dumps(document, sort_keys=True).encode())
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(name, path)
        except FileExistsError:
            if compare and _read(path) != document:
                raise MonitorError('storage registration identity changed')
            return False
        return True
    finally:
        Path(name).unlink(missing_ok=True)


def policy(root):
    path = _safe(root, DIRECTORY + '/policy.json')
    if not path.exists():
        if not _safe(root, DIRECTORY).exists():
            return None
        # _configure publishes the control directory atomically WITH its
        # policy; a concurrent starter may have done so between these checks.
        if not path.exists():
            raise MonitorError('incomplete storage monitor configuration')
    value = _read(path)
    if value['root'] != _identity(root):
        raise MonitorError('storage monitor belongs to another root')
    return value


def _configure(root, limits, *, offline=False):
    root = _safe(root)
    root.mkdir(parents=True, exist_ok=True)
    current = policy(root)
    if current is not None:
        if current['limits'] != dict(limits):
            raise MonitorError('storage budget differs from the frozen root policy')
        return
    if not offline and any(path.name != DIRECTORY for path in root.iterdir()):
        raise MonitorError('nonempty root requires explicit offline registration')
    control = root / DIRECTORY
    # Publish the complete tiny configuration atomically, not a half-created
    # control directory that concurrent starters mistake for corruption.
    temporary = Path(tempfile.mkdtemp(prefix='.' + root.name + '-storage-', dir=root.parent))
    names = ('units', 'usage', 'dirty', 'claimed', 'active')
    try:
        for name in names:
            (temporary / name).mkdir(mode=0o700)
        _write(temporary / 'policy.json', dict(schema_version=1, root=_identity(root), limits=dict(limits),
            state='offline-registration' if offline else 'ready'))
        try:
            os.rename(temporary, control)
        except OSError:
            if not control.is_dir():
                raise
            if policy(root)['limits'] != dict(limits):
                raise MonitorError('storage budget differs from the frozen root policy')
    finally:
        if temporary.exists():
            (temporary / 'policy.json').unlink(missing_ok=True)
            for name in names:
                (temporary / name).rmdir()
            temporary.rmdir()


def _process():
    from veriloggym._runtime.durable_process import process_identity
    return process_identity(os.getpid())


def _alive(identity):
    from veriloggym._runtime.durable_process import alive
    return alive(identity)


def start(root, limits, *, restart=False):
    """Mutating service entry; never wait for aggregation or its lifetime lock."""
    if not limits:
        return
    root = _safe(root)
    _configure(root, limits)
    selected = policy(root)
    if selected['state'] != 'ready':
        raise MonitorError('offline registration must be explicitly finished')
    control, launch = root / DIRECTORY, root / DIRECTORY / 'launch.json'
    if launch.exists() and not restart:
        return  # Lost monitors are reported, never silently restarted.
    if launch.exists() and _alive(_read(launch)['process']):
        return
    if restart:
        launch.unlink(missing_ok=True)  # Explicit operator action; never clear stop.
        (control / 'heartbeat.json').unlink(missing_ok=True)
    if not _once(launch, dict(root=selected['root'], process=_process(), started_at=_now(),
                             monotonic=time.monotonic(), state='starting'), compare=False):
        return
    try:
        with (control / 'monitor.log').open('ab', buffering=0) as log:
            child = subprocess.Popen([sys.executable, '-B', str(Path(__file__).absolute()), 'monitor', str(root)],
                stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True, close_fds=True)
        from veriloggym._runtime.durable_process import process_identity
        _write(launch, dict(root=selected['root'], process=process_identity(child.pid), started_at=_now(),
                           monotonic=time.monotonic()))
    except Exception as error:
        _stop(root, error)
        raise
    threading.Thread(target=child.wait, daemon=True).start()


def stop_reason(root):
    # Failure observation must itself be safe during durable cleanup. Keep a
    # corrupt original marker as evidence; never treat it as an absent stop.
    try:
        path = _safe(root, DIRECTORY + '/stop.json')
        if not path.exists():
            return None
        reason = _read(path)
        if (reason['root'] != _identity(root) or not isinstance(reason['reason'], str)
                or not isinstance(reason['text'], str) or 'failure' not in reason):
            raise MonitorError('invalid storage stop marker or root identity')
        return reason
    except Exception as error:
        return _reason(root, error)


def _reason(root, error, failure=None):
    try:
        identity = _identity(root)
    except OSError:
        identity = None
    return dict(schema_version=1, root=identity, created_at=_now(),
        reason=type(error).__name__, text=str(error)[:1024], failure=failure)


def _stop(root, error, *, failure=None):
    document = _reason(root, error, failure)
    try:
        path = _safe(root, DIRECTORY + '/stop.json')
        _once(path, document, compare=False)
    except Exception:
        # Physical ENOSPC or broken control ancestry cannot prevent a job's
        # original failure receipt. Its storage_stop still carries this reason.
        pass
    return stop_reason(root) or document


def check(root, *, free_space=True):
    """O(1) health/stop reads and optional free-space safety; never total usage."""
    try:
        selected = policy(root)
        if selected is None:
            return
        reason = stop_reason(root)
        if reason is None:
            control = _safe(root, DIRECTORY)
            launch = _read(control / 'launch.json')
            heartbeat = control / 'heartbeat.json'
            latest = _read(heartbeat) if heartbeat.exists() else launch
            if (latest['root'] != selected['root'] or not _alive(latest['process'])
                    or time.monotonic() - latest['monotonic'] > LOST_SECONDS):
                raise MonitorError('storage monitor is unavailable or its heartbeat expired')
    except Exception as error:
        reason = _stop(root, error)
    if reason is not None:
        if reason['failure'] is not None:
            raise budgets.ResourceLimitError(reason['failure'])
        raise MonitorError('storage monitor stopped: ' + reason['reason'] + ': ' + reason['text'])
    if free_space:
        failure = budgets.free_space_violation(Path(root), selected['limits'])
        if failure is not None:
            _stop(root, MonitorError('storage free-space safety limit exceeded'), failure=failure)
            raise budgets.ResourceLimitError(failure)


def owning_root(path):
    for root in Path(path).absolute().parents:
        if (root / DIRECTORY).exists():
            policy(root)
            return root
    return None


def _registration(root, relative, kind):
    relative = Path(relative).as_posix()
    _safe(root, relative)
    if relative == '.' or Path(relative).parts[0] == DIRECTORY:
        raise MonitorError('invalid storage unit')
    parts = Path(relative).parts
    if kind == 'tree' and len(parts) == 3 and parts[1] == 'records':
        kind = 'record'
    elif kind == 'tree' and len(parts) == 2 and parts[0] == '.requests':
        kind = 'request'
    for parent in Path(relative).parents:
        if parent == Path('.'):
            continue
        previous = _safe(root, DIRECTORY + '/units/' + hashlib.sha256(parent.as_posix().encode()).hexdigest() + '.json')
        if previous.exists():
            owner = _read(previous)
            if owner['kind'] in ('tree', 'record', 'request', 'opaque') or (
                    owner['kind'] == 'workspace' and Path(relative).relative_to(parent).parts[0] != 'records'):
                if owner['kind'] == 'opaque':
                    raise MonitorError('offline opaque history requires explicit offline update')
                return owner
    key = hashlib.sha256(relative.encode()).hexdigest()
    receipt = (relative + '/.state/storage-usage.json' if kind == 'record'
               else DIRECTORY + '/usage/' + key + '.json')
    document = dict(root=_identity(root), relative=relative, kind=kind, key=key, receipt=receipt)
    path = _safe(root, DIRECTORY + '/units/' + key + '.json')
    if not path.exists():
        unit_path = _safe(root, relative)
        if kind == 'tree' and unit_path.is_dir() and next(unit_path.iterdir(), None) is not None:
            raise MonitorError('existing generic subtree requires explicit offline registration')
        _once(path, {**document, 'registered_at': time.time()}, compare=False)
    saved = _read(path)
    if any(saved.get(key) != value for key, value in document.items()):
        raise MonitorError('storage unit identity changed')
    return saved


def _dirty(root, unit):
    _write(_safe(root, DIRECTORY + '/dirty/' + unit['key'] + '.json'),
        dict(unit=unit['key'], revision=uuid.uuid4().hex, observed_at=_now(), notified_at=time.time()))


@contextmanager
def _writer(root, relative, *, kind, guard=None):
    if policy(root) is None:
        yield
        return
    unit = _registration(root, relative, kind)
    active = _safe(root, DIRECTORY + '/active/' + uuid.uuid4().hex + '.json')
    _write(active, dict(unit=unit['key'], process=_process(), guard=guard))
    _dirty(root, unit)
    failure = None
    try:
        yield
    except BaseException as error:
        failure = error
        raise
    finally:
        # Publish before dropping the active marker. The monitor sees either
        # a new dirty revision or an active unit that it must revisit.
        try:
            _dirty(root, unit)
            if guard is None:
                active.unlink(missing_ok=True)
            else:
                _write(active, dict(unit=unit['key'], process=_process(), guard=guard, released=True))
        except Exception as error:
            _stop(root, error)
            if failure is None:
                raise
            failure.add_note('Storage dirty notification failed: ' + repr(error))


@contextmanager
def creation(root, relative, *, kind='tree'):
    check(root)
    with _writer(root, relative, kind=kind):
        yield


@contextmanager
def path_mutation(root, path, *, kind=None, guard=None):
    if policy(root) is None:
        yield
        return
    relative = Path(path).absolute().relative_to(Path(root).absolute())
    parts = relative.parts
    if len(parts) >= 2 and parts[0] == '.requests' and parts[1].startswith('request-'):
        unit, selected = Path(*parts[:2]), 'tree'
    elif parts and not parts[0].startswith('.') and (Path(root) / parts[0] / 'workspace.yaml').is_file():
        unit, selected = ((Path(*parts[:3]), 'tree') if len(parts) >= 3 and parts[1] == 'records'
                          else (Path(parts[0]), 'workspace'))
    else:
        for parent in reversed(relative.parents):
            if parent == Path('.'):
                continue
            directory = _safe(root, parent)
            if not directory.exists():
                with _writer(root, parent.as_posix(), kind='directory'):
                    directory.mkdir(exist_ok=True, mode=0o700)
        unit, selected = relative, 'tree'
    with _writer(root, unit.as_posix(), kind=kind or selected, guard=guard):
        yield


def measure(root, relative, kind='tree'):
    """One registered current unit; logical sizes, no symlink target traversal."""
    path = _safe(root, Path(relative).parent) / Path(relative).name
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return 0, 0
    if not stat.S_ISDIR(metadata.st_mode):
        return (metadata.st_size if stat.S_ISREG(metadata.st_mode) else 0), 1
    size, count = 0, 1
    if kind == 'directory':
        return size, count
    stack = [path]
    while stack:
        current = stack.pop()
        try:
            rows = os.scandir(current)
        except FileNotFoundError:
            continue  # A live cleanup may remove a previously queued directory.
        with rows:
            for row in rows:
                try:
                    value = row.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
                count += 1
                if stat.S_ISREG(value.st_mode):
                    size += value.st_size
                elif stat.S_ISDIR(value.st_mode) and not (
                        kind == 'workspace' and current == path and row.name == 'records'):
                    stack.append(Path(row.path))
    return size, count


def _receipt(root, unit):
    path = _safe(root, unit['receipt'])
    if unit['kind'] == 'record' and not _safe(root, unit['relative']).exists():
        return _safe(root, DIRECTORY + '/usage/' + unit['key'] + '.json')
    return path


def _snapshot(root, unit, *, measured=None, source=None):
    if unit['kind'] == 'opaque' and measured is None:
        raise MonitorError('opaque history may only use explicit offline measurements')
    size, count = measure(root, unit['relative'], unit['kind']) if measured is None else measured
    path = _safe(root, unit['relative'])
    try:
        anchor = _identity(path)
    except FileNotFoundError:
        anchor = None
    receipt = _receipt(root, unit)
    record_receipt = unit['kind'] == 'record' and anchor is not None
    if record_receipt:
        try:
            old_receipt_size = receipt.lstat().st_size
        except FileNotFoundError:
            old_receipt_size = None
        size -= old_receipt_size or 0
        count += int(old_receipt_size is None) + int(not receipt.parent.exists())
    elif unit['kind'] == 'record':
        size, count = 0, 0
    document = dict(schema_version=1, root=unit['root'], relative=unit['relative'], kind=unit['kind'],
        anchor=anchor, bytes=size, entries=count, updated_at=_now(), approximate=True,
        source=source or {'kind': 'background-current-unit'})
    if record_receipt:
        for _ in range(3):
            document['bytes'] = size + len(json.dumps(document, sort_keys=True).encode())
    if record_receipt:
        # Never recreate a Record deleted while this background measurement
        # was in progress. Publish through an already-existing Record parent.
        temporary = _safe(root, DIRECTORY + '/usage/.' + uuid.uuid4().hex + '.json')
        _write(temporary, document)
        try:
            receipt.parent.mkdir(exist_ok=True)
            _safe(root, unit['receipt'])
            os.replace(temporary, receipt)
        except FileNotFoundError:
            document.update(anchor=None, bytes=0, entries=0)
            _write(_safe(root, DIRECTORY + '/usage/' + unit['key'] + '.json'), document)
            record_receipt = False
        finally:
            temporary.unlink(missing_ok=True)
    else:
        _write(receipt, document)
    if record_receipt:
        _safe(root, DIRECTORY + '/usage/' + unit['key'] + '.json').unlink(missing_ok=True)
    if not unit.get('sampled'):
        _write(_safe(root, DIRECTORY + '/units/' + unit['key'] + '.json'), {**unit, 'sampled': True})


def register_existing(root, relative, *, bytes, entries, source, limits):
    """Explicit trusted offline opaque top-level unit, not a Qualification."""
    if (len(Path(relative).parts) != 1 or source.get('kind') != 'trusted-offline-stat'
            or any(type(value) is not int or value < 0 for value in (bytes, entries))):
        raise MonitorError('offline registration needs top-level path and trusted measured logical stats')
    _configure(root, limits, offline=True)
    unit = _registration(root, relative, 'opaque')
    _snapshot(root, unit, measured=(bytes, entries), source=source)


def finish_import(root):
    """Explicit offline activation; top-level coverage only, not artifact scans."""
    selected = policy(root)
    units = [_read(path) for path in _documents(_safe(root, DIRECTORY + '/units'))]
    covered = {Path(unit['relative']).parts[0] for unit in units}
    if any(path.name != DIRECTORY and path.name not in covered for path in Path(root).iterdir()):
        raise MonitorError('unregistered existing storage; offline registration is incomplete')
    _write(_safe(root, DIRECTORY + '/policy.json'), {**selected, 'state': 'ready'})


def _arrived_after(root, unit, opportunity):
    """True when this pass never had a chance to sample the unit.

    `opportunity` is the wall time at which the current pass selected its
    snapshot keys. A unit registered, or newly notified, after that moment is
    pending its first snapshot (its notice guarantees the next pass), however
    long this pass's audit took. Older units keep the original bounded lag.
    """
    if opportunity is None:
        return False
    if unit['registered_at'] >= opportunity:
        return True
    for directory in ('dirty', 'claimed'):
        notice = _safe(root, DIRECTORY + '/' + directory + '/' + unit['key'] + '.json')
        if notice.exists():
            try:
                row = _read(notice)
            except Exception:
                if not notice.exists():
                    continue  # Consumed by a writer/monitor race; not evidence.
                raise
            if row['unit'] == unit['key'] and row['notified_at'] >= opportunity:
                return True
    return False


def _usage(root, unit, identity, opportunity=None):
    """Read/validate one durable receipt; a missing receipt is never zero usage."""
    receipt = _receipt(root, unit)
    try:
        value = _read(receipt)
    except Exception as error:
        if receipt.exists():
            raise
        previous = _safe(root, DIRECTORY + '/usage/' + unit['key'] + '.json')
        if unit['kind'] == 'record' and previous != receipt and previous.exists():
            value = _read(previous)
            if value.get('anchor') is not None:
                raise MonitorError('invalid external Record tombstone') from error
        else:
            # Registration/Record deletion can race the snapshot. Accept only
            # the original bounded lag; never invent an opaque history receipt.
            pending = False
            if unit['kind'] == 'record':
                for directory in ('dirty', 'claimed'):
                    notice = _safe(root, DIRECTORY + '/' + directory + '/' + unit['key'] + '.json')
                    if notice.exists():
                        row = _read(notice)
                        pending |= (row['unit'] == unit['key'] and
                                    0 <= time.time() - row['notified_at'] <= LOST_SECONDS)
            new = not unit.get('sampled') and 0 <= time.time() - unit['registered_at'] <= LOST_SECONDS
            if unit['kind'] != 'opaque' and not unit.get('sampled'):
                new |= _arrived_after(root, unit, opportunity)
            if unit['kind'] == 'opaque' or not (pending or new):
                raise MonitorError('registered storage receipt is missing') from error
            return 0, 0, 1
    if (value['root'], value['relative'], value['kind']) != (identity, unit['relative'], unit['kind']):
        raise MonitorError('storage receipt identity mismatch')
    if any(type(value[key]) is not int or value[key] < 0 for key in ('bytes', 'entries')):
        raise MonitorError('invalid storage receipt counts')
    target = _safe(root, unit['relative'])
    if unit['kind'] in ('record', 'workspace', 'opaque') and target.exists() and value['anchor'] is not None:
        if value['anchor'] != _identity(target):
            raise MonitorError('storage unit path identity changed')
    return value['bytes'], value['entries'], 0


def _metadata(paths):
    total, entries = 0, 0
    for path in paths:
        try:
            value = path.lstat()
        except FileNotFoundError:
            continue
        entries += 1
        if stat.S_ISREG(value.st_mode):
            total += value.st_size
    return total, entries


def _control_paths(control, *, changing=False):
    """Small live notices each pass; stable unit/receipt files only on audit."""
    yield control
    for path in control.iterdir():
        yield path
        try:
            directory = stat.S_ISDIR(path.lstat().st_mode)
        except FileNotFoundError:
            continue
        if directory and (not changing or path.name not in ('units', 'usage')):
            yield from path.iterdir()


class _Summary:
    """Monitor-owned derived cache. Durable receipts remain the only authority.

    Start/restart and periodic audits read every receipt. Between audits only
    active/dirty units change the totals; no on-disk ledger or migration.
    """
    def __init__(self, root):
        self.root = _safe(root)
        self.identity = policy(root)['root']
        # Rows hold payload bytes/entries, missing flag, and control-file bytes/entries.
        self.rows, self.total = {}, [0] * 5
        self.audited_at = None

    def update(self, keys=(), *, audit=False, opportunity=None):
        try:
            with _pass_scope():
                return self._update(keys, audit=audit, opportunity=opportunity)
        except Exception:
            self.audited_at = None  # Never reuse a partly updated cache after a fault.
            raise

    def _update(self, keys, *, audit, opportunity):
        identity, control = policy(self.root)['root'], _safe(self.root, DIRECTORY)
        if identity != self.identity:
            raise MonitorError('storage summary belongs to another root')
        now = time.monotonic()
        audit |= self.audited_at is None or now - self.audited_at >= AUDIT_SECONDS
        if audit:
            self.rows, self.total = {}, [0] * 5
            keys = [path.stem for path in _documents(control / 'units')]
        for key in keys:
            unit = _read(control / 'units' / (key + '.json'))
            row = (*_usage(self.root, unit, identity, opportunity), *_metadata(
                control / directory / (key + '.json') for directory in ('units', 'usage')))
            old = self.rows.get(key, (0,) * 5)
            self.total = [total + new - previous for total, new, previous in zip(self.total, row, old)]
            self.rows[key] = row
        changing = _metadata(_control_paths(control, changing=True))
        if audit:
            complete = _metadata(_control_paths(control))
            self.other = tuple(complete[i] - self.total[i + 3] - changing[i] for i in range(2))
            # Space audits from their END: a long audit cannot make the next
            # pass owe another one immediately and starve first snapshots.
            self.audited_at = time.monotonic()
        size, entries, missing, metadata_bytes, metadata_entries = self.total
        return dict(root=identity, bytes=size + metadata_bytes + self.other[0] + changing[0],
            entries=entries + metadata_entries + self.other[1] + changing[1],
            missing_receipts=missing, updated_at=_now(), approximate=True)


def _aggregate(root, opportunity=None):
    """Explicit complete metadata/receipt audit, never a history artifact walk."""
    return _Summary(root).update(audit=True, opportunity=opportunity)


def _documents(directory, digits=64):
    for path in directory.iterdir():
        if (path.suffix == '.json' and len(path.stem) == digits
                and all(char in '0123456789abcdef' for char in path.stem)):
            yield path


def _guard_active(root, relative):
    if relative is None:
        return False
    directory = _safe(root, relative)
    if not directory.exists():
        return False
    if (directory / 'request.json').exists():
        from veriloggym._runtime.durable_process import resources_settled
        return not resources_settled(directory)
    session = directory / 'session.json'
    if session.exists() and _read(session).get('status') not in ('closing', 'sealed'):
        return True
    if (directory / 'owner-result.json').exists():
        from veriloggym._runtime.durable_process import lock
        try:
            with lock(directory / 'owner.lock', blocking=False):
                return False  # Result alone is not the final-writer boundary.
        except BlockingIOError:
            return True
    for name in ('owner.json', 'owner-launch.json'):
        path = directory / name
        if path.exists() and _alive(_read(path)):
            return True
    return False


def tick(root, summary=None):
    """One monitor pass, also usable in event-controlled no-EDA tests."""
    # Units registered or notified after this instant cannot be in this
    # pass's snapshot keys; the audit treats them as pending, not lost.
    opportunity = time.time()
    control, active = _safe(root, DIRECTORY), set()
    for path in _documents(control / 'active', 32):
        try:
            writer = _read(path)
        except Exception:
            if not path.exists():
                continue  # A writer just removed its completed active notice.
            raise
        active.add(writer['unit'])
        if (writer.get('released') or not _alive(writer['process'])) and not _guard_active(root, writer['guard']):
            path.unlink(missing_ok=True)
    keys = active | {path.stem for path in _documents(control / 'dirty')} | {
        path.stem for path in _documents(control / 'claimed')}
    for key in keys:
        unit = _read(control / 'units' / (key + '.json'))
        dirty, claimed = control / 'dirty' / (key + '.json'), control / 'claimed' / (key + '.json')
        if not claimed.exists():
            try:
                os.replace(dirty, claimed)
            except FileNotFoundError:
                pass
        _snapshot(root, unit)
        claimed.unlink(missing_ok=True)  # Never remove a freshly published dirty revision.
    value = _aggregate(root, opportunity) if summary is None else summary.update(keys, opportunity=opportunity)
    _write(control / 'summary.json', value)
    selected = policy(root)
    for key, field in (('workspace_bytes', 'bytes'), ('entries', 'entries')):
        if key in selected['limits'] and value[field] > selected['limits'][key]:
            _stop(root, MonitorError('storage soft limit exceeded'),
                  failure=budgets.violation(key, selected['limits'][key], value[field]))
    failure = budgets.free_space_violation(Path(root), selected['limits'])
    if failure is not None:
        _stop(root, MonitorError('storage free-space safety limit exceeded'), failure=failure)
    return value


def monitor(root):
    from veriloggym._runtime import durable_process
    root, stop = _safe(root), threading.Event()
    control = root / DIRECTORY
    with durable_process.lock(control / 'owner.lock', blocking=False):
        def heartbeat():
            while not stop.is_set():
                _write(control / 'heartbeat.json', dict(root=_identity(root), process=_process(),
                    monotonic=time.monotonic(), observed_at=_now()))
                stop.wait(HEARTBEAT_SECONDS)
        thread = threading.Thread(target=heartbeat, daemon=True)
        thread.start()
        try:
            summary = _Summary(root)
            while True:
                tick(root, summary)
                stop.wait(INTERVAL_SECONDS)
        except Exception as error:
            _stop(root, error)
            raise
        finally:
            stop.set()
            thread.join()


if __name__ == '__main__':
    if len(sys.argv) != 3 or sys.argv[1] != 'monitor':
        raise SystemExit('Expected monitor WORKSPACES_ROOT')
    monitor(Path(sys.argv[2]))
