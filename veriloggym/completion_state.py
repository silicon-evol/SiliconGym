"""Shared Workspace admission and external restart metadata; no second EDA owner.

Only identities, request hashes and returned results live here. Candidate bytes
stay in Records (and the caller's accepted request). The caller must resubmit
the identical input after a crash; sealed Records are never edited on retry.
"""
import json
from collections.abc import Mapping
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from veriloggym._runtime.file_io import file_lock, sha256_bytes, read_document as read_json
from .contracts import require_safe_id
from veriloggym._runtime.record_store import checked_path as _path, read_record, read_document, require_identity, verify_candidate, atomic_write_bytes
from veriloggym._runtime.file_io import read_document_bytes
from veriloggym._runtime import storage_accounting as storage
from .types import GymError, WorkspaceBudgetError


def encode(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False) + '\n').encode()


def session_workspace(root, request_id, item_index):
    """Read an admitted Workspace identity without acquiring a session lease."""
    require_safe_id('request ID', request_id)
    session = read_json(_path(root, f'.requests/{request_id}/external-session.json'))[0]
    require_identity(session, dict(schema_version=1, request_id=request_id))
    if type(item_index) is not int or str(item_index) not in session['workspaces']:
        raise GymError('completion item is outside its admitted session')
    return session['workspaces'][str(item_index)]


def read_completion_result(root, request_id, submission_id):
    """Verify a persisted terminal result offline; None is not an invented grade."""
    require_safe_id('request ID', request_id)
    require_safe_id('submission ID', submission_id)
    relative = f'.requests/{request_id}/completions/{submission_id}.json'
    path = _path(root, relative, regular=False)
    if not path.exists():
        return None
    saved = read_json(_path(root, relative))[0]
    require_identity(saved, dict(submission_id=submission_id))
    result = saved.get('result')
    if result is None:
        return None
    if sha256_bytes(encode(result)) != saved['result_sha256']:
        raise GymError('saved completion result hash mismatch')
    require_identity(result, dict(request_id=request_id, submission_id=submission_id,
                                  record_id=submission_id, group_id=saved['group_id']))
    if [result[k] for k in ('item_index', 'round_index', 'generation_index')] != saved['slot']:
        raise GymError('saved result does not belong to its reservation')
    work_id = session_workspace(root, request_id, result['item_index'])
    require_identity(result['trajectory'], dict(work_id=work_id, terminal_record_id=submission_id))
    record = read_record(root, work_id, submission_id)
    verify_candidate(record)
    require_identity(result['trajectory'], {k: record.metadata[k] for k in ('instance_id', 'definition_sha256')})
    require_identity(record.metadata, dict(generation_group_id=result['group_id'],
        generation_index=result['generation_index'], parent_record_id=result['parent_submission_id']))
    model = read_document(record.record_dir, '.state/model-run.yaml', 'model-run')
    require_identity(model, dict(work_id=work_id, record_id=submission_id, status='sealed',
        candidate_state_sha256=record.metadata['candidate_state_sha256']))
    require_identity(model['context'], dict(request_id=request_id, item_index=result['item_index'],
                                            round_index=result['round_index']))
    require_identity(model['external'], dict(submission_sha256=saved['payload_sha256']))
    from .feedback_history import read_source
    source, _ = read_source(record, result['eda_run_id'], result.get('request_failure'))
    if any(source[k] != result[k] for k in ('score', 'text', 'failure_kind')):
        raise GymError('saved completion differs from authoritative Feedback')
    if (source.get('request_failure') != result.get('request_failure')
            or 'request_failure' in source and source['failure_policy'] != result.get('failure_policy')):
        raise GymError('saved request failure differs from authoritative receipt')
    return result


def workspace_policy(values=None):
    """Trusted admission bounds; not measured EDA CPU/RSS or a disk quota."""
    defaults = dict(records=256, seconds=86400)
    if values is not None and (not isinstance(values, Mapping) or set(values) - set(defaults)):
        raise GymError('invalid Workspace limits')
    result = {**defaults, **(values or {})}
    if any(type(value) is not int or value < 1 for value in result.values()):
        raise GymError('Workspace limits must be positive integers')
    return result


class WorkspaceControl:
    """Bound new candidate admission; independent Records have independent editors.

    No active-Record cursor, action accounting or EDA-call ledger lives here.
    """
    def __init__(self, workspace, request_id, limits, *, create=False):
        self.workspace, self.limits = workspace, workspace_policy(limits)
        self.identity = dict(request_id=request_id, work_id=workspace.work_id,
            instance_id=workspace.instance_id, definition_sha256=workspace.definition_sha256)
        self.path = _path(workspace.work_dir, '.state/interaction.json', regular=False)
        self.lock = _path(workspace.work_dir, '.state/interaction.lock', regular=False)
        with storage.path_mutation(workspace.workspaces_root, self.path), file_lock(self.lock):
            if create and not self.path.exists():
                started = datetime.now(timezone.utc)
                self._write(dict(schema_version=1, **self.identity, limits=self.limits,
                    started_at=started.isoformat(),
                    deadline=(started + timedelta(seconds=self.limits['seconds'])).isoformat()))
            self._read()

    def _write(self, value):
        atomic_write_bytes(self.path, encode(value), mode=0o600)

    def _read(self):
        data, _ = read_document_bytes(_path(self.path.parent, self.path.name), max_bytes=65536)
        value = json.loads(data)
        require_identity(value, dict(schema_version=1, **self.identity, limits=self.limits))
        expected = datetime.fromisoformat(value['started_at']) + timedelta(seconds=self.limits['seconds'])
        if datetime.fromisoformat(value['deadline']) != expected:
            raise GymError('Workspace deadline differs from admitted limits')
        return value

    def _sealed(self, record_id):
        root = _path(self.workspace.records_dir, record_id, regular=False)
        if not (root / 'record.yaml').exists() or not (root / '.state/model-run.yaml').exists():
            return False
        record = read_record(self.workspace.workspaces_root, self.workspace.work_id, record_id)
        model = read_document(root, '.state/model-run.yaml', 'model-run')
        require_identity(model, dict(work_id=self.workspace.work_id, record_id=record_id,
            status='sealed', candidate_state_sha256=record.metadata['candidate_state_sha256']))
        require_identity(model['context'], dict(request_id=self.identity['request_id']))
        return record.metadata['state'] == 'sealed'

    @staticmethod
    def _check_time(state):
        if datetime.now(timezone.utc) >= datetime.fromisoformat(state['deadline']):
            raise WorkspaceBudgetError('seconds')

    def usage(self):
        count = 0
        for directory in self.workspace.records_dir.iterdir():
            if not _path(self.workspace.records_dir, directory.name, regular=False).is_dir():
                raise GymError('invalid Workspace Record directory')
            count += 1
        return dict(records=count)

    @contextmanager
    def admit(self, kind, *, used=None):
        if kind != 'records':
            raise GymError('only candidate admission belongs to Workspace limits')
        with file_lock(self.lock):
            self._check_time(self._read())
            count = self.usage()['records'] if used is None else used
            if count >= self.limits['records']:
                raise WorkspaceBudgetError('records')
            yield

    @contextmanager
    def edit(self, record_id, *, blocking=True):
        require_safe_id('Record ID', record_id)
        if self._sealed(record_id):
            yield
            return
        directory = _path(self.workspace.work_dir, '.state/editors', regular=False)
        with storage.path_mutation(self.workspace.workspaces_root, directory), \
                storage.path_mutation(self.workspace.workspaces_root, self.workspace.records_dir / record_id):
            directory.mkdir(exist_ok=True, mode=0o700)
            with file_lock(directory / (record_id + '.lock'), blocking=blocking):
                state = self._read()
                yield state['deadline']

    def status(self):
        with file_lock(self.lock):
            state = self._read()
            return {**state, 'usage': self.usage(),
                    'expired': datetime.now(timezone.utc) >= datetime.fromisoformat(state['deadline'])}


class CompletionState:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.lease = file_lock(_path(self.directory, '.external-owner.lock', regular=False), blocking=False)
        self.closed = True
        try:
            with storage.path_mutation(self.directory.parents[1], self.directory):
                self.lease.__enter__()
                self.closed = False
                _path(self.directory, 'completions', regular=False).mkdir(exist_ok=True)
        except BaseException:
            self.close()
            raise

    def read(self, name):
        return json.loads(_path(self.directory, name).read_bytes())

    def write(self, name, value):
        if self.closed:
            raise RuntimeError('external session is closed')
        with storage.path_mutation(self.directory.parents[1], self.directory / name):
            atomic_write_bytes(_path(self.directory, name, regular=False), encode(value), mode=0o600)

    def submissions(self):
        result = {}
        for path in sorted((self.directory / 'completions').glob('*.json')):
            require_safe_id('submission ID', path.stem)
            value = self.read('completions/' + path.name)
            if value['submission_id'] != path.stem:
                raise ValueError('completion identity mismatch')
            if value.get('result') is not None and sha256_bytes(encode(value['result'])) != value['result_sha256']:
                raise ValueError('saved completion result hash mismatch')
            result[path.stem] = value
        return result

    def close(self):
        if not self.closed:
            self.closed = True
            self.lease.__exit__(None, None, None)

